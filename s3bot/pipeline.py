"""Flujo completo: recibir → descargar → subir a S3 → responder el enlace.

Aquí está la lógica que en el bot de Telegram vivía en ``process_job``,
``_process_url`` y ``_process_tg_media``. En Delta Chat
"reenviar el archivo" es simplemente enviar un mensaje con adjunto, y "editar el
mensaje de estado" no siempre está disponible: si el núcleo no soporta la
edición se deja el mensaje inicial y se manda el resultado aparte.
"""

from __future__ import annotations

import asyncio
import os
import time
from typing import Callable

from . import links, storage, texts, todus
from .config import MAX_FILE_SIZE, log
from .download import DownloadError, UnsafeURL, download_url
from .jobs import Job
from .util import (
    classify_ext,
    cleanup_paths,
    format_size,
    new_temp_dir,
    sanitize_filename,
)

try:  # deltachat2 >= 2.x
    from deltachat2 import MessageData as _MsgData
except ImportError:  # pragma: no cover - versiones antiguas
    from deltachat2 import MsgData as _MsgData  # type: ignore[attr-defined,no-redef]


def _msg_data(**kwargs):
    """Construye el mensaje con el tipo que exponga la versión instalada."""
    return _MsgData(**kwargs)


class Chat:
    """Acceso al chat desde el hilo de trabajo (llamadas RPC bloqueantes)."""

    def __init__(self, rpc, accid: int, chat_id: int, user_addr: str) -> None:
        self.rpc = rpc
        self.accid = accid
        self.chat_id = chat_id
        self.user_addr = user_addr

    def send(self, text: str = "", file: str | None = None,
             filename: str | None = None) -> int:
        data = _msg_data(text=text or None, file=file, filename=filename)
        return self.rpc.send_msg(self.accid, self.chat_id, data)

    def send_file(self, path: str, filename: str, caption: str = "") -> int:
        return self.send(caption, file=path, filename=filename)

    def delete(self, *msg_ids: int) -> None:
        ids = [m for m in msg_ids if m]
        if not ids:
            return
        try:
            self.rpc.delete_messages_for_all(self.accid, ids)
        except Exception:  # noqa: BLE001 - borrar es cosmético
            try:
                self.rpc.delete_messages(self.accid, ids)
            except Exception:
                pass


class StatusMessage:
    """Mensaje de estado editable ("⏳ Subiendo 45% …").

    Usa ``send_edit_request`` (edición de mensajes propios, Delta Chat ≥ 2.x).
    Si el núcleo no la soporta, se desactivan las actualizaciones y el estado se
    queda como mensaje informativo.
    """

    def __init__(self, chat: Chat, text: str) -> None:
        self.chat = chat
        self.text = text
        self.msg_id: int | None = None
        self._can_edit = True
        self._last_update = 0.0
        try:
            self.msg_id = chat.send(text)
        except Exception as err:  # noqa: BLE001 - sin estado, pero seguimos
            log.warning("no se pudo enviar el mensaje de estado: %s", err)

    def update(self, text: str, min_interval: float = 2.5) -> None:
        if not self.msg_id or not self._can_edit or text == self.text:
            return
        now = time.monotonic()
        if now - self._last_update < min_interval:
            return
        self._last_update = now
        self.text = text
        try:
            self.chat.rpc.send_edit_request(self.chat.accid, self.msg_id, text)
        except Exception as err:  # noqa: BLE001
            log.debug("edición de mensajes no disponible (%s); se desactiva", err)
            self._can_edit = False

    def delete(self) -> None:
        if self.msg_id:
            self.chat.delete(self.msg_id)
            self.msg_id = None


class Progress:
    """Traduce (bytes hechos, total) a un mensaje de estado con % y velocidad."""

    def __init__(self, status: StatusMessage | None, step: str, filename: str | None,
                 size: int | None) -> None:
        self.status = status
        self.step = step
        self.filename = filename
        self.size = size
        self.started = time.monotonic()

    def set_step(self, step: str, filename: str | None = None,
                 size: int | None = None) -> None:
        self.step = step
        if filename:
            self.filename = filename
        if size:
            self.size = size
        self.started = time.monotonic()
        if self.status:
            self.status.update(
                texts.progress(self.step, self.filename, self.size), min_interval=0
            )

    async def __call__(self, done: int, total: int | None = None) -> None:
        if not self.status:
            return
        total = total or self.size
        pct = int(done * 100 / total) if total else None
        extra = texts.speed_note(done, total, time.monotonic() - self.started)
        self.status.update(
            texts.progress(self.step, self.filename, self.size or total, pct, extra)
        )


class Context:
    """Todo lo que necesita un trabajo para responder al usuario."""

    def __init__(self, chat: Chat, user_id: str, send_file: bool) -> None:
        self.chat = chat
        self.user_id = user_id
        self.send_file = send_file


# --------------------------------------------------------------------------
# Resultado
# --------------------------------------------------------------------------


async def _deliver(
    ctx: Context,
    job: Job,
    status: StatusMessage | None,
    path: str | None,
    filename: str,
    size: int,
    result: storage.UploadResult,
    source: str | None = None,
    note: str | None = None,
) -> None:
    """Entrega el resultado: enlace (+ adjunto si el usuario lo pidió)."""
    ext = os.path.splitext(filename)[1].lower()
    card = texts.result_card(
        filename, size, result.url, result.mirrors,
        kind=classify_ext(ext), source=source,
        sent_file=bool(ctx.send_file and path), note=note,
    )
    try:
        if ctx.send_file and path and os.path.exists(path):
            ctx.chat.send_file(path, filename, caption=card)
        else:
            ctx.chat.send(card)
    finally:
        if status:
            status.delete()

    links.record(ctx.user_id, job.id, filename, result.url)
    log.info("entregado %s (%s) -> %s", filename, format_size(size), result.url)


def _repair_callback(ctx: Context, job: Job, filename: str):
    """Guardián anti-barrido: avisa si el servidor borró alguna copia."""

    async def _repair(alive: list[str]) -> None:
        stored = links.get(ctx.user_id, limit=None)
        current = next((u for n, u in reversed(stored) if u), None)
        if not alive:
            links.update_url(ctx.user_id, job.id, None)
            ctx.chat.send(texts.error(
                f"El servidor borró el archivo recién subido ({filename}). "
                "El bucket público purga de vez en cuando: reenvíalo dentro de "
                "unos minutos y volverá a quedar disponible."
            ))
            return
        if current and alive[0] != current:
            links.update_url(ctx.user_id, job.id, alive[0])
            extra = "\n".join(f"{texts.ICON_LINK} {u}" for u in alive[1:])
            ctx.chat.send(
                f"🔁 El enlace principal de **{filename}** fue borrado por el "
                f"servidor. Enlaces que siguen vivos:\n{texts.ICON_LINK} {alive[0]}"
                + (f"\n{extra}" if extra else "")
            )
        else:
            log.info("guardián: todas las copias de %s siguen vivas", filename)

    return _repair


# --------------------------------------------------------------------------
# Trabajos
# --------------------------------------------------------------------------


async def process_url(ctx: Context, job: Job) -> None:
    """Descarga una URL y la sube a S3."""
    url = job.data["url"]
    status = StatusMessage(ctx.chat, texts.progress("downloading", None, None))
    progress = Progress(status, "downloading", None, None)
    tmpdir = new_temp_dir("url")
    downloaded = None
    try:
        downloaded = await download_url(
            url, tmpdir, progress_cb=progress, cancel_event=job.cancel_event
        )
        progress.set_step("uploading", downloaded.filename, downloaded.size)
        result = await storage.upload_file(
            downloaded.path,
            downloaded.filename,
            downloaded.size,
            user_id=ctx.user_id,
            status_cb=lambda step: _status_step(progress, step, downloaded.filename,
                                               downloaded.size),
            progress_cb=progress,
            repair_cb=_repair_callback(ctx, job, downloaded.filename),
            official_uploader=todus.make_uploader(),
        )
        await _deliver(ctx, job, status, downloaded.path, downloaded.filename,
                       downloaded.size, result, source=_short_source(url))
    except asyncio.CancelledError:
        if status:
            status.delete()
        ctx.chat.send(texts.cancelled())
        raise
    except UnsafeURL as err:
        _fail(ctx, status, f"Enlace no permitido: {err}")
    except DownloadError as err:
        _fail(ctx, status, str(err))
    except Exception as err:  # noqa: BLE001
        log.exception("fallo procesando URL %s", url)
        _fail(ctx, status, str(err))
    finally:
        cleanup_paths(tmpdir)
        if downloaded:
            cleanup_paths(downloaded.path)


async def process_attachment(ctx: Context, job: Job) -> None:
    """Sube un archivo que el usuario ya envió al chat."""
    path = job.data["path"]
    filename = job.data.get("filename") or os.path.basename(path)
    size = job.data.get("size") or os.path.getsize(path)
    if size > MAX_FILE_SIZE:
        ctx.chat.send(texts.error(
            f"El archivo pesa {format_size(size)} y el límite es "
            f"{format_size(MAX_FILE_SIZE)}."
        ))
        return
    status = StatusMessage(
        ctx.chat, texts.progress("uploading", filename, size)
    )
    progress = Progress(status, "uploading", filename, size)
    try:
        result = await storage.upload_file(
            path, filename, size,
            user_id=ctx.user_id,
            status_cb=lambda step: _status_step(progress, step, filename, size),
            progress_cb=progress,
            repair_cb=_repair_callback(ctx, job, filename),
            official_uploader=todus.make_uploader(),
        )
        await _deliver(ctx, job, status, path, filename, size, result,
                       source="archivo adjunto")
    except asyncio.CancelledError:
        if status:
            status.delete()
        ctx.chat.send(texts.cancelled())
        raise
    except Exception as err:  # noqa: BLE001
        log.exception("fallo subiendo adjunto %s", filename)
        _fail(ctx, status, str(err))


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------


def _status_step(progress: Progress, step: str, filename: str, size: int) -> None:
    """Traduce los pasos internos de storage a texto para el usuario."""
    label = {"uploading": "uploading", "verifying": "verifying"}.get(step, step)
    progress.set_step(label, filename, size)


def _fail(ctx: Context, status: StatusMessage | None, message: str) -> None:
    if status:
        status.delete()
    ctx.chat.send(texts.error(message[:900]))


def _short_source(url: str, limit: int = 90) -> str:
    url = url.strip()
    return url if len(url) <= limit else url[: limit - 1] + "…"


async def ensure_attachment(rpc, accid: int, msg) -> tuple[str, str, int]:
    """Devuelve (ruta, nombre, tamaño) del adjunto, descargándolo si hace falta."""
    path = msg.file
    filename = sanitize_filename(msg.file_name or (os.path.basename(path) if path else ""),
                                 default=f"archivo_{msg.id}")
    size = int(msg.file_bytes or 0)

    if not path or not os.path.exists(path) or size <= 0:
        try:
            await asyncio.to_thread(rpc.download_full_message, accid, msg.id)
        except Exception as err:  # noqa: BLE001
            log.warning("download_full_message falló: %s", err)
        for _ in range(30):
            await asyncio.sleep(0.5)
            fresh = await asyncio.to_thread(rpc.get_message, accid, msg.id)
            path = fresh.file
            if path and os.path.exists(path):
                size = int(fresh.file_bytes or os.path.getsize(path))
                if size > 0:
                    filename = sanitize_filename(
                        fresh.file_name or os.path.basename(path), default=filename
                    )
                    return path, filename, size
    if not path or not os.path.exists(path):
        raise RuntimeError("no se pudo obtener el archivo adjunto del mensaje")
    return path, filename, size or os.path.getsize(path)
