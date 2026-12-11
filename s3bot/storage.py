"""Subida a S3 con verificación, espejos y memoria de namespaces.

El bucket público de toDus barre objetos anónimos según el *namespace* de la
key y cambia las reglas sin aviso (medido con scripts/probe_todus.py en el bot
original): la raíz y ``users/tg_*`` morían en <2 min, ``dk/`` amaneció vacío,
``users/df/`` aguantó 10-18 min... Por eso aquí:

1. Se sube a ``S3_MIRRORS`` namespaces candidatos a la vez (el que sobrevivió
   la última vez, primero).
2. Se entrega el enlace en cuanto la primera verificación pasa; un guardián en
   segundo plano espera ``S3_SETTLE_SECONDS``, re-verifica y avisa por el chat
   si alguna copia murió (en Delta Chat no se puede editar el mensaje, así que
   el aviso es un mensaje nuevo con los enlaces que siguen vivos).
3. Se entregan TODOS los enlaces vivos (principal + espejo).
4. El namespace que muere queda relegado para la próxima subida.
"""

from __future__ import annotations

import asyncio
import json
import os
import uuid

import aiohttp

from .config import (
    DOWNLOAD_PATH,
    S3_ACCESS_KEY,
    S3_BUCKET,
    S3_DELIVER_FAST,
    S3_ENDPOINT,
    S3_KEY_PREFIXES,
    S3_MIRRORS,
    S3_REGION,
    S3_SECRET_KEY,
    S3_SETTLE_SECONDS,
    S3_UNSIGNED,
    S3_UPLOAD_RETRIES,
    S3_UPLOAD_TIMEOUT,
    S3_USER_AGENT,
    S3_VERIFY_ATTEMPTS,
    S3_VERIFY_UPLOAD,
    log,
)
from .util import content_disposition, format_size, guess_content_type, key_tail_name
from urllib.parse import quote

_NS_STATE_FILE = os.path.join(DOWNLOAD_PATH, "s3_namespace_state.json")
_ns_order: list[str] | None = None
_guardian_tasks: set[asyncio.Task] = set()


class S3Retryable(RuntimeError):
    """Fallo transitorio (red, 5xx): otro intento puede funcionar."""


class S3Exhausted(RuntimeError):
    """Se agotaron los reintentos en este namespace."""


# --------------------------------------------------------------------------
# Keys y URLs
# --------------------------------------------------------------------------


def build_s3_key(user_id: str | int | None, filename: str, prefix: str | None = None) -> str:
    """Key con forma ``<prefijo>/<usuario>/<rand8>/<nombre-legible>``."""
    tail = key_tail_name(filename)
    rand = uuid.uuid4().hex[:8]
    pfx = S3_KEY_PREFIXES[0] if prefix is None else prefix
    if not pfx:
        return f"{rand}/{tail}"
    uid = str(user_id) if user_id else "0"
    base = pfx.replace("{user_id}", uid).strip("/") if "{user_id}" in pfx else f"{pfx}/{uid}"
    return f"{base}/{rand}/{tail}"


def s3_public_url(key: str) -> str:
    """URL pública de una key (se codifica cada segmento, no las '/')."""
    return f"{S3_ENDPOINT}/{S3_BUCKET}/{quote(key, safe='/')}"


def _ns_candidates() -> list[str]:
    """Namespaces candidatos, con el último ganador primero."""
    global _ns_order
    if _ns_order is None:
        order: list[str] = []
        try:
            with open(_NS_STATE_FILE, encoding="utf-8") as fh:
                saved = json.load(fh).get("order", [])
            order = [x for x in saved if x in S3_KEY_PREFIXES]
        except (OSError, ValueError, AttributeError):
            pass
        order += [x for x in S3_KEY_PREFIXES if x not in order]
        _ns_order = order or list(S3_KEY_PREFIXES) or [""]
    return list(_ns_order)


def _ns_reorder(winner: str | None = None, loser: str | None = None) -> None:
    """Sube el ganador al frente / hunde el perdedor (síncrono, en hilo)."""
    global _ns_order
    order = _ns_candidates()
    changed = False
    if loser in order and order[-1] != loser:
        order.remove(loser)
        order.append(loser)
        changed = True
    if winner in order and order[0] != winner:
        order.remove(winner)
        order.insert(0, winner)
        changed = True
    _ns_order = order
    if changed:
        try:
            with open(_NS_STATE_FILE, "w", encoding="utf-8") as fh:
                json.dump({"order": order}, fh)
        except OSError:
            pass


# --------------------------------------------------------------------------
# PUT
# --------------------------------------------------------------------------


class _ProgressPoller:
    """Publica el avance del archivo leído a un ritmo razonable."""

    def __init__(self, get_done, size: int, callback):
        self._get_done = get_done
        self._size = size
        self._callback = callback
        self._task: asyncio.Task | None = None

    def start(self) -> None:
        if self._callback is None or not self._size:
            return

        async def _loop() -> None:
            last = -1
            while True:
                await asyncio.sleep(1.0)
                try:
                    done = int(self._get_done() or 0)
                except Exception:  # archivo cerrado
                    return
                if done != last:
                    last = done
                    try:
                        await self._callback(done, self._size)
                    except Exception:  # el callback nunca debe romper la subida
                        pass

        self._task = asyncio.create_task(_loop())

    def cancel(self) -> None:
        if self._task is not None:
            self._task.cancel()


async def _s3_put_direct(path: str, key: str, filename: str, size: int, progress_cb=None) -> None:
    """PUT anónimo en streaming (toDus y buckets públicos en general)."""
    url = s3_public_url(key)
    headers = {
        "Content-Type": guess_content_type(filename),
        "Content-Disposition": content_disposition(filename),
        "Content-Length": str(size),
        "User-Agent": S3_USER_AGENT,
    }
    timeout = aiohttp.ClientTimeout(total=None, connect=30, sock_connect=30, sock_read=600)
    fh = None
    poll = _ProgressPoller(lambda: fh.tell() if fh else 0, size, progress_cb)
    try:
        fh = open(path, "rb")
        poll.start()
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.put(url, data=fh, headers=headers) as resp:
                if resp.status in (200, 201, 204):
                    body = await resp.text()
                    if "<Error>" in body:
                        raise S3Retryable(
                            f"S3 devolvió un error con HTTP {resp.status}: {body[:200].strip()}"
                        )
                    if not resp.headers.get("ETag"):
                        log.debug("S3: PUT %s sin ETag; se fía de la verificación", key)
                    return
                detail = (await resp.text())[:200].strip()
                if resp.status >= 500:
                    raise S3Retryable(f"S3 respondió HTTP {resp.status} al subir: {detail}")
                raise RuntimeError(f"S3 rechazó la subida (HTTP {resp.status}): {detail}")
    except (aiohttp.ClientError, asyncio.TimeoutError, ConnectionError) as err:
        raise S3Retryable(f"error de red subiendo a S3: {err}") from err
    finally:
        poll.cancel()
        if fh is not None:
            try:
                fh.close()
            except OSError:
                pass


async def _s3_put_signed(path: str, key: str, filename: str, size: int, progress_cb=None) -> None:
    """PUT firmado con boto3 (S3_UNSIGNED=0), en un hilo aparte."""

    def _do_upload() -> None:
        import boto3  # import perezoso: solo hace falta en modo firmado
        from boto3.s3.transfer import TransferConfig

        client = boto3.client(
            "s3",
            endpoint_url=S3_ENDPOINT,
            region_name=S3_REGION,
            aws_access_key_id=S3_ACCESS_KEY,
            aws_secret_access_key=S3_SECRET_KEY,
        )
        cfg = TransferConfig(
            multipart_threshold=8 * 1024 * 1024,
            multipart_chunksize=64 * 1024 * 1024,
            max_concurrency=8,
        )

        def _cb(bytes_amount: int) -> None:
            nonlocal _sent
            _sent += bytes_amount
            if progress_cb is not None:
                try:
                    loop.call_soon_threadsafe(
                        lambda d=_sent: asyncio.ensure_future(progress_cb(d, size))
                    )
                except Exception:
                    pass

        loop = asyncio.get_event_loop()
        _sent = 0
        try:
            client.upload_file(
                path,
                S3_BUCKET,
                key,
                ExtraArgs={
                    "ContentType": guess_content_type(filename),
                    "ContentDisposition": content_disposition(filename),
                },
                Config=cfg,
                Callback=_cb,
            )
        except Exception as err:  # noqa: BLE001 - se clasifica abajo
            status = None
            response = getattr(err, "response", None)
            if isinstance(response, dict):
                status = (response.get("ResponseMetadata") or {}).get("HTTPStatusCode")
            if status and 400 <= int(status) < 500:
                raise RuntimeError(f"S3 rechazó la subida (HTTP {status}): {str(err)[:200]}") from err
            raise S3Retryable(f"error subiendo a S3: {str(err)[:200]}") from err

    await asyncio.to_thread(_do_upload)


# --------------------------------------------------------------------------
# Verificación
# --------------------------------------------------------------------------


async def _verify_object(url: str, expected_size: int) -> tuple[str, str]:
    """Comprueba el objeto recién subido sin descargarlo.

    Devuelve ("ok"|"dead"|"unverifiable", detalle). Solo HEAD (o GET de 1 byte
    si el servidor no soporta HEAD). Nunca tumba una subida por un fallo
    transitorio de la verificación.
    """
    headers = {
        "User-Agent": S3_USER_AGENT,
        "Cache-Control": "no-cache, no-store",
        "Pragma": "no-cache",
    }
    timeout = aiohttp.ClientTimeout(total=30, connect=10, sock_read=20)
    delay = 1.0
    last_detail = "sin respuesta del servidor"
    try:
        async with aiohttp.ClientSession(timeout=timeout) as session:
            for attempt in range(1, S3_VERIFY_ATTEMPTS + 1):
                try:
                    async with session.head(url, headers=headers, allow_redirects=True) as resp:
                        status = resp.status
                        resp_headers = resp.headers
                        if status in (405, 501):
                            async with session.get(
                                url, headers={**headers, "Range": "bytes=0-0"},
                                allow_redirects=True,
                            ) as get_resp:
                                status = get_resp.status
                                resp_headers = get_resp.headers
                    if status in (200, 206):
                        remote = _total_from_headers(resp_headers)
                        if remote and expected_size and remote != expected_size:
                            return "dead", (
                                f"tamaño en S3 {format_size(remote)} != "
                                f"esperado {format_size(expected_size)}"
                            )
                        return "ok", f"HTTP {status}"
                    if status in (401, 403):
                        if S3_UNSIGNED:
                            # Bucket público: un 403 significa que el objeto no
                            # es legible, o sea que el enlace no sirve.
                            last_detail = f"HTTP {status} (objeto no accesible)"
                        else:
                            return "unverifiable", f"HTTP {status} (bucket privado)"
                    elif status in (404, 410):
                        last_detail = f"HTTP {status} (el objeto no existe)"
                    elif status >= 500:
                        last_detail = f"HTTP {status} al verificar"
                    else:
                        return "unverifiable", f"HTTP {status} al verificar"
                except (aiohttp.ClientError, asyncio.TimeoutError) as err:
                    last_detail = f"error de red al verificar: {err}"
                if attempt < S3_VERIFY_ATTEMPTS:
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, 8.0)
    except Exception as err:  # pragma: no cover - la verificación es opcional
        return "unverifiable", f"verificación no disponible: {err}"
    if "no existe" in last_detail or "no accesible" in last_detail:
        return "dead", last_detail
    return "unverifiable", last_detail


def _total_from_headers(headers) -> int | None:
    crange = headers.get("Content-Range", "")
    if "/" in crange:
        try:
            return int(crange.rsplit("/", 1)[1])
        except (ValueError, IndexError):
            pass
    try:
        return int(headers["Content-Length"])
    except (KeyError, TypeError, ValueError):
        return None


async def _upload_and_verify(
    path: str, key: str, url: str, filename: str, size: int, progress_cb=None
) -> None:
    """Sube a UNA key con reintentos y verifica que el objeto quedó vivo."""
    put = _s3_put_direct if S3_UNSIGNED else _s3_put_signed
    last_error = "error desconocido"
    try:
        async with asyncio.timeout(S3_UPLOAD_TIMEOUT):
            for attempt in range(1, S3_UPLOAD_RETRIES + 1):
                try:
                    await put(path, key, filename, size, progress_cb)
                except S3Retryable as err:
                    last_error = str(err)
                    log.warning("S3 intento %d/%d falló (%s): %s",
                                attempt, S3_UPLOAD_RETRIES, key, err)
                    if attempt < S3_UPLOAD_RETRIES:
                        await asyncio.sleep(min(2 ** attempt, 16))
                        continue
                    break
                if not S3_VERIFY_UPLOAD:
                    return
                state, detail = await _verify_object(url, size)
                if state == "ok":
                    log.info("S3 OK verificado: %s (%s)", key, format_size(size))
                    return
                if state == "unverifiable":
                    log.warning("S3: no verificable %s (%s); se da por bueno", key, detail)
                    return
                last_error = f"el archivo no quedó activo en S3 ({detail})"
                log.warning("S3 intento %d/%d: %s", attempt, S3_UPLOAD_RETRIES, last_error)
                if attempt < S3_UPLOAD_RETRIES:
                    await asyncio.sleep(min(2 ** attempt, 16))
    except (asyncio.TimeoutError, TimeoutError) as err:
        raise RuntimeError(f"tiempo agotado ({S3_UPLOAD_TIMEOUT}s) subiendo a S3") from err
    raise S3Exhausted(last_error)


# --------------------------------------------------------------------------
# Guardián anti-barrido
# --------------------------------------------------------------------------


async def _settle_guardian(
    collected: list[tuple[str, str]], size: int, settle: int, repair_cb
) -> None:
    """Re-verifica en segundo plano y avisa si el servidor borró copias."""
    try:
        log.info("S3 guardián: esperando %ss antes de re-verificar %d copias",
                 settle, len(collected))
        await asyncio.sleep(settle)
        survivors: list[tuple[str, str]] = []
        for prefix, url in collected:
            state, detail = await _verify_object(url, size)
            if state == "dead":
                log.warning("S3 guardián: %s murió (%s); namespace relegado", url, detail)
                await asyncio.to_thread(_ns_reorder, None, prefix)
            else:
                survivors.append((prefix, url))
        if survivors:
            await asyncio.to_thread(_ns_reorder, survivors[0][0], None)
        log.info("S3 guardián: %d/%d copias siguen vivas tras %ss",
                 len(survivors), len(collected), settle)
        if repair_cb is not None:
            try:
                await repair_cb([u for _, u in survivors])
            except Exception as err:  # pragma: no cover
                log.warning("S3 guardián: repair_cb falló: %s", err)
    except asyncio.CancelledError:
        raise
    except Exception:  # pragma: no cover
        log.exception("S3 guardián: error inesperado")


# --------------------------------------------------------------------------
# API principal
# --------------------------------------------------------------------------


class UploadResult:
    def __init__(self, url: str, mirrors: list[str], guardian_pending: bool) -> None:
        self.url = url
        self.mirrors = mirrors
        self.guardian_pending = guardian_pending


async def upload_file(
    path: str,
    filename: str,
    size: int | None,
    user_id: str | int | None = None,
    status_cb=None,
    progress_cb=None,
    repair_cb=None,
    official_uploader=None,
) -> UploadResult:
    """Sube el archivo a S3 y devuelve los enlaces vivos.

    ``official_uploader`` (opcional) permite intentar primero la vía oficial de
    toDus; si falla, se sigue con la vía anónima adaptativa de siempre.
    """
    actual = os.path.getsize(path)
    if size and size != actual:
        log.warning("S3: tamaño declarado %s != real %s; se usa el real",
                    size, actual)
    size = actual

    if official_uploader is not None:
        try:
            url = await official_uploader(path, filename, size, progress_cb)
            log.info("ToDus oficial OK: %s", url)
            return UploadResult(url, [], False)
        except Exception as err:
            log.warning("ToDus oficial falló (%s); se cae a la vía anónima", err)

    mirrors = S3_MIRRORS if S3_UNSIGNED else 1
    settle = S3_SETTLE_SECONDS if (S3_UNSIGNED and S3_VERIFY_UPLOAD) else 0
    candidates = _ns_candidates()
    tried: list[str] = []
    collected: list[tuple[str, str]] = []
    errors: list[str] = []
    _prog: dict[str, int] = {}

    async def _notify(step: str) -> None:
        if status_cb:
            try:
                await status_cb(step)
            except Exception:  # pragma: no cover
                pass

    async def _agg_progress(tag: str, done: int, total: int) -> None:
        if progress_cb is None:
            return
        _prog[tag] = done
        try:
            await progress_cb(sum(_prog.values()), (size or 0) * mirrors)
        except Exception:  # pragma: no cover
            pass

    async def _one(prefix: str) -> tuple[str, str] | None:
        tried.append(prefix)
        key = build_s3_key(user_id, filename, prefix)
        url = s3_public_url(key)

        async def _p(done: int, _total: int, _tag: str = prefix) -> None:
            await _agg_progress(_tag, done, _total or 0)

        try:
            await _upload_and_verify(
                path, key, url, filename, size, progress_cb=_p if progress_cb else None
            )
        except S3Exhausted as err:
            errors.append(f"{prefix or 'raíz'}: {err}")
            log.warning("S3: namespace %r agotado: %s", prefix, err)
            await asyncio.to_thread(_ns_reorder, None, prefix)
            return None
        return (prefix, url)

    async def _collect(prefixes: list[str]) -> list[tuple[str, str]]:
        got: list[tuple[str, str]] = []
        pending = list(prefixes)
        while pending and len(collected) + len(got) < mirrors:
            want = mirrors - len(collected) - len(got)
            batch, pending = pending[:want], pending[want:]
            await _notify("uploading")
            results = await asyncio.gather(
                *[_one(p) for p in batch], return_exceptions=True
            )
            for res in results:
                if isinstance(res, BaseException):
                    raise res  # 4xx definitivo: fallar rápido
                if res is not None:
                    got.append(res)
        return got

    collected += await _collect(candidates)

    if collected and settle > 0 and S3_DELIVER_FAST:
        await asyncio.to_thread(_ns_reorder, collected[0][0], None)
        urls = [u for _, u in collected]
        task = asyncio.create_task(
            _settle_guardian(list(collected), size, settle, repair_cb)
        )
        _guardian_tasks.add(task)
        task.add_done_callback(_guardian_tasks.discard)
        log.info("S3 OK (entrega inmediata, guardián %ss): %s", settle, urls)
        return UploadResult(urls[0], urls[1:], True)

    # Modo clásico: espera anti-barrido bloqueante (hasta 2 rondas).
    for _round in range(2):
        if not collected or settle <= 0:
            break
        await _notify("verifying")
        log.info("S3: esperando %ss para confirmar supervivencia: %s",
                 settle, [u for _, u in collected])
        await asyncio.sleep(settle)
        survivors: list[tuple[str, str]] = []
        for prefix, url in collected:
            state, detail = await _verify_object(url, size)
            if state == "dead":
                errors.append(f"{prefix or 'raíz'}: barrido tras {settle}s ({detail})")
                await asyncio.to_thread(_ns_reorder, None, prefix)
            else:
                survivors.append((prefix, url))
        collected = survivors
        if collected:
            break
        remaining = [x for x in candidates if x not in tried]
        if not remaining:
            break
        collected += await _collect(remaining)

    if not collected:
        raise RuntimeError(
            "No se pudo dejar el archivo activo en S3 en ningún namespace. "
            f"Detalles: {'; '.join(errors[-3:]) or 'sin detalle'}. "
            "El bucket puede estar barriendo todo ahora mismo; reinténtalo en "
            "unos minutos."
        )

    await asyncio.to_thread(_ns_reorder, collected[0][0], None)
    urls = [u for _, u in collected]
    log.info("S3 OK final: principal=%s espejos=%s", urls[0], urls[1:])
    return UploadResult(urls[0], urls[1:], False)
