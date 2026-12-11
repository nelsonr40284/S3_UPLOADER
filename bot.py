#!/usr/bin/env python3
"""S3 Uploader — bot de Delta Chat / ArcaneChat construido con deltabot-cli.

Adaptación del bot de Telegram ``nelsondev2/TGS3BOT``: mismo objetivo (descargar
un enlace o recibir un archivo, subirlo a S3 y devolver SIEMPRE la URL pública),
misma configuración por variables de entorno, pero sin Telethon: aquí el
transporte es Delta Chat (chatmail) y el CLI/gestión de cuentas lo pone
``deltabot-cli``.

Uso rápido::

    ./bot.py init DCACCOUNT:https://nine.testrun.org/new
    ./bot.py setprofile --name "S3 Uploader" --avatar assets/icon.png
    ./bot.py serve

Comandos del bot (en el chat):
    /help /status /cancel /sendfile /txt /info
    /toduslogin /toduscode /todusstatus /toduslogout   (solo admins)
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import sys
import tempfile
import time
from pathlib import Path

# Permite ejecutar ./bot.py desde cualquier carpeta
sys.path.insert(0, str(Path(__file__).resolve().parent))

# Leer .env junto a bot.py antes de importar la configuración. Las variables
# ya presentes en el entorno tienen prioridad (Docker, systemd, etc.).
from s3bot.env import load_env  # noqa: E402

load_env()

from deltabot_cli import BotCli  # noqa: E402
from deltachat2 import Bot, EventType, events  # noqa: E402,F401

from s3bot import links, texts, todus  # noqa: E402
from s3bot.config import (  # noqa: E402
    ADMIN_DC_ADDRS,
    ALLOWED_DC_ADDRS,
    APP_NAME,
    BOT_NAME,
    DOWNLOAD_PATH,
    S3_BUCKET,
    S3_ENDPOINT,
    S3_KEY_PREFIXES,
    S3_MIRRORS,
    S3_UNSIGNED,
    SEND_FILE_BY_DEFAULT,
    log,
)
from s3bot.jobs import Job, JobQueue, Runner  # noqa: E402
from s3bot.pipeline import (  # noqa: E402
    Chat,
    Context,
    ensure_attachment,
    process_attachment,
    process_url,
)
from s3bot.util import (  # noqa: E402
    first_url,
    mask_phone,
    is_youtube_url,
)

try:  # deltachat2 >= 2.x
    from deltachat2 import MessageData as MsgData
except ImportError:  # pragma: no cover - versiones antiguas
    from deltachat2 import MsgData  # type: ignore[attr-defined,no-redef]

cli = BotCli(APP_NAME, log_level="info")
runner = Runner()
queue = JobQueue()

# --------------------------------------------------------------------------
# Preferencias por usuario (persistentes)
# --------------------------------------------------------------------------
_PREFS_FILE = os.path.join(DOWNLOAD_PATH, "prefs.json")
_prefs: dict | None = None

_todus_pending: dict[str, dict] = {}  # addr -> {phone, ts}


def _prefs_load() -> dict:
    global _prefs
    if _prefs is None:
        try:
            with open(_PREFS_FILE, encoding="utf-8") as fh:
                data = json.load(fh)
            _prefs = data if isinstance(data, dict) else {}
        except (OSError, ValueError):
            _prefs = {}
        _prefs.setdefault("users", {})
    return _prefs


def _prefs_save() -> None:
    try:
        os.makedirs(os.path.dirname(_PREFS_FILE), exist_ok=True)
        tmp = f"{_PREFS_FILE}.tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(_prefs_load(), fh, ensure_ascii=False)
        os.replace(tmp, _PREFS_FILE)
    except OSError as err:
        log.warning("no se pudieron guardar las preferencias: %s", err)


def _user_prefs(addr: str) -> dict:
    users = _prefs_load().setdefault("users", {})
    return users.setdefault(addr, {})


def _sendfile_enabled(addr: str) -> bool:
    return bool(_user_prefs(addr).get("sendfile", SEND_FILE_BY_DEFAULT))


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------


def _addr_of(msg) -> str:
    try:
        return (msg.sender.address or "").lower()
    except AttributeError:
        return ""


def _allowed(addr: str) -> bool:
    if ALLOWED_DC_ADDRS is None:
        return True
    return addr in ALLOWED_DC_ADDRS or addr in ADMIN_DC_ADDRS


def _is_admin(bot: Bot, accid: int, msg) -> bool:
    addr = _addr_of(msg)
    if addr and addr in ADMIN_DC_ADDRS:
        return True
    try:
        return cli.is_admin(bot.rpc, accid, msg.from_id)
    except Exception:  # noqa: BLE001 - p.ej. cuenta sin configurar
        return False


def _reply(bot: Bot, accid: int, msg, text: str, file: str | None = None,
           filename: str | None = None) -> int:
    return bot.rpc.send_msg(
        accid, msg.chat_id, MsgData(text=text or None, file=file, filename=filename)
    )


def _submit(coro) -> None:
    """Programa una corrutina en el hilo de trabajo."""

    def _done(fut) -> None:
        try:
            err = fut.exception()
        except Exception:  # cancelado
            return
        if err:
            log.error("trabajo en segundo plano falló: %s", err)

    try:
        runner.submit(coro).add_done_callback(_done)
    except Exception as err:  # noqa: BLE001
        log.exception("no se pudo programar el trabajo: %s", err)


def _enqueue(bot: Bot, accid: int, msg, kind: str, label: str, coro_factory,
             data: dict | None = None) -> None:
    """Encola un trabajo y avisa al usuario si hay otros por delante."""
    addr = _addr_of(msg)
    chat = Chat(bot.rpc, accid, msg.chat_id, addr)

    async def _run(job: Job) -> None:
        ctx = Context(chat, addr, send_file=_sendfile_enabled(addr))
        await coro_factory(ctx, job)

    job = Job(user=addr, kind=kind, label=label, run=_run)
    job.data.update(data or {})

    async def _enqueue_it() -> int:
        return await queue.enqueue(job)

    try:
        from concurrent.futures import TimeoutError as FutTimeout

        ahead = runner.submit(_enqueue_it()).result(timeout=15)
    except FutTimeout:
        log.error("timeout encolando el trabajo %s", job.id)
        ahead = 0
    except Exception as err:  # noqa: BLE001
        log.exception("no se pudo encolar: %s", err)
        ahead = 0
    if ahead:
        _reply(bot, accid, msg, texts.queued(ahead + 1))
    log.info("nuevo trabajo %s (%s) de %s: %s", job.id, kind, addr, label)


def _has_attachment(msg) -> bool:
    if msg.file or msg.file_name:
        return True
    try:
        return str(msg.view_type) not in ("Text", "Unknown")
    except Exception:  # noqa: BLE001
        return False


# --------------------------------------------------------------------------
# Eventos
# --------------------------------------------------------------------------


@cli.on(events.RawEvent)
def log_event(bot: Bot, _accid: int, event) -> None:
    """Log de los eventos INFO/WARNING/ERROR del núcleo.

    deltachat2 entrega aquí el objeto de evento concreto (EventTypeInfo,
    EventTypeWarning, EventTypeError…) con el texto en ``.msg``.
    """
    text = getattr(event, "msg", None)
    if not text:
        return
    name = type(event).__name__.lower()
    if "warning" in name:
        bot.logger.warning(text)
    elif "error" in name:
        bot.logger.error(text)
    else:
        bot.logger.debug(text)


@cli.on(events.NewMessage())
def on_message(bot: Bot, accid: int, event) -> None:
    """Mensajes sin comando: enlaces o archivos adjuntos."""
    msg = event.msg
    text = (msg.text or "").strip()
    if text.startswith(bot.command_prefix):
        return  # los comandos tienen su propio handler
    addr = _addr_of(msg)
    if not _allowed(addr):
        _reply(bot, accid, msg, texts.unauthorized())
        return

    # --- código SMS de toDus suelto mientras hay login en curso ---
    pending_login = _todus_pending.get(addr)
    if pending_login and 4 <= len(text.replace(" ", "")) <= 8 and text.replace(" ", "").isdigit():
        if time.time() - pending_login["ts"] <= 300:
            _todus_validate(bot, accid, msg, pending_login["phone"], text.replace(" ", ""))
        else:
            _todus_pending.pop(addr, None)
            _reply(bot, accid, msg, texts.error(
                "El código caducó (5 min). Empieza de nuevo con /toduslogin."
            ))
        return

    # --- archivo adjunto ---
    if _has_attachment(msg):
        async def _factory(ctx, job):
            path, filename, size = await ensure_attachment(bot.rpc, accid, msg)
            job.data.update({"path": path, "filename": filename, "size": size})
            await process_attachment(ctx, job)

        _enqueue(bot, accid, msg, "file", msg.file_name or "adjunto", _factory)
        return

    # --- enlace ---
    url = first_url(text)
    if not url:
        _reply(bot, accid, msg, texts.no_url())
        return
    if is_youtube_url(url):
        _reply(bot, accid, msg, texts.error("Esta versión no descarga ni sube enlaces de YouTube."))
        return
    _enqueue(bot, accid, msg, "url", url, process_url, {"url": url})


# --------------------------------------------------------------------------
# Comandos
# --------------------------------------------------------------------------


@cli.on(events.NewMessage(command="/help"))
@cli.on(events.NewMessage(command="/start"))
def cmd_help(bot: Bot, accid: int, event) -> None:
    """Mostrar la ayuda del bot"""
    msg = event.msg
    if not _allowed(_addr_of(msg)):
        _reply(bot, accid, msg, texts.unauthorized())
        return
    _reply(bot, accid, msg, texts.help_text(is_admin=_is_admin(bot, accid, msg)))


@cli.on(events.NewMessage(command="/status"))
def cmd_status(bot: Bot, accid: int, event) -> None:
    """Ver los trabajos en curso o en cola"""
    msg = event.msg
    addr = _addr_of(msg)
    if not _allowed(addr):
        _reply(bot, accid, msg, texts.unauthorized())
        return
    count = queue.pending(addr)
    if count:
        _reply(bot, accid, msg, f"⏳ Tienes {count} trabajo(s) en curso o en cola.")
    else:
        _reply(bot, accid, msg, "✓ Sin trabajos activos.")


@cli.on(events.NewMessage(command="/cancel"))
def cmd_cancel(bot: Bot, accid: int, event) -> None:
    """Cancelar el trabajo actual y vaciar la cola"""
    msg = event.msg
    addr = _addr_of(msg)
    if not _allowed(addr):
        _reply(bot, accid, msg, texts.unauthorized())
        return
    result = {}

    async def _cancel() -> None:
        result["r"] = await queue.cancel_user(addr)

    try:
        runner.submit(_cancel()).result(timeout=15)
    except Exception:  # noqa: BLE001
        log.exception("no se pudo cancelar")
    if result.get("r") == "none":
        _reply(bot, accid, msg, texts.no_active_job())
    else:
        _reply(bot, accid, msg, texts.cancelled())


@cli.on(events.NewMessage(command="/sendfile"))
def cmd_sendfile(bot: Bot, accid: int, event) -> None:
    """Activar/desactivar recibir el archivo además del enlace"""
    msg = event.msg
    addr = _addr_of(msg)
    if not _allowed(addr):
        _reply(bot, accid, msg, texts.unauthorized())
        return
    prefs = _user_prefs(addr)
    prefs["sendfile"] = not bool(prefs.get("sendfile", SEND_FILE_BY_DEFAULT))
    _prefs_save()
    _reply(bot, accid, msg, texts.sendfile_state(prefs["sendfile"]))


@cli.on(events.NewMessage(command="/info"))
def cmd_info(bot: Bot, accid: int, event) -> None:
    """Ver la configuración de S3 del bot"""
    msg = event.msg
    if not _allowed(_addr_of(msg)):
        _reply(bot, accid, msg, texts.unauthorized())
        return
    mode = "anónimo (unsigned PUT)" if S3_UNSIGNED else "firmado (boto3)"
    lines = [
        f"🗄 **{BOT_NAME}**",
        "",
        f"Endpoint: {S3_ENDPOINT}",
        f"Bucket: {S3_BUCKET}",
        f"Modo: {mode}",
        f"Namespaces: {', '.join(p or '(raíz)' for p in S3_KEY_PREFIXES)}",
        f"Espejos por archivo: {S3_MIRRORS}",
        f"Vía oficial toDus: {'sí' if todus.official_enabled() else 'no'}",
        f"Adjunto automático: {'sí' if _sendfile_enabled(_addr_of(msg)) else 'no'}",
    ]
    _reply(bot, accid, msg, "\n".join(lines))


@cli.on(events.NewMessage(command="/txt"))
def cmd_txt(bot: Bot, accid: int, event) -> None:
    """Recibir un .txt con tus últimos enlaces: /txt [N] (o /txt clear)"""
    msg = event.msg
    addr = _addr_of(msg)
    if not _allowed(addr):
        _reply(bot, accid, msg, texts.unauthorized())
        return
    args = (event.payload or "").split()
    if args and args[0].lower() in ("clear", "limpiar", "borrar"):
        links.clear(addr)
        _reply(bot, accid, msg, "✓ Historial de enlaces borrado.")
        return
    limit = None
    if args:
        if not args[0].isdigit() or int(args[0]) <= 0:
            _reply(bot, accid, msg, texts.error(
                "Indica un número válido mayor que 0.\n"
                "Ejemplo: /txt 3 (últimos 3 enlaces) o /txt clear."
            ))
            return
        limit = int(args[0])
    results = links.get(addr, limit=limit)
    if not results:
        _reply(bot, accid, msg, texts.error("No tienes enlaces generados todavía."))
        return
    try:
        directory = tempfile.mkdtemp(prefix="enlaces_", dir=DOWNLOAD_PATH)
        path = links.write_idm_txt(results, directory)
        caption = (
            f"📋 {len(results)} enlace(s), uno por línea y cada uno con su nombre "
            "de archivo (formato de importación de 1DM+/IDM).\n\n"
            "En 1DM+/IDM: + → «Importar enlaces desde archivo», o abre el .txt, "
            "copia todo y usa «Importar desde el portapapeles»."
        )
        _reply(bot, accid, msg, caption, file=path, filename=os.path.basename(path))
    except Exception as err:  # noqa: BLE001
        log.exception("no se pudo generar el .txt")
        _reply(bot, accid, msg, texts.error(f"No se pudo enviar el .txt: {err}"))


# Comandos de versiones anteriores: no encolar descargas de YouTube.
@cli.on(events.NewMessage(command="/yt"))
@cli.on(events.NewMessage(command="/ytmp3"))
@cli.on(events.NewMessage(command="/ytaudio"))
@cli.on(events.NewMessage(command="/ytquality"))
@cli.on(events.NewMessage(command="/ytcookies"))
def cmd_youtube_unavailable(bot: Bot, accid: int, event) -> None:
    if _allowed(_addr_of(event.msg)):
        _reply(bot, accid, event.msg, texts.error("Esta versión no admite descargas ni subidas de YouTube."))


# ----------------------------- toDus (admin) -------------------------------


def _todus_ready() -> bool:
    return todus.TODUS_AVAILABLE


@cli.on(events.NewMessage(command="/todusstatus"))
def cmd_todusstatus(bot: Bot, accid: int, event) -> None:
    """(admin) Estado de la cuenta de toDus"""
    msg = event.msg
    if not _is_admin(bot, accid, msg):
        _reply(bot, accid, msg, texts.error("Solo el administrador del bot."))
        return
    info = todus.status()
    extra = "" if _todus_ready() else (
        "\n\n⚠️ El SDK de toDus no está instalado en este servidor "
        "(./.venv/bin/python -m pip install -r requirements.txt)."
    )
    _reply(bot, accid, msg, texts.todus_status(info) + extra)


@cli.on(events.NewMessage(command="/toduslogin"))
def cmd_toduslogin(bot: Bot, accid: int, event) -> None:
    """(admin) Login en toDus: /toduslogin NUMERO [CONTRASEÑA]"""
    msg = event.msg
    addr = _addr_of(msg)
    if not _is_admin(bot, accid, msg):
        _reply(bot, accid, msg, texts.error("Solo el administrador del bot."))
        return
    if not _todus_ready():
        _reply(bot, accid, msg, texts.error(
            "El SDK de toDus no está instalado en este servidor: "
            "./.venv/bin/python -m pip install -r requirements.txt"
        ))
        return
    args = (event.payload or "").split()
    if not args:
        _reply(bot, accid, msg, texts.error(
            "Uso: /toduslogin NUMERO — registro por SMS\n"
            "     /toduslogin NUMERO CONTRASEÑA — si ya la tienes"
        ))
        return
    phone = args[0]
    password = args[1] if len(args) > 1 else ""

    if password:
        async def _login() -> None:
            try:
                normalized = await todus.login_with_password(phone, password)
                _reply(bot, accid, msg, f"✓ Sesión de toDus iniciada ({mask_phone(normalized)}).")
            except Exception as err:  # noqa: BLE001
                _reply(bot, accid, msg, texts.error(f"Login falló: {err}"))

        _submit(_login())
        return

    async def _request() -> None:
        try:
            normalized = await todus.request_code(phone)
            _todus_pending[addr] = {"phone": normalized, "ts": time.time()}
            _reply(bot, accid, msg, (
                f"📩 Código enviado por SMS a {mask_phone(normalized)}.\n"
                "Envíame el código (o /toduscode 123456). Caduca en 5 minutos."
            ))
        except Exception as err:  # noqa: BLE001
            _reply(bot, accid, msg, texts.error(f"No se pudo pedir el código: {err}"))

    _submit(_request())


@cli.on(events.NewMessage(command="/toduscode"))
def cmd_toduscode(bot: Bot, accid: int, event) -> None:
    """(admin) Completar el login por SMS: /toduscode 123456"""
    msg = event.msg
    addr = _addr_of(msg)
    if not _is_admin(bot, accid, msg):
        _reply(bot, accid, msg, texts.error("Solo el administrador del bot."))
        return
    code = (event.payload or "").replace(" ", "").strip()
    pending = _todus_pending.get(addr)
    if not pending:
        _reply(bot, accid, msg, texts.error(
            "No hay un login en curso. Empieza con /toduslogin NUMERO."
        ))
        return
    if time.time() - pending["ts"] > 300:
        _todus_pending.pop(addr, None)
        _reply(bot, accid, msg, texts.error("El código caducó. Empieza de nuevo con /toduslogin NUMERO."))
        return
    if not code.isdigit():
        _reply(bot, accid, msg, texts.error("El código debe ser numérico."))
        return
    _todus_validate(bot, accid, msg, pending["phone"], code)


def _todus_validate(bot: Bot, accid: int, msg, phone: str, code: str) -> None:
    addr = _addr_of(msg)

    async def _validate() -> None:
        try:
            normalized = await todus.validate_code(phone, code)
            _todus_pending.pop(addr, None)
            _reply(bot, accid, msg, (
                f"✓ Sesión de toDus iniciada ({mask_phone(normalized)}). "
                "Las próximas subidas usarán la vía oficial."
            ))
        except Exception as err:  # noqa: BLE001
            _reply(bot, accid, msg, texts.error(f"No se pudo validar el código o iniciar sesión: {err}"))

    _submit(_validate())


@cli.on(events.NewMessage(command="/toduslogout"))
def cmd_toduslogout(bot: Bot, accid: int, event) -> None:
    """(admin) Cerrar la sesión de toDus"""
    msg = event.msg
    if not _is_admin(bot, accid, msg):
        _reply(bot, accid, msg, texts.error("Solo el administrador del bot."))
        return
    todus.clear_credentials()
    _todus_pending.pop(_addr_of(msg), None)
    _reply(bot, accid, msg, "✓ Sesión de toDus cerrada. Se usará la vía anónima.")


# --------------------------------------------------------------------------
# Ciclo de vida
# --------------------------------------------------------------------------


@cli.on_init
def on_init(bot: Bot, args) -> None:
    log.info(
        "S3 Uploader | endpoint=%s bucket=%s modo=%s namespaces=%s espejos=%s "
        "config=%s",
        S3_ENDPOINT, S3_BUCKET, "unsigned" if S3_UNSIGNED else "firmado",
        S3_KEY_PREFIXES, S3_MIRRORS, args.config_dir,
    )


@cli.on_start
def on_start(bot: Bot, args) -> None:
    runner.start()
    _install_signal_handlers()
    log.info("Bot de Delta Chat escuchando. Escribe /help en el chat del bot.")


def _install_signal_handlers() -> None:
    def _handler(signum, _frame) -> None:
        log.info("señal %s recibida: cerrando (cancelando trabajos…)", signum)
        try:
            runner.submit(queue.shutdown())
        except Exception:  # noqa: BLE001
            pass
        raise SystemExit(0)

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _handler)
        except (ValueError, OSError):  # no estamos en el hilo principal
            pass


# --------------------------------------------------------------------------
# Subcomando: setprofile (lo usa start.sh)
# --------------------------------------------------------------------------


def setprofile(cli_obj: BotCli, bot: Bot, args) -> None:
    """configure the bot avatar, display name and status"""
    rpc = bot.rpc
    accounts = [args.account] if args.account else rpc.get_all_account_ids()
    if not accounts:
        log.error("no hay cuentas: ejecuta primero `./bot.py init ...`")
        sys.exit(1)
    avatar = os.path.abspath(args.avatar) if args.avatar else ""
    if avatar and not os.path.isfile(avatar):
        log.warning("el avatar no existe: %s (se ignora)", avatar)
        avatar = ""
    for accid in accounts:
        if not rpc.is_configured(accid):
            log.warning("cuenta #%s sin configurar: se omite", accid)
            continue
        rpc.set_config(accid, "bot", "1")
        rpc.set_config(accid, "displayname", args.name)
        if args.status:
            rpc.set_config(accid, "selfstatus", args.status)
        if avatar:
            rpc.set_config(accid, "selfavatar", avatar)
        addr = rpc.get_config(accid, "configured_addr") or "?"
        print(f"Cuenta #{accid} ({addr}):")
        print(f"  displayname = {rpc.get_config(accid, 'displayname')!r}")
        print(f"  selfstatus  = {rpc.get_config(accid, 'selfstatus')!r}")
        print(f"  selfavatar  = {rpc.get_config(accid, 'selfavatar')!r}")
        print(f"  bot         = {rpc.get_config(accid, 'bot')!r}")


def _ensure_rpc_server() -> None:
    """Añade al PATH el binario deltachat-rpc-server si no está visible.

    ``deltabot-cli`` busca ``deltachat-rpc-server`` en el PATH; el paquete
    ``deltachat-rpc-server`` (dependencia de ``deltachat2[full]``) lo instala en
    el ``bin`` del virtualenv, que no está en el PATH si no se activó la venv.
    """
    if shutil.which("deltachat-rpc-server"):
        return
    try:
        import deltachat_rpc_server

        candidate = os.path.dirname(os.path.abspath(deltachat_rpc_server.__file__))
        if os.path.exists(os.path.join(candidate, "deltachat-rpc-server")):
            os.environ["PATH"] = candidate + os.pathsep + os.environ.get("PATH", "")
    except Exception:  # noqa: BLE001 - si falla, el error real lo dará el CLI
        pass


def main() -> None:
    _ensure_rpc_server()
    sub = cli.add_subcommand(setprofile, name="setprofile")
    sub.add_argument("--name", default=BOT_NAME, help="display name (default: %(default)s)")
    sub.add_argument(
        "--avatar",
        default=os.environ.get("BOT_ICON", "assets/icon.png"),
        help="path to the avatar image (default: %(default)s)",
    )
    sub.add_argument(
        "--status",
        default=os.environ.get(
            "BOT_STATUS", "Sube tus archivos a S3 y te devuelve el enlace"
        ),
        help="profile status/bio (default: %(default)s)",
    )
    cli.start()


if __name__ == "__main__":
    main()
