"""Textos del bot (español, pensados para Delta Chat / ArcaneChat).

Delta Chat no tiene botones inline, así que todo se resuelve con comandos y
mensajes de texto claros. Los mensajes largos se evitan: los clientes móviles
muestran mejor las tarjetas cortas.
"""

from __future__ import annotations

from .config import BOT_NAME
from .util import format_size, human_eta

ICON_OK = "✓"
ICON_ERROR = "✗"
ICON_HOURGLASS = "⏳"
ICON_CANCEL = "⊘"
ICON_LINK = "🔗"
ICON_FILE = "📄"
ICON_CLOUD = "☁"


def result_card(
    filename: str,
    size: int | None,
    url: str,
    mirrors: list[str] | None = None,
    kind: str = "archivo",
    source: str | None = None,
    sent_file: bool = False,
    note: str | None = None,
) -> str:
    """Tarjeta final: estado, nombre, metadatos y enlace(s)."""
    lines = [f"{ICON_OK} Subido a S3"]
    if source:
        lines.append(f"📎 Origen: {source}")
    lines.append(f"{ICON_FILE} {filename}")
    meta = []
    if kind and kind != "archivo":
        meta.append(kind)
    if size:
        meta.append(format_size(size))
    meta.append("nube")
    lines.append(" · ".join(meta))
    if sent_file:
        lines.append("También te lo envío como adjunto.")
    lines.append("")
    lines.append(f"{ICON_LINK} {url}")
    for mirror in mirrors or []:
        lines.append(f"{ICON_LINK} {mirror} (espejo)")
    if note:
        lines.append("")
        lines.append(note)
    return "\n".join(lines)


def progress(step: str, filename: str | None = None, size: int | None = None,
             pct: int | None = None, extra: str = "") -> str:
    """Línea de estado ('⏳ Subiendo 45% archivo.mp4 · 12 MB')."""
    verbs = {
        "downloading": "Descargando",
        "uploading": "Subiendo",
        "receiving": "Recibiendo",
        "extracting": "Obteniendo info",
        "converting": "Procesando",
        "verifying": "Verificando enlace",
        "queued": "En cola",
    }
    text = f"{ICON_HOURGLASS} {verbs.get(step, 'Procesando')}"
    if pct is not None:
        text += f" {pct}%"
    parts = [text]
    if filename:
        parts.append(filename)
    if size:
        parts.append(f"· {format_size(size)}")
    if extra:
        parts.append(extra)
    return " ".join(parts)


def speed_note(done: int, total: int | None, elapsed: float) -> str:
    """'· 2.1 MB/s · quedan 1m 20s' a partir del avance."""
    if not elapsed or done <= 0:
        return ""
    bps = done / elapsed
    out = f"· {format_size(bps)}/s"
    if total and bps > 0:
        eta = human_eta((total - done) / bps)
        if eta:
            out += f" · quedan {eta}"
    return out


def error(msg: str) -> str:
    return f"{ICON_ERROR} {msg}"


def cancelled() -> str:
    return f"{ICON_CANCEL} Cancelado."


def no_url() -> str:
    return (
        "Envíame un enlace (http/https) o adjunta un archivo y lo subo a la "
        "nube. Escribe /help para ver todo lo que puedo hacer."
    )


def unauthorized() -> str:
    return f"{ICON_ERROR} No estás autorizado para usar este bot."


def no_active_job() -> str:
    return "No tienes trabajos activos."


def queued(position: int) -> str:
    return f"{ICON_HOURGLASS} En cola (posición {position})…"


def sendfile_state(enabled: bool) -> str:
    if enabled:
        return (
            f"{ICON_OK} Modo adjunto **activado**.\n\n"
            "A partir de ahora recibirás el archivo además del enlace "
            "(consume más datos)."
        )
    return (
        f"{ICON_OK} Modo adjunto **desactivado**.\n\n"
        "Solo recibirás el enlace S3 (ahorra datos)."
    )


def todus_status(info: dict) -> str:
    lines = ["📲 **Cuenta de toDus (vía oficial)**", ""]
    if not info.get("phone") or not info.get("has_password"):
        lines += [
            "Estado: sin cuenta configurada → las subidas van por la vía anónima.",
            "",
            "Para activarla: /toduslogin NÚMERO (registro por SMS), "
            "/toduslogin NÚMERO CONTRASEÑA si ya la tienes, o define "
            "TODUS_PHONE / TODUS_PASSWORD.",
        ]
    else:
        from .util import mask_phone
        import time

        lines.append(f"Número: {mask_phone(info.get('phone'))}")
        exp = info.get("jwt_exp") or 0
        if info.get("has_jwt") and exp:
            lines.append(
                "Sesión: activa (token hasta "
                + time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(exp)) + ")"
            )
        elif info.get("has_jwt"):
            lines.append("Sesión: activa")
        else:
            lines.append("Sesión: credenciales guardadas; el login se hace al subir.")
        via = (
            "oficial (reserva del servidor)"
            if info.get("official")
            else f"anónima (TODUS_UPLOAD_MODE={info.get('mode')})"
        )
        lines.append(f"Vía de subida: {via}")
    lines += ["", "/toduslogin · /toduscode · /todusstatus · /toduslogout"]
    return "\n".join(lines)


def help_text(is_admin: bool = False) -> str:
    lines = [
        f"🤖 **{BOT_NAME}** — sube archivos a la nube y te devuelve el enlace",
        "",
        "**Qué puedo hacer**",
        "  • Esta versión no admite enlaces de YouTube",
        "  • Envíame un enlace http(s) y lo descargo y lo subo",
        "  • Adjunta un archivo (foto, video, audio, documento) y lo subo",
        "",
        "Por defecto solo te devuelvo el **enlace** (ahorra datos).",
        "Usa /sendfile si además quieres el archivo como adjunto.",
        "",
        "**Comandos**",
        "  /status — trabajos en curso o en cola",
        "  /cancel — cancela tu trabajo actual y vacía tu cola",
        "  /sendfile — activa/desactiva recibir el archivo además del enlace",
        "  /txt [N] — te mando un .txt con tus últimos N enlaces",
        "  /txt clear — borra tu historial de enlaces",
        "  /help — esta ayuda",
        "",
        "Puedes mandar **varios archivos seguidos**: se procesan en cola, uno a "
        "uno, y al final puedes pedir el .txt con todos los enlaces.",
        "",
        "Descarga los enlaces pronto: el bucket público de toDus puede purgar "
        "archivos sin aviso (por eso te doy también un espejo).",
    ]
    if is_admin:
        lines += [
            "",
            "**Admin — cuenta de toDus (vía oficial)**",
            "  /toduslogin NÚMERO [CONTRASEÑA] — login por SMS o con contraseña",
            "  /toduscode 123456 — completar el login por SMS",
            "  /todusstatus — estado de la sesión",
            "  /toduslogout — cerrar sesión (vuelve a la vía anónima)",
            "",
            "Los administradores son los miembros del grupo **Bot Admins** "
            "(enlace con `./bot.py admin`).",
        ]
    return "\n".join(lines)
