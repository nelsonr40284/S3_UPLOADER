"""Utilidades: tamaños, nombres de archivo, content-types y detección de URLs."""

from __future__ import annotations

import mimetypes
import os
import re
import shutil
import time
import unicodedata
from urllib.parse import quote, unquote, urlparse

from .config import DOWNLOAD_PATH, DISK_MIN_FREE, MAX_FILE_SIZE, log

# --------------------------------------------------------------------------
# Tamaños
# --------------------------------------------------------------------------


def format_size(num: float | int | None) -> str:
    """1234567 -> '1.2 MB'."""
    try:
        num = float(num or 0)
    except (TypeError, ValueError):
        return "0 B"
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(num) < 1024.0 or unit == "TB":
            if unit == "B":
                return f"{int(num)} B"
            return f"{num:.1f} {unit}".replace(".0 ", " ")
        num /= 1024.0
    return f"{num:.1f} TB"


def human_eta(seconds: float | None) -> str:
    if not seconds or seconds <= 0 or seconds == float("inf"):
        return ""
    seconds = int(seconds)
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m {seconds % 60}s"
    return f"{seconds // 3600}h {(seconds % 3600) // 60}m"


# --------------------------------------------------------------------------
# Nombres de archivo
# --------------------------------------------------------------------------

_CONTENT_TYPE_TO_EXT = {
    "image/jpeg": ".jpg",
    "image/png": ".png",
    "image/gif": ".gif",
    "image/webp": ".webp",
    "image/bmp": ".bmp",
    "video/mp4": ".mp4",
    "video/webm": ".webm",
    "video/x-matroska": ".mkv",
    "video/quicktime": ".mov",
    "audio/mpeg": ".mp3",
    "audio/mp4": ".m4a",
    "audio/aac": ".aac",
    "audio/ogg": ".ogg",
    "audio/opus": ".opus",
    "audio/flac": ".flac",
    "audio/wav": ".wav",
    "application/pdf": ".pdf",
    "application/zip": ".zip",
    "application/x-rar-compressed": ".rar",
    "application/x-7z-compressed": ".7z",
    "application/gzip": ".gz",
    "application/x-tar": ".tar",
    "application/x-msdownload": ".exe",
    "application/vnd.android.package-archive": ".apk",
    "application/epub+zip": ".epub",
    "text/plain": ".txt",
    "text/html": ".html",
    "application/json": ".json",
    "application/msword": ".doc",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document": ".docx",
    "application/vnd.ms-excel": ".xls",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": ".xlsx",
    "application/vnd.openxmlformats-officedocument.presentationml.presentation": ".pptx",
}
_EXT_TO_CONTENT_TYPE = {ext: ct for ct, ext in _CONTENT_TYPE_TO_EXT.items()}
_EXT_TO_CONTENT_TYPE.update(
    {
        ".jpeg": "image/jpeg",
        ".m4v": "video/x-m4v",
        ".3gp": "video/3gpp",
        ".avi": "video/x-msvideo",
        ".opus": "audio/opus",
        ".apk": "application/vnd.android.package-archive",
    }
)

IMAGE_EXT = {".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp"}
VIDEO_EXT = {".mp4", ".mkv", ".mov", ".avi", ".webm", ".m4v", ".3gp"}
AUDIO_EXT = {".mp3", ".wav", ".m4a", ".aac", ".flac"}


def ext_from_content_type(ct: str | None) -> str:
    """'image/png; charset=x' -> '.png' ('' si no se conoce)."""
    if not ct:
        return ""
    base = ct.split(";")[0].strip().lower()
    return _CONTENT_TYPE_TO_EXT.get(base, "")


def guess_content_type(filename: str | None) -> str:
    ext = os.path.splitext(filename or "")[1].lower()
    return (
        _EXT_TO_CONTENT_TYPE.get(ext)
        or mimetypes.guess_type(filename or "")[0]
        or "application/octet-stream"
    )


def content_disposition(filename: str | None) -> str:
    """Content-Disposition con el nombre original (RFC 5987 si no es ASCII)."""
    name = os.path.basename(filename or "archivo.bin") or "archivo.bin"
    try:
        name.encode("ascii")
        safe = name.replace("\\", "_").replace('"', "_")
        return f'attachment; filename="{safe}"'
    except UnicodeEncodeError:
        fallback = name.encode("ascii", "replace").decode().replace('"', "_")
        return (
            f'attachment; filename="{fallback}"; '
            f"filename*=UTF-8''{quote(name, safe='')}"
        )


def sanitize_filename(name: str | None, default: str = "archivo.bin") -> str:
    """Deja un nombre de archivo seguro (sin rutas ni caracteres raros)."""
    name = unquote(name or "").strip()
    name = os.path.basename(name.replace("\\", "/"))
    name = unicodedata.normalize("NFC", name)
    name = re.sub(r'[\x00-\x1f<>:"|?*]+', "_", name).strip(" ._")
    if len(name) > 200:  # truncar conservando la extensión
        stem, ext = os.path.splitext(name)
        name = stem[: max(20, 200 - len(ext))] + ext
    return name or default


def get_filename_from_url(url: str) -> str:
    """Nombre razonable a partir de la URL (sin query ni fragmento)."""
    try:
        path = urlparse(url).path
    except Exception:
        return ""
    raw = unquote(path.rstrip("/").rsplit("/", 1)[-1]) if "/" in path else ""
    return sanitize_filename(raw, default="") if raw else ""


def key_tail_name(filename: str) -> str:
    """Último segmento de la key S3: el nombre (casi) original, plegado a ASCII.

    Los gestores de descarga toman el nombre del último segmento de la URL, así
    que ahí va el nombre real del archivo (sin espacios ni acentos) y la
    unicidad la aporta un segmento intermedio aleatorio.
    """
    name = sanitize_filename(filename)
    name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode("ascii")
    name = re.sub(r"[^A-Za-z0-9._()-]+", "_", name).strip("._") or f"file_{int(time.time())}.bin"
    if len(name) > 180:
        stem, ext = os.path.splitext(name)
        name = (stem[: max(20, 180 - len(ext))].rstrip("._") or "file") + ext
    return name


def classify_ext(ext: str) -> str:
    """'imagen' | 'video' | 'audio' | 'archivo' según la extensión."""
    ext = (ext or "").lower()
    if ext in IMAGE_EXT:
        return "imagen"
    if ext in VIDEO_EXT:
        return "video"
    if ext in AUDIO_EXT:
        return "audio"
    return "archivo"


# --------------------------------------------------------------------------
# URLs
# --------------------------------------------------------------------------

URL_RE = re.compile(r"(https?://[^\s<>\"']+)", re.IGNORECASE)
_YT_HOSTS = {
    "youtube.com",
    "www.youtube.com",
    "m.youtube.com",
    "music.youtube.com",
    "youtu.be",
    "www.youtu.be",
    "youtube-nocookie.com",
    "www.youtube-nocookie.com",
}
_YT_VALID_QUALITIES = {"360", "480", "720", "1080", "best", "audio"}


def first_url(text: str) -> str | None:
    """Primera URL http(s) del texto, limpiando puntuación final."""
    match = URL_RE.search(text or "")
    if not match:
        return None
    return match.group(1).rstrip(").,;:!?]}\"'")


def is_youtube_url(url: str) -> bool:
    try:
        host = (urlparse(url).hostname or "").lower()
    except Exception:
        return False
    return host in _YT_HOSTS or any(host.endswith("." + base) for base in ("youtube.com", "youtu.be", "youtube-nocookie.com"))


def is_youtube_collection_url(url: str) -> bool:
    """Listas/playlists/canales: yt-dlp no baja 'un archivo' de ahí."""
    low = (url or "").lower()
    return ("/playlist" in low or "/@" in low or "/channel/" in low or "/c/" in low
            or "/user/" in low or "list=" in low)


def normalize_yt_quality(value: str | None) -> str | None:
    """Normaliza la calidad pedida ('720p', 'mp3', 'audio'...) o None."""
    if not value:
        return None
    v = str(value).strip().lower().replace(" ", "")
    if v in ("mp3", "m4a", "audio", "soloaudio", "soloaudio", "audioonly"):
        return "audio"
    if v in ("best", "max", "maxima", "máxima"):
        return "best"
    if v.endswith("p") and v[:-1].isdigit():
        v = v[:-1]
    if v.isdigit() and v in _YT_VALID_QUALITIES:
        return v
    return None


def quality_label(q: str) -> str:
    return "solo audio (MP3)" if q == "audio" else (
        "máxima disponible" if q == "best" else f"{q}p"
    )


def mask_phone(phone: str | None) -> str:
    p = str(phone or "")
    return f"{p[:5]}…{p[-2:]}" if len(p) >= 8 else p


# --------------------------------------------------------------------------
# Disco / limpieza
# --------------------------------------------------------------------------


def check_disk_space(required_extra: int = 0) -> None:
    """Lanza RuntimeError si no hay espacio suficiente para la descarga."""
    try:
        os.makedirs(DOWNLOAD_PATH, exist_ok=True)
        free = shutil.disk_usage(DOWNLOAD_PATH).free
    except OSError as err:  # pragma: no cover - entorno raro
        raise RuntimeError(f"no se pudo comprobar el espacio en disco: {err}") from err
    need = DISK_MIN_FREE + max(0, required_extra)
    if free < need:
        raise RuntimeError(
            f"no hay espacio suficiente en disco "
            f"({format_size(free)} libres, se necesitan ~{format_size(need)})"
        )


def check_max_size(size: int | None) -> None:
    if size and size > MAX_FILE_SIZE:
        raise RuntimeError(
            f"el archivo pesa {format_size(size)} y el límite es "
            f"{format_size(MAX_FILE_SIZE)} (MAX_FILE_SIZE_MB)"
        )


def cleanup_paths(*paths: str | None) -> None:
    """Borra archivos y carpetas temporales, sin fallar si ya no están."""
    for path in paths:
        if not path:
            continue
        try:
            if os.path.isdir(path):
                shutil.rmtree(path, ignore_errors=True)
            elif os.path.exists(path):
                os.unlink(path)
        except OSError as err:  # pragma: no cover
            log.warning("no se pudo borrar %s: %s", path, err)


def new_temp_dir(tag: str) -> str:
    """Carpeta temporal única dentro de DOWNLOAD_PATH."""
    path = os.path.join(DOWNLOAD_PATH, f"{tag}_{int(time.time())}_{os.getpid()}_{os.urandom(3).hex()}")
    os.makedirs(path, exist_ok=True)
    return path
