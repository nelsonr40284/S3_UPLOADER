"""Configuración del bot S3 Uploader.

Todo se controla por variables de entorno (ver .env.example) para que el bot
funcione igual en local, en Docker y en Render/systemd. Los nombres de las
variables de S3 son los mismos del bot original de Telegram, así que una
configuración existente se puede reutilizar tal cual.
"""

from __future__ import annotations

import logging
import os

APP_NAME = "s3uploader-sin-youtube"
BOT_NAME = os.environ.get("BOT_NAME", "S3 Uploader").strip() or "S3 Uploader"

# --------------------------------------------------------------------------
# S3 (por defecto: bucket público de toDus, igual que el bot original)
# --------------------------------------------------------------------------
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "https://s3.todus.cu").rstrip("/")
S3_BUCKET = os.environ.get("S3_BUCKET", "stream").strip("/")
S3_REGION = os.environ.get("S3_REGION", "us-east-1")
S3_ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "public")
S3_SECRET_KEY = os.environ.get("S3_SECRET_KEY", "public")
# S3_UNSIGNED=1 -> PUT anónimo directo (toDus y buckets públicos).
# S3_UNSIGNED=0 -> PUT firmado con boto3 (AWS, MinIO, R2, Backblaze...).
S3_UNSIGNED = os.environ.get("S3_UNSIGNED", "1") == "1"


def _parse_prefixes() -> list[str]:
    """Lista de namespaces candidatos para las keys.

    El bucket público de toDus barre objetos anónimos según el namespace de la
    key y cambia las reglas sin aviso, por eso se prueban varios. Formato de
    key: ``<prefijo>/<usuario>/<rand8>/<nombre>``. El prefijo admite el
    placeholder ``{user_id}``.
    """
    default = ["hi", "users/df", "dk/tg_{user_id}"]
    raw = os.environ.get("S3_KEY_PREFIXES", "").strip()
    legacy = os.environ.get("S3_KEY_PREFIX", "users/df").strip().strip("/")

    if raw:
        out: list[str] = []
        for item in raw.split(","):
            item = item.strip().strip("/")
            if item == "users":  # valor heredado del render.yaml viejo
                item = "users/df"
            if item and item.lower() not in ("none", "-") and item not in out:
                out.append(item)
        return out or list(default)

    if legacy.lower() in ("none", "-"):
        return [""]  # raíz del bucket: solo para buckets propios
    if legacy and legacy != "users/df":
        return [legacy]  # elección explícita: se respeta tal cual
    return list(default)


S3_KEY_PREFIXES = _parse_prefixes()
# A cuántos namespaces subir cada archivo (2 = principal + espejo).
S3_MIRRORS = max(1, int(os.environ.get("S3_MIRRORS", "2") or "2"))
S3_UPLOAD_RETRIES = max(1, int(os.environ.get("S3_UPLOAD_RETRIES", "3") or "3"))
S3_UPLOAD_TIMEOUT = int(os.environ.get("S3_UPLOAD_TIMEOUT", "1800") or "1800")
# Verificación HEAD del objeto antes de entregar el enlace.
S3_VERIFY_UPLOAD = os.environ.get("S3_VERIFY_UPLOAD", "1") == "1"
S3_VERIFY_ATTEMPTS = max(1, int(os.environ.get("S3_VERIFY_ATTEMPTS", "6") or "6"))
# Espera anti-barrido. Con S3_DELIVER_FAST=1 el enlace se entrega de inmediato
# y un guardián en segundo plano re-verifica a los N segundos y avisa por chat
# si el servidor borró alguna copia. 0 = desactivado.
S3_SETTLE_SECONDS = int(os.environ.get("S3_SETTLE_SECONDS", "150") or "0")
S3_DELIVER_FAST = os.environ.get("S3_DELIVER_FAST", "1") == "1"
S3_USER_AGENT = os.environ.get("S3_USER_AGENT", f"{BOT_NAME}/2.0 (+deltachat)")

# --------------------------------------------------------------------------
# Descargas
# --------------------------------------------------------------------------
DOWNLOAD_PATH = os.environ.get("DOWNLOAD_PATH", os.path.expanduser("~/.local/share/s3uploader-sin-youtube"))
MAX_FILE_SIZE = int(os.environ.get("MAX_FILE_SIZE_MB", "2000") or "2000") * 1024 * 1024
CHUNK_SIZE = int(os.environ.get("CHUNK_SIZE_MB", "16") or "16") * 1024 * 1024
URL_DOWNLOAD_RETRIES = max(1, int(os.environ.get("URL_DOWNLOAD_RETRIES", "4") or "4"))
# Timeout por intento: solo se acotan conexión y silencio entre lecturas
# (un total bajo mataría descargas lentas a mitad de camino).
DL_CONNECT_TIMEOUT = int(os.environ.get("DL_CONNECT_TIMEOUT", "30") or "30")
DL_SOCK_READ_TIMEOUT = int(os.environ.get("DL_SOCK_READ_TIMEOUT", "300") or "300")
DL_TOTAL_TIMEOUT = int(os.environ.get("DL_TOTAL_TIMEOUT", "3600") or "3600")
PARALLEL_URL_DOWNLOAD = os.environ.get("PARALLEL_URL_DOWNLOAD", "1") == "1"
PARALLEL_URL_PARTS = max(1, min(16, int(os.environ.get("PARALLEL_URL_PARTS", "4") or "4")))
PARALLEL_URL_MIN_SIZE = (
    int(os.environ.get("PARALLEL_URL_MIN_SIZE_MB", "50") or "50") * 1024 * 1024
)
DISK_MIN_FREE = int(os.environ.get("DISK_MIN_FREE_MB", "200") or "200") * 1024 * 1024

# --------------------------------------------------------------------------
# Seguridad / comportamiento
# --------------------------------------------------------------------------
SSRF_BLOCK_PRIVATE = os.environ.get("SSRF_BLOCK_PRIVATE", "1") == "1"
# Lista CSV de direcciones Delta Chat autorizadas. Vacío = todo el mundo.
_allowed_env = os.environ.get("ALLOWED_DC_ADDRS", "").strip()
ALLOWED_DC_ADDRS: set[str] | None = (
    {a.strip().lower() for a in _allowed_env.split(",") if a.strip()}
    if _allowed_env
    else None
)
# Administradores extra además del grupo "Bot Admins" de deltabot-cli.
_admin_env = os.environ.get("ADMIN_DC_ADDRS", "").strip()
ADMIN_DC_ADDRS: set[str] = {a.strip().lower() for a in _admin_env.split(",") if a.strip()}
# Por defecto solo se entrega la URL (ahorra datos); /sendfile reenvía también.
SEND_FILE_BY_DEFAULT = os.environ.get("SEND_FILE_BY_DEFAULT", "0") == "1"
ALWAYS_SHOW_S3_URL = os.environ.get("ALWAYS_SHOW_S3_URL", "1") == "1"
# Trabajos concurrentes globales y por usuario.
MAX_CONCURRENT_JOBS = max(1, int(os.environ.get("MAX_CONCURRENT_JOBS", "2") or "2"))
LINKS_HISTORY_MAX = max(10, int(os.environ.get("LINKS_HISTORY_MAX", "100") or "100"))

# --------------------------------------------------------------------------
# toDus oficial (opcional, requiere `pip install todus-sdk==1.10.2`)
# --------------------------------------------------------------------------
TODUS_VERIFY_SSL = os.environ.get("TODUS_VERIFY_SSL", "1") != "0"
TODUS_UPLOAD_MODE = (os.environ.get("TODUS_UPLOAD_MODE", "auto").strip().lower() or "auto")
TODUS_PHONE = os.environ.get("TODUS_PHONE", "").strip()
TODUS_PASSWORD = os.environ.get("TODUS_PASSWORD", "").strip()
TODUS_PERSISTENT = os.environ.get("TODUS_PERSISTENT", "1") == "1"
TODUS_ANON_MIRROR = os.environ.get("TODUS_ANON_MIRROR", "0") == "1"
# Reservar como FILE (0) para que el enlace se pueda bajar fuera de la app.
TODUS_UPLOAD_AS_FILE = os.environ.get("TODUS_UPLOAD_AS_FILE", "1") == "1"

# --------------------------------------------------------------------------
# Logging
# --------------------------------------------------------------------------
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO").upper()


def setup_logging() -> logging.Logger:
    """Configura logging de la librería (deltabot-cli ya pone el del CLI)."""
    logging.basicConfig(
        level=LOG_LEVEL, format="%(asctime)s - %(levelname)s - %(name)s - %(message)s"
    )
    logging.getLogger("aiohttp.access").setLevel(logging.WARNING)
    os.makedirs(DOWNLOAD_PATH, exist_ok=True)
    return logging.getLogger("s3uploader")


log = setup_logging()
