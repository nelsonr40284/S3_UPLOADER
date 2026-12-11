"""Vía oficial de toDus (opcional): reserva ``todus:purl`` + PUT a la URL firmada.

Requiere ``todus-sdk==1.10.2`` (incluido en requirements.txt). Si el SDK no está
instalado, no hay cuenta configurada o cualquier paso falla, el bot sigue
funcionando con la vía anónima adaptativa de ``storage.py``. Es una adaptación
directa del flujo del bot original: la reserva se pide con ``persistent``
configurable usando internals del SDK (``_xmpp_session``/``_recv_all``), porque
su API pública siempre reserva con ``persistent='false'``.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import time
import tempfile

import aiohttp

from .config import (
    DOWNLOAD_PATH,
    S3_UPLOAD_RETRIES,
    S3_UPLOAD_TIMEOUT,
    S3_USER_AGENT,
    TODUS_PASSWORD,
    TODUS_PERSISTENT,
    TODUS_PHONE,
    TODUS_UPLOAD_AS_FILE,
    TODUS_UPLOAD_MODE,
    TODUS_VERIFY_SSL,
    log,
)
from .util import content_disposition, format_size

def _sdk_available() -> bool:
    """¿Está instalado el paquete ``todus-sdk``?"""
    try:
        import todus as _sdk  # noqa: F401
    except ImportError:
        return False
    return True


TODUS_AVAILABLE = _sdk_available()

_CREDS_FILE = os.path.join(DOWNLOAD_PATH, "todus_credentials.json")
_creds: dict | None = None
_lock = asyncio.Lock()


class TokenExpired(RuntimeError):
    """El JWT caducó: hay que volver a hacer login."""


class NotAvailable(RuntimeError):
    """El SDK no está instalado o no hay cuenta configurada."""


# --------------------------------------------------------------------------
# Credenciales
# --------------------------------------------------------------------------


def _load() -> dict:
    global _creds
    if _creds is None:
        data: dict = {}
        try:
            with open(_CREDS_FILE, encoding="utf-8") as fh:
                data = json.load(fh) or {}
        except (OSError, ValueError):
            data = {}
        _creds = {
            "phone": str(data.get("phone") or ""),
            "password": str(data.get("password") or ""),
            "jwt": str(data.get("jwt") or ""),
            "jwt_exp": float(data.get("jwt_exp") or 0),
        }
        if TODUS_PHONE:
            if _creds["phone"] != TODUS_PHONE:
                _creds["jwt"] = ""
                _creds["jwt_exp"] = 0
            _creds["phone"] = TODUS_PHONE
        if TODUS_PASSWORD:
            _creds["password"] = TODUS_PASSWORD
    return _creds


def _save() -> None:
    """Guarda las credenciales con permisos privados; un fallo no es éxito."""
    directory = os.path.dirname(_CREDS_FILE)
    os.makedirs(directory, mode=0o700, exist_ok=True)
    fd, path = tempfile.mkstemp(prefix=".todus-", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(_creds or {}, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(path, _CREDS_FILE)
    finally:
        if os.path.exists(path):
            os.unlink(path)


def _commit_credentials(phone: str, password: str, token: str) -> None:
    """No reemplaza una sesión válida si el guardado falla."""
    global _creds
    previous = dict(_load())
    _creds = {"phone": phone, "password": password, "jwt": token,
              "jwt_exp": _jwt_exp(token)}
    try:
        _save()
    except Exception:
        _creds = previous
        raise


def clear_credentials() -> None:
    """Cierra la sesión guardada (las env TODUS_PHONE/PASSWORD siguen valiendo)."""
    global _creds
    _creds = {"phone": TODUS_PHONE or "", "password": TODUS_PASSWORD or "",
              "jwt": "", "jwt_exp": 0}
    try:
        os.unlink(_CREDS_FILE)
    except OSError:
        pass


def has_account() -> bool:
    creds = _load()
    return bool(creds.get("phone") and creds.get("password"))


def official_enabled() -> bool:
    """¿Procede intentar la vía oficial en esta subida?"""
    return TODUS_UPLOAD_MODE != "anonymous" and has_account()


def status() -> dict:
    creds = _load()
    return {
        "phone": creds.get("phone") or "",
        "has_password": bool(creds.get("password")),
        "jwt_exp": creds.get("jwt_exp") or 0,
        "has_jwt": bool(creds.get("jwt")),
        "mode": TODUS_UPLOAD_MODE,
        "official": official_enabled(),
    }


def _jwt_exp(token: str) -> float:
    try:
        from todus import jwt_decode_payload

        return float(jwt_decode_payload(token).get("exp") or 0)
    except Exception:
        return 0


# --------------------------------------------------------------------------
# Wrappers síncronos del SDK (se ejecutan con asyncio.to_thread)
# --------------------------------------------------------------------------


def _client(phone: str, password: str = ""):
    try:
        from todus import ToDusClient2
    except ImportError as err:  # pragma: no cover - depende del entorno
        raise NotAvailable("todus-sdk no está instalado: ./.venv/bin/python -m pip install -r requirements.txt") from err
    return ToDusClient2(phone_number=phone, password=password, verify_ssl=TODUS_VERIFY_SSL)


def _login_sync(phone: str, password: str) -> tuple[str, str]:
    client = _client(phone, password)
    client.login()
    if not client.token:
        raise RuntimeError("login sin token")
    return client.phone_number, client.token


def _request_code_sync(phone: str) -> str:
    client = _client(phone)
    client.request_code()
    return client.phone_number


def _validate_code_sync(phone: str, code: str) -> tuple[str, str]:
    client = _client(phone)
    client.validate_code(code)
    if not client.password:
        raise RuntimeError("el servidor no devolvió contraseña")
    return client.phone_number, client.password


def _reserve_sync(phone: str, token: str, size: int, ftype: int, filename: str,
                  persistent: bool) -> tuple[str, str]:
    """Reserva ``todus:purl`` -> (put_url, get_url)."""
    from todus import stanza, util
    from todus.errors import TokenExpiredError as SdkExpired

    client = _client(phone)
    sid = util.generate_token(5)
    sanitized = util.sanitize_filename(filename, int(ftype))
    deadline = time.monotonic() + 60
    try:
        with client._xmpp_session(token) as sock:  # noqa: SLF001 - internals a propósito
            sock.sendall(
                stanza.upload_query(
                    sid, size, int(ftype), persistent=persistent, file_name=sanitized
                ).encode()
            )
            while True:
                response = client._recv_all(sock)  # noqa: SLF001
                if response is None:
                    raise RuntimeError("el servidor cerró la conexión durante la reserva")
                if response == "":
                    if time.monotonic() > deadline:
                        raise RuntimeError("timeout esperando la reserva (60 s)")
                    continue
                if "i='" + sid + "-3'" in response and "put='" in response:
                    put = re.search(r"put=['\"]([^'\"]+)['\"]", response)
                    get = re.search(r"get=['\"]([^'\"]+)['\"]", response)
                    if put and get:
                        return (
                            put.group(1).replace("amp;", ""),
                            get.group(1).replace("amp;", ""),
                        )
                    raise RuntimeError("respuesta de reserva sin URLs")
                if "<not-authorized/>" in response:
                    raise TokenExpired("token rechazado en la reserva")
    except SdkExpired as err:
        raise TokenExpired(str(err)) from err


async def ensure_token(force: bool = False) -> str | None:
    """JWT válido de la cuenta configurada (None si no hay cuenta)."""
    creds = _load()
    if not creds.get("phone") or not creds.get("password"):
        return None

    def _usable(data: dict) -> str:
        jwt = data.get("jwt") or ""
        if not jwt or force:
            return ""
        exp = data.get("jwt_exp") or _jwt_exp(jwt)
        return jwt if (not exp or exp - time.time() > 300) else ""

    jwt = _usable(creds)
    if jwt:
        return jwt
    async with _lock:
        creds = _load()
        jwt = _usable(creds)
        if jwt:
            return jwt
        phone, jwt = await asyncio.to_thread(_login_sync, creds["phone"], creds["password"])
        creds["phone"] = phone or creds["phone"]
        creds["jwt"] = jwt
        creds["jwt_exp"] = _jwt_exp(jwt)
        _save()
        log.info("ToDus: login OK (JWT renovado)")
        return jwt


# FileType del protocolo toDus: 0=FILE 1=VOICE 2=AUDIO 3=VIDEO 4=PICTURE
_TYPE_BY_EXT = {
    ".opus": 1,
    ".mp3": 2, ".m4a": 2, ".aac": 2, ".flac": 2, ".wav": 2, ".ogg": 2,
    ".mp4": 3, ".mkv": 3, ".mov": 3, ".webm": 3, ".avi": 3, ".m4v": 3,
    ".jpg": 4, ".jpeg": 4, ".png": 4, ".gif": 4, ".webp": 4, ".bmp": 4,
}


def _file_type(filename: str) -> int:
    return _TYPE_BY_EXT.get(os.path.splitext(filename or "")[1].lower(), 0)


async def request_code(phone: str) -> str:
    """Pide un SMS sin modificar ni borrar la sesión existente."""
    return await asyncio.to_thread(_request_code_sync, phone)


async def validate_code(phone: str, code: str) -> str:
    """Valida SMS, inicia sesión y solo entonces guarda la cuenta, como el original."""
    normalized, password = await asyncio.to_thread(_validate_code_sync, phone, code)
    normalized, token = await asyncio.to_thread(_login_sync, normalized, password)
    _commit_credentials(normalized, password, token)
    return normalized


async def login_with_password(phone: str, password: str) -> str:
    """Comprueba la contraseña con toDus antes de persistir la nueva sesión."""
    normalized, token = await asyncio.to_thread(_login_sync, phone, password)
    _commit_credentials(normalized, password, token)
    return normalized


async def _reserve(phone: str, token: str, size: int, ftype: int,
                   filename: str) -> tuple[str, str, str]:
    persistents = [True, False] if TODUS_PERSISTENT else [False]
    last_err: Exception | None = None
    for persistent in persistents:
        for _try in range(2):
            try:
                put_url, get_url = await asyncio.to_thread(
                    _reserve_sync, phone, token, size, ftype, filename, persistent
                )
                log.info("ToDus: reserva OK (persistent=%s)", persistent)
                return put_url, get_url, token
            except TokenExpired:
                log.warning("ToDus: token caducado en la reserva; re-login")
                new_token = await ensure_token(force=True)
                if not new_token:
                    raise RuntimeError("sin sesión de toDus (re-login falló)")
                token = new_token
            except Exception as err:  # noqa: BLE001 - se prueba el siguiente modo
                last_err = err
                log.warning("ToDus: reserva (persistent=%s) falló: %s", persistent, err)
                break
    raise RuntimeError(f"reserva de toDus falló: {last_err}")


async def _put_presigned(path: str, url: str, size: int, progress_cb=None,
                         content_disp: str | None = None) -> None:
    headers = {"Content-Type": "application/octet-stream", "Content-Length": str(size)}
    if content_disp:
        headers["Content-Disposition"] = content_disp
    timeout = aiohttp.ClientTimeout(total=None, connect=30, sock_connect=30, sock_read=600)
    fh = None
    try:
        fh = open(path, "rb")
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.put(url, data=fh, headers=headers) as resp:
                if resp.status in (200, 201, 204):
                    body = await resp.text()
                    if "<Error>" in body:
                        raise RuntimeError(f"el PUT oficial devolvió un error: {body[:200]}")
                    return
                detail = (await resp.text())[:200].strip()
                if resp.status >= 500:
                    raise RuntimeError(f"PUT oficial HTTP {resp.status}: {detail}")
                raise _Rejected(f"PUT oficial rechazado (HTTP {resp.status}): {detail}")
    finally:
        if fh is not None:
            fh.close()


class _Rejected(RuntimeError):
    """El servidor rechazó el PUT (4xx): casi siempre por una cabecera de más."""


async def _verify_url(url: str, size: int) -> tuple[str, str]:
    """Verifica la URL de descarga oficial con GET Range bytes=0-0."""
    headers = {
        "User-Agent": S3_USER_AGENT,
        "Range": "bytes=0-0",
        "Cache-Control": "no-cache, no-store",
    }
    timeout = aiohttp.ClientTimeout(total=30, connect=10, sock_read=20)
    last = "sin respuesta"
    saw_404 = False
    try:
        async with aiohttp.ClientSession(timeout=timeout) as session:
            for attempt in range(3):
                try:
                    async with session.get(url, headers=headers, allow_redirects=True) as resp:
                        if resp.status in (200, 206):
                            remote = resp.headers.get("Content-Length")
                            try:
                                remote_i = int(remote) if remote else None
                            except ValueError:
                                remote_i = None
                            if remote_i and size and remote_i != size and resp.status == 200:
                                return "dead", (
                                    f"tamaño remoto {format_size(remote_i)} != "
                                    f"esperado {format_size(size)}"
                                )
                            return "ok", f"HTTP {resp.status}"
                        if resp.status in (401, 403):
                            return "dead", f"HTTP {resp.status} (sin lectura pública)"
                        if resp.status in (404, 410):
                            saw_404 = True
                            last = f"HTTP {resp.status}"
                        else:
                            return "unverifiable", f"HTTP {resp.status}"
                except (aiohttp.ClientError, asyncio.TimeoutError) as err:
                    last = f"error de red: {err}"
                if attempt < 2:
                    await asyncio.sleep(1.5)
    except Exception as err:  # pragma: no cover
        return "unverifiable", str(err)[:120]
    return ("dead", last) if saw_404 else ("unverifiable", last)


async def upload_official(path: str, filename: str, size: int, progress_cb=None) -> str:
    """Sube por el flujo oficial y devuelve la URL de descarga.

    Lanza excepción ante cualquier fallo: quien llama cae a la vía anónima.
    """
    token = await ensure_token()
    if not token:
        raise RuntimeError("cuenta de toDus no configurada (/toduslogin o TODUS_PHONE)")
    phone = _load().get("phone") or ""
    ftype = 0 if TODUS_UPLOAD_AS_FILE else _file_type(filename)
    put_url, get_url, token = await _reserve(phone, token, size, ftype, filename)
    log.info("ToDus: tipo=%s put=%s get=%s", ftype, put_url[:90], get_url[:90])

    disp = content_disposition(filename)
    use_disp = True
    last_err: Exception | None = None
    async with asyncio.timeout(S3_UPLOAD_TIMEOUT):
        for attempt in range(1, S3_UPLOAD_RETRIES + 1):
            try:
                await _put_presigned(path, put_url, size, progress_cb,
                                     content_disp=disp if use_disp else None)
                last_err = None
                break
            except _Rejected as err:
                last_err = err
                if use_disp:
                    use_disp = False
                    log.warning("ToDus: sin Content-Disposition (%s)", err)
                    continue
                raise
            except Exception as err:  # noqa: BLE001 - reintento o re-reserva
                last_err = err
                log.warning("ToDus: PUT intento %d falló: %s", attempt, err)
                if attempt % 2 == 0:
                    put_url, get_url, token = await _reserve(
                        phone, token, size, ftype, filename
                    )
                if attempt < S3_UPLOAD_RETRIES:
                    await asyncio.sleep(min(2 ** attempt, 16))
    if last_err is not None:
        raise RuntimeError(f"PUT oficial falló: {last_err}")

    state, detail = await _verify_url(get_url, size)
    if state == "dead":
        raise RuntimeError(f"la URL oficial no quedó accesible ({detail})")
    log.info("ToDus oficial verificado (%s): %s", detail, get_url)
    return get_url


def make_uploader():
    """Devuelve la función de subida oficial, o None si no aplica."""
    if not official_enabled():
        return None
    return upload_official
