"""Descarga de URLs con protección SSRF, reanudación y descarga en paralelo.

Diferencias con el bot de Telegram: aquí no se reenvía nada a Telegram, así que
no hace falta el "solape" descarga→subida; el archivo se descarga entero y
después se sube. Se mantienen las piezas que sí importaban: comprobación SSRF
(también en cada redirección), reintentos con reanudación por Range, rechazo de
respuestas 200 a peticiones Range y descarga por partes para archivos grandes.
"""

from __future__ import annotations

import asyncio
import ipaddress
import os
import socket
from dataclasses import dataclass
from urllib.parse import urlparse

import aiohttp

from .config import (
    DL_CONNECT_TIMEOUT,
    DL_SOCK_READ_TIMEOUT,
    DL_TOTAL_TIMEOUT,
    LOG_LEVEL,
    PARALLEL_URL_DOWNLOAD,
    PARALLEL_URL_MIN_SIZE,
    PARALLEL_URL_PARTS,
    SSRF_BLOCK_PRIVATE,
    URL_DOWNLOAD_RETRIES,
    log,
)
from .util import (
    check_disk_space,
    check_max_size,
    ext_from_content_type,
    format_size,
    get_filename_from_url,
    sanitize_filename,
)

BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": (
        "text/html,application/xhtml+xml,application/xml;q=0.9,"
        "image/avif,image/webp,*/*;q=0.8"
    ),
    "Accept-Language": "es-ES,es;q=0.9,en;q=0.8",
    # Ojo: nada de 'br' (aiohttp no lo descomprime sin el paquete brotli y el
    # archivo se guardaría comprimido).
    "Accept-Encoding": "gzip, deflate",
}

MAX_REDIRECTS = 5


class UnsafeURL(RuntimeError):
    """La URL apunta a una IP privada/loopback o no es http(s)."""


class DownloadError(RuntimeError):
    """Fallo definitivo de descarga."""


class _Retry(RuntimeError):
    """Fallo transitorio: merece otro intento."""


class _Restart(RuntimeError):
    """Los bytes ya bajados no sirven para reanudar: empezar de cero."""


@dataclass
class Downloaded:
    path: str
    filename: str
    size: int
    content_type: str | None = None


# --------------------------------------------------------------------------
# SSRF
# --------------------------------------------------------------------------

_NET_TIMEOUT = aiohttp.ClientTimeout(
    total=None, connect=DL_CONNECT_TIMEOUT, sock_connect=DL_CONNECT_TIMEOUT,
    sock_read=DL_SOCK_READ_TIMEOUT,
)


def _check_ip(addr: str) -> None:
    ip = ipaddress.ip_address(addr.split("%")[0])
    if not SSRF_BLOCK_PRIVATE:
        return
    if (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_unspecified
        or (ip.version == 6 and ip.ipv4_mapped is not None
            and _is_blocked_v4(ip.ipv4_mapped))
    ):
        raise UnsafeURL(f"la URL resuelve a una IP no permitida ({addr})")


def _is_blocked_v4(ip: ipaddress.IPv4Address) -> bool:
    return (
        ip.is_private or ip.is_loopback or ip.is_link_local
        or ip.is_multicast or ip.is_reserved or ip.is_unspecified
    )


async def assert_safe_url(url: str) -> None:
    """Valida esquema y resuelve el host para bloquear destinos internos."""
    try:
        parsed = urlparse(url)
    except ValueError as err:
        raise UnsafeURL(f"URL inválida: {err}") from err
    from .util import is_youtube_url
    if is_youtube_url(url):
        raise UnsafeURL("Esta versión no descarga enlaces de YouTube")
    if parsed.scheme not in ("http", "https"):
        raise UnsafeURL("solo se admiten enlaces http o https")
    host = (parsed.hostname or "").strip()
    if not host:
        raise UnsafeURL("la URL no tiene host")
    if not SSRF_BLOCK_PRIVATE:
        return
    if host.lower() in ("localhost", "localhost.localdomain", "ip6-localhost"):
        raise UnsafeURL("no se permiten destinos locales")

    def _resolve() -> list[str]:
        infos = socket.getaddrinfo(host, parsed.port or 0, proto=socket.IPPROTO_TCP)
        return sorted({info[4][0] for info in infos})

    try:
        addrs = await asyncio.to_thread(_resolve)
    except socket.gaierror as err:
        raise UnsafeURL(f"no se pudo resolver el host {host!r}: {err}") from err
    if not addrs:
        raise UnsafeURL(f"el host {host!r} no resolvió a ninguna IP")
    for addr in addrs:
        _check_ip(addr)


# --------------------------------------------------------------------------
# Descarga
# --------------------------------------------------------------------------


@dataclass
class _RemoteInfo:
    size: int | None
    content_type: str | None
    filename: str | None
    supports_ranges: bool
    final_url: str


def _filename_from_disposition(value: str | None) -> str:
    if not value:
        return ""
    parts = [p.strip() for p in value.split(";")]
    star = next((p for p in parts if p.lower().startswith("filename*=")), "")
    if star:
        from urllib.parse import unquote

        raw = star.split("=", 1)[1].strip().strip('"')
        if "''" in raw:
            raw = raw.split("''", 1)[1]
        return sanitize_filename(unquote(raw), default="")
    plain = next((p for p in parts if p.lower().startswith("filename=")), "")
    if plain:
        return sanitize_filename(plain.split("=", 1)[1].strip().strip('"'), default="")
    return ""


def _total_from_headers(headers: aiohttp.typedefs.LooseHeaders) -> int | None:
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


async def _open(session: aiohttp.ClientSession, url: str, headers: dict | None = None):
    """GET siguiendo redirecciones a mano (validando cada salto contra SSRF)."""
    current = url
    for _hop in range(MAX_REDIRECTS + 1):
        await assert_safe_url(current)
        resp = await session.get(
            current, headers={**BROWSER_HEADERS, **(headers or {})}, allow_redirects=False
        )
        if resp.status in (301, 302, 303, 307, 308):
            location = resp.headers.get("Location", "")
            resp.close()
            if not location:
                raise DownloadError("redirección sin destino")
            current = aiohttp.client.URL(current).join(aiohttp.client.URL(location)).human_repr()
            continue
        return resp
    raise DownloadError("demasiadas redirecciones")


async def _probe(session: aiohttp.ClientSession, url: str) -> _RemoteInfo:
    """HEAD (o GET Range 0-0) para conocer tamaño, tipo y soporte de rangos."""
    size: int | None = None
    ctype: str | None = None
    fname = ""
    ranges = False
    final_url = url
    try:
        await assert_safe_url(url)
        async with session.head(url, headers=BROWSER_HEADERS, allow_redirects=True) as resp:
            final_url = str(resp.url)
            if resp.status in (200, 206):
                size = _total_from_headers(resp.headers)
                ctype = resp.headers.get("Content-Type")
                fname = _filename_from_disposition(resp.headers.get("Content-Disposition"))
                ranges = resp.headers.get("Accept-Ranges", "").lower() == "bytes"
            elif resp.status == 405:
                ranges = True  # HEAD no soportado: lo tratamos con GET
    except (aiohttp.ClientError, asyncio.TimeoutError, UnsafeURL) as err:
        log.debug("probe HEAD falló (%s): %s", url, err)
        if isinstance(err, UnsafeURL):
            raise
    return _RemoteInfo(size, ctype, fname or None, ranges, final_url)


def _pick_filename(remote: _RemoteInfo, url: str, hinted: str | None) -> str:
    if hinted:
        return sanitize_filename(hinted)
    if remote.filename:
        return remote.filename
    from_url = get_filename_from_url(remote.final_url or url)
    if from_url:
        ext = os.path.splitext(from_url)[1].lower()
        if ext:
            return from_url
        # URL sin extensión útil: se le añade la del Content-Type
        return from_url + (ext_from_content_type(remote.content_type) or ".bin")
    return f"archivo_{int(asyncio.get_event_loop().time())}" + (
        ext_from_content_type(remote.content_type) or ".bin"
    )


async def _download_sequential(
    session: aiohttp.ClientSession,
    url: str,
    temp_path: str,
    total: int | None,
    progress_cb,
    cancel_event: asyncio.Event | None,
) -> int:
    """Descarga (o reanuda) en un solo flujo. Devuelve los bytes escritos."""
    done = os.path.getsize(temp_path) if os.path.exists(temp_path) else 0
    headers = {"Range": f"bytes={done}-"} if done else {}
    if done and total and done >= total:
        return done
    resp = await _open(session, url, headers)
    try:
        if done and resp.status == 200:
            # El servidor ignoró el Range: hay que empezar de cero.
            resp.close()
            raise _Restart("el servidor no soporta reanudación")
        if resp.status not in (200, 206):
            detail = (await resp.text())[:160].strip()
            resp.close()
            if resp.status in (429, 500, 502, 503, 504, 408):
                raise _Retry(f"HTTP {resp.status} al descargar: {detail}")
            raise DownloadError(f"el origen respondió HTTP {resp.status}: {detail}")
        if total is None:
            total = _total_from_headers(resp.headers)
            if total and done and resp.status == 206:
                total = None  # en 206 Content-Length es del tramo, no del total
            check_max_size(total)
        mode = "ab" if (done and resp.status == 206) else "wb"
        if mode == "wb":
            done = 0
        last_report = 0.0
        loop = asyncio.get_event_loop()
        with open(temp_path, mode) as fh:
            async for chunk in resp.content.iter_any():
                if cancel_event is not None and cancel_event.is_set():
                    raise asyncio.CancelledError
                fh.write(chunk)
                done += len(chunk)
                check_max_size(done)
                if progress_cb is not None:
                    now = loop.time()
                    if now - last_report >= 1.0:
                        last_report = now
                        await progress_cb(done, total)
        resp.close()
        if total and done < total:
            raise _Retry(f"descarga incompleta ({format_size(done)}/{format_size(total)})")
        return done
    finally:
        resp.release()


async def _download_parallel(
    session: aiohttp.ClientSession,
    url: str,
    temp_path: str,
    total: int,
    progress_cb,
    cancel_event: asyncio.Event | None,
) -> int:
    """Baja el archivo en N tramos simultáneos y los une."""
    parts = max(1, PARALLEL_URL_PARTS)
    chunk = total // parts
    ranges: list[tuple[int, int]] = []
    for i in range(parts):
        start = i * chunk
        end = total - 1 if i == parts - 1 else (start + chunk - 1)
        if start <= end:
            ranges.append((start, end))

    written = [0] * len(ranges)
    part_paths = [f"{temp_path}.part{i}" for i in range(len(ranges))]
    loop = asyncio.get_event_loop()
    last_report = [0.0]

    async def _fetch(idx: int, start: int, end: int) -> None:
        part_path = part_paths[idx]
        have = os.path.getsize(part_path) if os.path.exists(part_path) else 0
        want = end - start + 1
        if have >= want:  # tramo ya completo de un intento anterior
            written[idx] = want
            return
        from_byte = start + have
        resp = await _open(session, url, {"Range": f"bytes={from_byte}-{end}"})
        try:
            if resp.status != 206:
                resp.close()
                if resp.status in (416,):
                    raise _Restart("el origen rechazó el rango pedido")
                if resp.status in (429, 500, 502, 503, 504, 408):
                    raise _Retry(f"HTTP {resp.status} al descargar un tramo")
                raise _Restart(f"HTTP {resp.status} en petición Range")
            with open(part_path, "ab") as fh:
                async for data in resp.content.iter_any():
                    if cancel_event is not None and cancel_event.is_set():
                        raise asyncio.CancelledError
                    fh.write(data)
                    written[idx] += len(data)
                    if progress_cb is not None:
                        now = loop.time()
                        if now - last_report[0] >= 1.0:
                            last_report[0] = now
                            await progress_cb(sum(written), total)
        finally:
            resp.release()
        if written[idx] < want:
            raise _Retry("un tramo quedó incompleto")

    try:
        await asyncio.gather(*[_fetch(i, s, e) for i, (s, e) in enumerate(ranges)])
        with open(temp_path, "wb") as out:
            for part in part_paths:
                with open(part, "rb") as fh:
                    while True:
                        block = fh.read(1024 * 1024)
                        if not block:
                            break
                        out.write(block)
        return os.path.getsize(temp_path)
    finally:
        for part in part_paths:
            try:
                if os.path.exists(part):
                    os.unlink(part)
            except OSError:
                pass


async def download_url(
    url: str,
    dest_dir: str,
    filename_hint: str | None = None,
    progress_cb=None,
    cancel_event: asyncio.Event | None = None,
) -> Downloaded:
    """Descarga ``url`` a ``dest_dir`` y devuelve datos del archivo.

    ``progress_cb(done, total)`` es opcional y puede ser async.
    Lanza UnsafeURL, DownloadError o RuntimeError (espacio, tamaño, cancelación).
    """
    check_disk_space()
    timeout = aiohttp.ClientTimeout(
        total=DL_TOTAL_TIMEOUT,
        connect=DL_CONNECT_TIMEOUT,
        sock_connect=DL_CONNECT_TIMEOUT,
        sock_read=DL_SOCK_READ_TIMEOUT,
    )
    async with aiohttp.ClientSession(timeout=timeout) as session:
        remote = await _probe(session, url)
        check_max_size(remote.size)
        filename = _pick_filename(remote, url, filename_hint)
        temp_path = os.path.join(dest_dir, f"download_{os.getpid()}.bin")
        if os.path.exists(temp_path):
            os.unlink(temp_path)

        attempts = URL_DOWNLOAD_RETRIES
        last_err: Exception | None = None
        for attempt in range(1, attempts + 1):
            try:
                use_parallel = (
                    PARALLEL_URL_DOWNLOAD
                    and bool(remote.size)
                    and remote.size >= PARALLEL_URL_MIN_SIZE
                    and remote.supports_ranges
                )
                if use_parallel:
                    log.info("descarga paralela (%d tramos): %s", PARALLEL_URL_PARTS, url)
                    size = await _download_parallel(
                        session, url, temp_path, int(remote.size or 0), progress_cb,
                        cancel_event,
                    )
                else:
                    size = await _download_sequential(
                        session, url, temp_path, remote.size, progress_cb, cancel_event
                    )
                if not size:
                    raise DownloadError("el origen devolvió un archivo vacío")
                return Downloaded(temp_path, filename, size, remote.content_type)
            except (_Retry, aiohttp.ClientError, asyncio.TimeoutError) as err:
                last_err = err
                log.warning(
                    "descarga intento %d/%d falló (%s): %s", attempt, attempts, url, err
                )
                if isinstance(err, aiohttp.ClientError) or isinstance(err, asyncio.TimeoutError):
                    # aiohttp/timeout: los bytes ya bajados sirven para reanudar
                    pass
                if attempt < attempts:
                    await asyncio.sleep(min(2 ** attempt, 15))
                    continue
                break
            except _Restart as err:
                last_err = err
                log.warning("descarga reiniciada (%s): %s", url, err)
                try:
                    if os.path.exists(temp_path):
                        os.unlink(temp_path)
                except OSError:
                    pass
                if attempt < attempts:
                    await asyncio.sleep(1)
                    continue
                break
        raise DownloadError(f"no se pudo descargar el enlace: {last_err}")
