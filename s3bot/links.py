"""Historial de enlaces por usuario y generación del ``enlaces.txt`` de lote."""

from __future__ import annotations

import json
import os
import time
from urllib.parse import quote

from .config import DOWNLOAD_PATH, LINKS_HISTORY_MAX, log

_HISTORY_FILE = os.path.join(DOWNLOAD_PATH, "links_history.json")
_history: dict[str, list[dict]] | None = None


def _load() -> dict[str, list[dict]]:
    global _history
    if _history is not None:
        return _history
    data: dict[str, list[dict]] = {}
    try:
        if os.path.isfile(_HISTORY_FILE):
            with open(_HISTORY_FILE, encoding="utf-8") as fh:
                raw = json.load(fh)
            if isinstance(raw, dict):
                for uid, items in raw.items():
                    if isinstance(items, list):
                        data[str(uid)] = [
                            it for it in items if isinstance(it, dict) and it.get("url")
                        ][-LINKS_HISTORY_MAX:]
    except (OSError, ValueError) as err:
        log.warning("no se pudo leer links_history.json: %s", err)
    _history = data
    return _history


def _save() -> None:
    data = _load()
    try:
        os.makedirs(os.path.dirname(_HISTORY_FILE), exist_ok=True)
        tmp = f"{_HISTORY_FILE}.tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False)
        os.replace(tmp, _HISTORY_FILE)
    except OSError as err:
        log.warning("no se pudo guardar links_history.json: %s", err)


def record(user_id: str | int | None, job_id: str | None, name: str, url: str) -> None:
    """Añade (o actualiza) un enlace en el historial del usuario."""
    if user_id is None or not url:
        return
    data = _load()
    entries = data.setdefault(str(user_id), [])
    for item in entries:
        if job_id and item.get("job_id") == job_id:
            item["name"] = name or item.get("name") or "archivo"
            item["url"] = url
            _save()
            return
    entries.append({"job_id": job_id, "name": name or "archivo", "url": url,
                    "ts": time.time()})
    if len(entries) > LINKS_HISTORY_MAX:
        del entries[:-LINKS_HISTORY_MAX]
    _save()


def update_url(user_id: str | int | None, job_id: str | None, new_url: str | None) -> None:
    """Cambia (o elimina, con ``new_url=None``) el enlace de un trabajo."""
    if user_id is None or not job_id:
        return
    data = _load()
    key = str(user_id)
    entries = data.get(key)
    if not entries:
        return
    if new_url is None:
        filtered = [it for it in entries if it.get("job_id") != job_id]
        if len(filtered) != len(entries):
            data[key] = filtered
            _save()
        return
    for item in entries:
        if item.get("job_id") == job_id and item.get("url") != new_url:
            item["url"] = new_url
            _save()
            return


def get(user_id: str | int | None, limit: int | None = None) -> list[tuple[str, str]]:
    """Lista de (nombre, url) del historial, los últimos al final."""
    if user_id is None:
        return []
    entries = _load().get(str(user_id), [])
    if limit is not None and limit > 0:
        entries = entries[-limit:]
    return [(it.get("name") or "archivo", it["url"]) for it in entries if it.get("url")]


def clear(user_id: str | int | None) -> None:
    if user_id is None:
        return
    data = _load()
    if str(user_id) in data:
        data.pop(str(user_id), None)
        _save()


def build_idm_txt(results: list[tuple[str, str]]) -> bytes:
    """Contenido del .txt de lote: una URL por línea y nada más.

    Es el formato que 1DM+/IDM importa con «Importar enlaces desde archivo»:
    cualquier línea extra crea descargas fantasma. Cada línea acaba en
    ``#filename=<nombre>`` (percent-encoded), el truco de 1DM+ para nombrar la
    descarga; el fragmento no viaja al servidor.
    """
    lines = []
    for name, url in results:
        if name and "#" not in url:
            url = f"{url}#filename={quote(str(name), safe='')}"
        lines.append(url)
    return ("\n".join(lines) + "\n").encode("utf-8")


def write_idm_txt(results: list[tuple[str, str]], directory: str) -> str:
    """Escribe el .txt en disco y devuelve su ruta."""
    path = os.path.join(directory, f"enlaces_{time.strftime('%Y%m%d_%H%M')}.txt")
    with open(path, "wb") as fh:
        fh.write(build_idm_txt(results))
    return path
