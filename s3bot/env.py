"""Carga segura de la configuración .env situada junto a bot.py.

No ejecuta comandos ni expande variables de shell. El entorno existente tiene
prioridad. El formato admite KEY=valor, comillas, comentarios y `export`.
"""
from __future__ import annotations

import os
import re
import shlex
import sys
from pathlib import Path

BOT_DIR = Path(__file__).resolve().parent.parent
_KEY = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def parse_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for number, raw in enumerate(path.read_text(encoding="utf-8-sig").splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].lstrip()
        key, sep, value = line.partition("=")
        key = key.strip()
        if not sep or not _KEY.fullmatch(key):
            raise ValueError(f"{path.name}:{number}: asignación no válida")
        value = value.strip()
        if value.startswith(("'", '"')):
            try:
                words = shlex.split(value, comments=True, posix=True)
            except ValueError as exc:
                raise ValueError(f"{path.name}:{number}: comillas no válidas") from exc
            if len(words) != 1:
                raise ValueError(f"{path.name}:{number}: valor entre comillas no válido")
            value = words[0]
        else:
            value = re.split(r"\s+#", value, maxsplit=1)[0].rstrip()
        values[key] = value
    return values


def load_env(path: Path | None = None) -> bool:
    path = path or BOT_DIR / ".env"
    if not path.is_file():
        return False
    for key, value in parse_env(path).items():
        os.environ.setdefault(key, value)
    return True


def main() -> None:
    try:
        path = BOT_DIR / ".env"
        if path.is_file():
            # La salida se evalúa en start.sh; shlex.quote impide inyección.
            for key, value in parse_env(path).items():
                if key not in os.environ:
                    print(f"export {key}={shlex.quote(value)}")
    except (OSError, ValueError) as exc:
        print(f"Error al leer .env: {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
