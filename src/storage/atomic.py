"""Crash-safe small-file writes shared by the collector and the reports."""

from __future__ import annotations

import json
import logging
import os
import tempfile
import time
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


def write_text(path: str | Path, text: str, mode: int = 0o644) -> None:
    """Replace ``path`` in one step: readers see the old or the new file only."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(name, mode)
        os.replace(name, path)
    except BaseException:
        try:
            os.unlink(name)
        except OSError:
            pass
        raise


def write_json(path: str | Path, value: Any, *, backup: bool = False, **options: Any) -> None:
    """Serialise first, then replace. ``backup`` keeps the previous good copy."""
    path = Path(path)
    text = json.dumps(value, **options)
    if backup and path.exists():
        try:
            previous = path.read_text(encoding="utf-8")
            json.loads(previous)
            write_text(path.with_name(path.name + ".bak"), previous)
        except (OSError, ValueError) as error:
            logger.warning("Previous %s was not kept as a backup: %s", path, error)
    write_text(path, text)


def read_json(path: str | Path, default: Any = None) -> Any:
    """Read a file written with ``backup=True``.

    A damaged file is set aside, never overwritten, and the last good copy is
    used instead.
    """
    path = Path(path)
    for candidate in (path, path.with_name(path.name + ".bak")):
        try:
            return json.loads(candidate.read_text(encoding="utf-8"))
        except FileNotFoundError:
            continue
        except (OSError, ValueError) as error:
            logger.error("Could not read %s: %s", candidate, error)
            if candidate == path and isinstance(error, ValueError):
                quarantine = path.with_name(f"{path.name}.corrupt-{int(time.time())}")
                try:
                    os.replace(path, quarantine)
                    logger.error("Damaged file kept as %s", quarantine)
                except OSError:
                    pass
    return default
