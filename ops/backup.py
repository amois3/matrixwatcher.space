#!/usr/bin/env python3
"""Back up Matrix Watcher data.

``<backup>/logs/<stream>/<day>.jsonl.gz``  every daily log, copied when it changed
``<backup>/state/<day>.tar.gz``            settings, models, reports and the push
                                           database, one archive a day, 30 kept

A copy on the same disk protects from mistakes, not from a dead disk. Set
``MATRIX_WATCHER_BACKUP_REMOTE`` to an rclone target (for example
``mycloud:matrix-watcher``) to send the backup elsewhere as well. The state
archive holds config.json and the push keys, so use an encrypted rclone remote.

With ``MATRIX_WATCHER_COMPRESS_AFTER_DAYS`` set (14 or more), logs older than
that are replaced by their .gz copies in place. All readers understand both.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import os
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
import time
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.storage import daylog  # noqa: E402

KEEP_ARCHIVES = 30
MIN_COMPRESS_DAYS = 14
# Files in logs/ that are not worth keeping.
SKIPPED_ENDINGS = (".log", "-wal", "-shm", ".tmp", ".part")


def _gzip_copy(source: Path, target: Path) -> None:
    """Write ``target`` completely or not at all, and verify it.

    The collector may be appending to ``source``. The copy covers the bytes
    that were there at the start and carries that moment's time stamp, so the
    next run sees that the log has grown.
    """
    target.parent.mkdir(parents=True, exist_ok=True)
    part = target.with_name(target.name + ".part")
    before = source.stat()
    written, checked = hashlib.sha256(), hashlib.sha256()
    try:
        left = before.st_size
        with source.open("rb") as raw, gzip.open(part, "wb", compresslevel=6) as packed:
            while left and (chunk := raw.read(min(left, 1 << 20))):
                packed.write(chunk)
                written.update(chunk)
                left -= len(chunk)
        with gzip.open(part, "rb") as packed:
            while chunk := packed.read(1 << 20):
                checked.update(chunk)
        if left or written.digest() != checked.digest():
            raise OSError(f"The copy of {source} does not match the original")
        os.utime(part, ns=(before.st_atime_ns, before.st_mtime_ns))
        os.replace(part, target)
    finally:
        part.unlink(missing_ok=True)


def copy_logs(logs: Path, backup: Path) -> int:
    """Copy daily files that are new or changed since the last run."""
    copied = 0
    for folder in sorted(path for path in logs.iterdir() if path.is_dir()):
        for source in daylog.all_files(folder):
            packed = source.name.endswith(".gz")
            target = backup / "logs" / folder.name / (source.name if packed else source.name + ".gz")
            if target.exists() and target.stat().st_mtime >= source.stat().st_mtime:
                continue
            if packed:
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source, target)
            else:
                _gzip_copy(source, target)
            copied += 1
    return copied


def save_state(project: Path, backup: Path, now: float) -> Path:
    """Archive the settings and every file in logs/ that is not a daily log."""
    folder = backup / "state"
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / f"{daylog.utc_day(now)}.tar.gz"
    part = target.with_name(target.name + ".part")
    logs = project / "logs"
    with tempfile.TemporaryDirectory() as scratch:
        descriptor = os.open(part, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, "wb") as stream, tarfile.open(fileobj=stream, mode="w:gz") as archive:
            if (project / "config.json").exists():
                archive.add(project / "config.json", "config.json")
            for path in sorted(logs.rglob("*")):
                if not path.is_file() or path.name.endswith(SKIPPED_ENDINGS) or daylog.file_key(path):
                    continue
                member = str(path.relative_to(project))
                if path.suffix in (".db", ".sqlite", ".sqlite3"):
                    copy = Path(scratch) / path.name
                    source, snapshot = sqlite3.connect(path), sqlite3.connect(copy)
                    with snapshot:
                        source.backup(snapshot)
                    source.close()
                    snapshot.close()
                    path = copy
                archive.add(path, member)
    os.replace(part, target)
    for old in sorted(folder.glob("*.tar.gz"))[:-KEEP_ARCHIVES]:
        old.unlink()
    return target


def compress_old_logs(logs: Path, backup: Path, days: int, now: float) -> int:
    """Replace old logs by their verified .gz copies from the backup."""
    if days < MIN_COMPRESS_DAYS:
        raise ValueError(f"Logs newer than {MIN_COMPRESS_DAYS} days must stay uncompressed")
    limit, packed = daylog.utc_day(now) - timedelta(days=days), 0
    for folder in (path for path in logs.iterdir() if path.is_dir()):
        for source in daylog.all_files(folder):
            copy = backup / "logs" / folder.name / (source.name + ".gz")
            if (source.name.endswith(".gz") or daylog.file_key(source)[0] > limit
                    or not copy.exists() or copy.stat().st_mtime < source.stat().st_mtime):
                continue
            target = source.with_name(source.name + ".gz")
            part = target.with_name(target.name + ".part")
            shutil.copy2(copy, part)
            # Readers list the folder once, so the packed name must never
            # exist next to the plain one for longer than this moment.
            source.unlink()
            os.replace(part, target)
            packed += 1
    return packed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--project", type=Path, default=Path("."))
    parser.add_argument("--backup", type=Path, default=Path(
        os.environ.get("MATRIX_WATCHER_BACKUP_DIR", Path.home() / "matrix-watcher-backup")))
    args = parser.parse_args()
    now, logs = time.time(), args.project / "logs"
    args.backup.mkdir(mode=0o700, parents=True, exist_ok=True)
    print(f"Copied {copy_logs(logs, args.backup)} daily log files to {args.backup}")
    print(f"Saved {save_state(args.project, args.backup, now)}")
    days = int(os.environ.get("MATRIX_WATCHER_COMPRESS_AFTER_DAYS") or 0)
    if days:
        print(f"Compressed {compress_old_logs(logs, args.backup, days, now)} old log files")
    remote = os.environ.get("MATRIX_WATCHER_BACKUP_REMOTE")
    if remote:
        subprocess.run(["rclone", "copy", "--exclude", "*.part", str(args.backup), remote], check=True)
        print("Sent the backup to the remote")
    return 0


if __name__ == "__main__":
    sys.exit(main())
