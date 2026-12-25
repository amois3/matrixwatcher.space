"""The log writer survives restarts, broken lines and full disks."""

import json
import time

from src.storage import daylog
from src.storage.jsonl_storage import JSONLStorage


def test_files_are_named_by_utc_day_and_a_broken_tail_is_closed(tmp_path, monkeypatch):
    now = time.time()
    # A zone in which the local calendar day differs from the UTC day right now.
    monkeypatch.setenv("TZ", "Etc/GMT-14" if time.gmtime(now).tm_hour >= 11 else "Etc/GMT+12")
    time.tzset()
    try:
        path = tmp_path / "crypto" / f"{daylog.utc_day(now)}.jsonl"
        assert time.strftime("%Y-%m-%d", time.localtime(now)) != path.stem
        path.parent.mkdir()
        path.write_text('{"timestamp": 1, "cut')
        JSONLStorage(tmp_path).write("crypto", {"timestamp": now, "source": "crypto", "value": 5})
        lines = path.read_text().splitlines()
    finally:
        monkeypatch.delenv("TZ")
        time.tzset()
    assert len(lines) == 2
    assert json.loads(lines[1])["value"] == 5
