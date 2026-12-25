"""Backup, job runner, watchdog and the units that use them."""

import gzip
import importlib.util
import json
import re
import sqlite3
import sys
import tarfile
from pathlib import Path

import pytest

from src.storage import daylog

ROOT = Path(__file__).resolve().parent.parent
NOW = daylog.day_start(daylog.parse_day("2026-12-20")) + 7200


def load(name):
    spec = importlib.util.spec_from_file_location(Path(name).stem, ROOT / name)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def project(tmp_path):
    logs = tmp_path / "project/logs"
    for folder in ("crypto", "push", "state"):
        (logs / folder).mkdir(parents=True)
    for day in ("2026-11-01", "2026-12-20"):
        ts = daylog.day_start(daylog.parse_day(day)) + 60
        (logs / f"crypto/{day}.jsonl").write_text(json.dumps({"timestamp": ts}) + "\n")
    (logs / "state/detector.json").write_text("{}")
    (logs / "main.log").write_text("noise")
    with sqlite3.connect(logs / "push/subscriptions.sqlite3") as database:
        database.execute("create table t (x)")
        database.execute("insert into t values (7)")
    (tmp_path / "project/config.json").write_text("{}")
    return tmp_path / "project"


def test_backup_copies_changed_logs_and_all_state(project, tmp_path):
    backup, target = load("ops/backup.py"), tmp_path / "backup"
    assert backup.copy_logs(project / "logs", target) == 2
    assert backup.copy_logs(project / "logs", target) == 0
    with (project / "logs/crypto/2026-12-20.jsonl").open("a") as log:
        log.write("{}\n")
    assert backup.copy_logs(project / "logs", target) == 1
    with gzip.open(target / "logs/crypto/2026-12-20.jsonl.gz", "rt") as copy:
        assert len(copy.readlines()) == 2

    archive = backup.save_state(project, target, NOW)
    assert archive.stat().st_mode & 0o077 == 0
    with tarfile.open(archive) as stored:
        assert set(stored.getnames()) == {"config.json", "logs/state/detector.json", "logs/push/subscriptions.sqlite3"}
        stored.extractall(tmp_path / "restored", filter="data")
    with sqlite3.connect(tmp_path / "restored/logs/push/subscriptions.sqlite3") as database:
        assert database.execute("select x from t").fetchone() == (7,)


def test_only_old_backed_up_logs_are_compressed(project, tmp_path):
    backup, target, logs = load("ops/backup.py"), tmp_path / "backup", project / "logs"
    before = [record for record in daylog.iter_file(logs / "crypto/2026-11-01.jsonl")]
    assert backup.compress_old_logs(logs, target, 30, NOW) == 0  # no backup yet
    backup.copy_logs(logs, target)
    assert backup.compress_old_logs(logs, target, 30, NOW) == 1
    assert sorted(path.name for path in (logs / "crypto").iterdir()) == ["2026-11-01.jsonl.gz", "2026-12-20.jsonl"]
    assert list(daylog.iter_file(logs / "crypto/2026-11-01.jsonl.gz")) == before
    assert backup.copy_logs(logs, target) == 0
    with pytest.raises(ValueError):
        backup.compress_old_logs(logs, target, 2, NOW)


def test_a_failed_step_does_not_stop_the_next_one(tmp_path):
    runner, mark = load("ops/run_steps.py"), tmp_path / "mark"
    assert runner.main(["-c", "raise SystemExit(3)", "--", "-c", f"open({str(mark)!r}, 'w')"]) == 1
    assert mark.exists()
    assert runner.main(["-c", "pass"]) == 0


def test_watchdog_restarts_a_dead_and_a_silent_server(monkeypatch):
    module = load("pwa_watchdog.py")
    healthy = [True]
    watchdog = module.Watchdog([sys.executable, "-c", "import time; time.sleep(60)"], check=lambda: healthy[0])
    watchdog.restart_delay = 0
    monkeypatch.setattr(module, "START_GRACE", 0)
    watchdog.start()
    try:
        first = watchdog.child
        watchdog.step()
        assert watchdog.child is first
        first.kill()
        first.wait()
        watchdog.step()
        second = watchdog.child
        assert second is not first and second.poll() is None
        healthy[0] = False
        for _ in range(module.FAILURES_BEFORE_RESTART):
            assert watchdog.child is second
            watchdog.step()
        assert watchdog.child is not second and second.poll() is not None
    finally:
        watchdog.stop()


def test_units_call_code_that_exists():
    units = ROOT / "ops/systemd"
    for service in units.glob("*.service"):
        text = service.read_text().replace("\\\n", " ")
        assert "/home/" not in text
        for module in re.findall(r"-m (src[\w.]+)", text):
            assert (ROOT / (module.replace(".", "/") + ".py")).exists(), module
        for script in re.findall(r"((?:ops/)?\w+\.py)\b", text):
            assert (ROOT / script).exists(), script
    for timer in units.glob("*.timer"):
        assert timer.with_suffix(".service").exists()
