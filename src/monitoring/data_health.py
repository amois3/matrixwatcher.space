"""Watch the watcher: tell the operator when data stops being trustworthy.

A timer runs this module every ten minutes. It looks at what the visitor sees
(the local site), at every feed, the event pipeline, scheduled reports, disk
space and backups. A problem is reported once it has lasted long enough to
matter, again once a day while it lasts, and once when it is over.

Settings (environment, normally ``~/.config/matrix-watcher.env``):

* ``MATRIX_WATCHER_ALERT_WEBHOOK``: Discord, Slack, Telegram, ntfy or any URL
  that accepts JSON. ``alerting.webhook_url`` in config.json is used otherwise.
* ``MATRIX_WATCHER_HEARTBEAT_URL``: opened after every check. An outside
  service that expects this call notices when the whole server is down.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import shutil
import sys
import time
import urllib.request
from dataclasses import dataclass
from pathlib import Path

from ..storage.atomic import read_json, write_json
from .alerting import Alert, AlertingSystem, AlertPriority, AlertType, platform_of
from .coverage import get_coverage

logger = logging.getLogger(__name__)

MINUTE, HOUR, DAY = 60, 3600, 86400
REMINDER_SECONDS = DAY
STATE_PATH = Path("logs/state/data_health.json")
MIN_FREE_BYTES = 5 * 1024 ** 3
MIN_FREE_SHARE = 0.10
# Report file -> oldest acceptable age. The daily jobs may be a few hours late.
REPORTS = {
    "logs/evidence/current.json": 36 * HOUR,
    "logs/research/quality.json": 36 * HOUR,
    "logs/research/lags.json": 36 * HOUR,
    "logs/research/matrix.json": 36 * HOUR,
    "logs/research/ml_probe.json": 9 * DAY,
    "logs/models/kp_live_forecast.json": HOUR,
}


@dataclass(frozen=True)
class Problem:
    """Something wrong now; it is reported after it lasted ``hold`` seconds."""
    key: str
    text: str
    hold: float
    urgent: bool = False


def feed_problems(coverage: dict) -> list[Problem]:
    problems = []
    for name, feed in coverage.get("sensors", {}).items():
        status = feed.get("status")
        if status in ("stale", "missing"):
            age = feed.get("age_seconds")
            since = f"last reading {age / HOUR:.1f} h ago" if age is not None else "no reading in two days"
            problems.append(Problem(f"feed:{name}", f"{name}: no new data ({since})", 30 * MINUTE))
        elif status == "partial":
            issues = "; ".join(feed.get("issues") or []) or "incomplete readings"
            problems.append(Problem(f"feed:{name}", f"{name}: {issues}", 2 * HOUR))
    pipeline = coverage.get("pipeline") or {}
    if pipeline.get("status") != "ok":
        reason = pipeline.get("last_error") or f"status {pipeline.get('status', 'unknown')}"
        problems.append(Problem("pipeline", f"Event processing is not healthy: {reason}", 10 * MINUTE, True))
    if (coverage.get("collector") or {}).get("status") == "unavailable":
        problems.append(Problem("collector", "The collector does not answer its health check", 10 * MINUTE, True))
    return problems


def _read_object(path: Path) -> dict:
    """Read a file that belongs to another job; it is never moved or repaired here."""
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def report_problems(now: float, root: Path = Path(".")) -> list[Problem]:
    problems = []
    for name, limit in REPORTS.items():
        written = _read_object(root / name).get("generated_at")
        if not isinstance(written, (int, float)):
            problems.append(Problem(f"report:{name}", f"Report {name} is missing or damaged", DAY))
        elif now - written > limit:
            problems.append(Problem(f"report:{name}", f"Report {name} is {(now - written) / HOUR:.0f} h old", 0))
    return problems


def disk_problems(path: Path = Path(".")) -> list[Problem]:
    usage = shutil.disk_usage(path)
    if usage.free < MIN_FREE_BYTES or usage.free / usage.total < MIN_FREE_SHARE:
        return [Problem("disk", f"Only {usage.free / 1024 ** 3:.1f} GB of disk space is left", 0, True)]
    return []


def backup_problems(now: float, directory: Path) -> list[Problem]:
    snapshots = [path.stat().st_mtime for path in directory.glob("state/*.tar.gz")]
    if not snapshots:
        return [Problem("backup", f"There is no backup in {directory}", DAY)]
    age = now - max(snapshots)
    return [Problem("backup", f"The last backup is {age / HOUR:.0f} h old", 0)] if age > 36 * HOUR else []


def _get_json(url: str, timeout: float = 15.0) -> dict | None:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            value = json.load(response)
            return value if isinstance(value, dict) else None
    except (OSError, ValueError):
        return None


def find_problems(now: float) -> list[Problem]:
    port = os.environ.get("MATRIX_WATCHER_WEB_PORT", "5555")
    problems = []
    coverage = _get_json(f"http://127.0.0.1:{port}/api/coverage")
    if coverage is None:
        problems.append(Problem("site", "The website does not answer on this server", 5 * MINUTE, True))
        coverage = get_coverage(now=now)
    problems += feed_problems(coverage) + report_problems(now) + disk_problems()
    return problems + backup_problems(now, backup_directory())


def backup_directory() -> Path:
    return Path(os.environ.get("MATRIX_WATCHER_BACKUP_DIR", Path.home() / "matrix-watcher-backup"))


def review(problems: list[Problem], state: dict, now: float) -> tuple[dict, list[Problem], list[str]]:
    """Compare with the previous run: (new state, problems to report, texts of what is over)."""
    updated, due = {}, []
    for problem in problems:
        known = state.get(problem.key) or {}
        since, reported = known.get("since", now), known.get("reported_at")
        updated[problem.key] = {"since": since, "reported_at": reported, "text": problem.text}
        if now - since >= problem.hold and (reported is None or now - reported >= REMINDER_SECONDS):
            due.append(problem)
    over = [item["text"] for key, item in state.items() if key not in updated and item.get("reported_at")]
    return updated, due, over


def describe(problems: list[Problem]) -> str:
    """One line per problem; when many feeds fail together, one line for all of them."""
    feeds = [item for item in problems if item.key.startswith("feed:")]
    lines = [f"- {item.text}" for item in problems if len(feeds) <= 5 or item not in feeds]
    if len(feeds) > 5:
        names = ", ".join(item.key.removeprefix("feed:") for item in feeds)
        lines.append(f"- {len(feeds)} feeds without healthy data: {names}")
    return "\n".join(lines)


def _webhook() -> str | None:
    configured = _read_object(Path("config.json")).get("alerting") or {}
    return os.environ.get("MATRIX_WATCHER_ALERT_WEBHOOK") or configured.get("webhook_url")


async def _send(title: str, message: str, priority: AlertPriority) -> bool:
    url = _webhook()
    if not url:
        logger.warning("No alert webhook is set; not sent: %s", title)
        return False
    system = AlertingSystem(cooldown_seconds=0)
    system.add_webhook(url, platform_of(url))
    return await system.send_alert(Alert(AlertType.SYSTEM_ERROR, priority, title, message))


async def run_check(now: float | None = None, state_path: Path = STATE_PATH) -> dict:
    now = time.time() if now is None else now
    previous = read_json(state_path, {}).get("problems", {})
    state, due, over = review(await asyncio.to_thread(find_problems, now), previous, now)
    if due:
        priority = AlertPriority.CRITICAL if any(item.urgent for item in due) else AlertPriority.HIGH
        if await _send(f"Matrix Watcher: {len(due)} problem(s)", describe(due), priority):
            for item in due:
                state[item.key]["reported_at"] = now
    if over and not await _send("Matrix Watcher: resolved", "\n".join(f"- {text}" for text in over),
                                AlertPriority.LOW):
        # Keep them so that the good news is sent once the webhook works again.
        state |= {key: item for key, item in previous.items()
                  if key not in state and item.get("reported_at")}
    write_json(state_path, {"checked_at": now, "problems": state})
    heartbeat = os.environ.get("MATRIX_WATCHER_HEARTBEAT_URL")
    if heartbeat:
        try:
            await asyncio.to_thread(lambda: urllib.request.urlopen(heartbeat, timeout=10).close())
        except (OSError, ValueError) as error:
            logger.warning("Heartbeat was not accepted: %s", type(error).__name__)
    return {"problems": [item["text"] for item in state.values()], "reported": len(due), "resolved": over}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--test", action="store_true", help="send a test message and stop")
    parser.add_argument("--unit-failed", metavar="UNIT", help="report a failed systemd unit and stop")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    if args.test:
        return 0 if asyncio.run(_send("Matrix Watcher: test", "Alerts work.", AlertPriority.LOW)) else 1
    if args.unit_failed:
        text = f"{args.unit_failed} failed. Details: journalctl --user -u {args.unit_failed} -n 50"
        if not _webhook():
            logger.warning("No alert webhook is set; %s", text)
            return 0  # the failed job is visible itself, a second failed unit adds nothing
        return 0 if asyncio.run(_send("Matrix Watcher: a job failed", text, AlertPriority.HIGH)) else 1
    print(json.dumps(asyncio.run(run_check()), indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
