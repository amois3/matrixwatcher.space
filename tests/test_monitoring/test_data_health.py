"""Alerts: once when it matters, once a day while it lasts, once when it is over."""

import asyncio
import json

import pytest

from src.monitoring import data_health
from src.monitoring.alerting import Alert, AlertingSystem, AlertPriority, AlertType, platform_of
from src.monitoring.data_health import Problem, feed_problems, review

HOUR = 3600


def test_partial_feed_and_dead_pipeline_are_problems():
    problems = feed_problems({
        "sensors": {"blockchain": {"status": "partial", "issues": ["ethereum.source_block_time"]},
                    "news": {"status": "ok"}, "crypto": {"status": "stale", "age_seconds": 7200},
                    "network": {"status": "disabled"}},
        "pipeline": {"status": "degraded", "last_error": "boom"},
    })
    assert [item.key for item in problems] == ["feed:blockchain", "feed:crypto", "pipeline"]
    assert "ethereum" in problems[0].text and "2.0 h" in problems[1].text


def test_a_problem_waits_is_repeated_daily_and_is_closed():
    problem = Problem("feed:x", "x is down", 2 * HOUR)
    state, due, _ = review([problem], {}, 0)
    assert not due
    state, due, _ = review([problem], state, 2 * HOUR)
    assert due == [problem]
    state["feed:x"]["reported_at"] = 2 * HOUR
    state, due, _ = review([problem], state, 3 * HOUR)
    assert not due
    _, due, _ = review([problem], state, 26 * HOUR)
    assert due == [problem]
    assert review([], state, 27 * HOUR) == ({}, [], ["x is down"])


def test_a_short_problem_is_never_mentioned():
    state, _, _ = review([Problem("feed:x", "x", HOUR)], {}, 0)
    assert review([], state, 60) == ({}, [], [])


def test_unsent_alert_is_tried_again(tmp_path, monkeypatch):
    sent, works = [], [False]
    monkeypatch.setattr(data_health, "find_problems", lambda now: [Problem("disk", "disk is full", 0, True)])

    async def send(title, message, priority):
        sent.append(message)
        return works[0]

    monkeypatch.setattr(data_health, "_send", send)
    path = tmp_path / "state.json"
    asyncio.run(data_health.run_check(100, path))
    works[0] = True
    asyncio.run(data_health.run_check(200, path))
    asyncio.run(data_health.run_check(300, path))
    assert len(sent) == 2
    assert json.loads(path.read_text())["problems"]["disk"]["reported_at"] == 200


def test_many_failed_feeds_make_one_line():
    text = data_health.describe([Problem(f"feed:{name}", name, 0) for name in "abcdef"] + [Problem("disk", "disk", 0)])
    assert text.splitlines() == ["- disk", "- 6 feeds without healthy data: a, b, c, d, e, f"]


@pytest.mark.parametrize("url,platform", [
    ("https://discord.com/api/webhooks/1/x", "discord"), ("https://hooks.slack.com/services/x", "slack"),
    ("https://api.telegram.org/bot1/sendMessage?chat_id=2", "telegram"), ("https://ntfy.sh/topic", "ntfy"),
    ("https://evil-discord.com/x", "generic"),
])
def test_platform_is_recognised(url, platform):
    assert platform_of(url) == platform


def test_telegram_text_is_plain():
    alert = Alert(AlertType.SYSTEM_ERROR, AlertPriority.HIGH, "weather_grid", "a_b")
    payload = AlertingSystem()._format_payload(alert, "telegram")
    assert "parse_mode" not in payload and "weather_grid" in payload["text"]


def test_a_failed_job_without_a_webhook_does_not_fail_the_reporter(monkeypatch):
    monkeypatch.setattr(data_health, "_webhook", lambda: None)
    monkeypatch.setattr("sys.argv", ["data_health", "--unit-failed", "x.service"])
    assert data_health.main() == 0
