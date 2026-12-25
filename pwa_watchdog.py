#!/usr/bin/env python3
"""Run the web server and restart it when it stops answering.

The watchdog owns exactly one child process and never touches others. A busy
server that still answers is left alone: load alone is no reason to drop the
visitors.
"""

import os
import signal
import subprocess
import sys
import threading
import time
import urllib.request

ROOT = os.path.dirname(os.path.abspath(__file__))
PORT = int(os.environ.get("MATRIX_WATCHER_WEB_PORT", "5555"))
CHECK_INTERVAL = 15
START_GRACE = 240  # a cold start on the busy laptop takes about two minutes
ANSWER_TIMEOUT = 10
FAILURES_BEFORE_RESTART = 3
STOP_TIMEOUT = 20
MAX_RESTART_DELAY = 300


def log(message: str) -> None:
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {message}", flush=True)


def answers() -> bool:
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{PORT}/api/health", timeout=ANSWER_TIMEOUT) as reply:
            return reply.status == 200
    except OSError:
        return False


class Watchdog:
    def __init__(self, command: list[str] | None = None, check=answers):
        self.command = command or [sys.executable, os.path.join(ROOT, "run_pwa.py")]
        self.check = check
        self.child: subprocess.Popen | None = None
        self.stopping = threading.Event()
        self.started_at = 0.0
        self.failures = 0
        self.restart_delay = 1.0

    def start(self) -> None:
        self.child = subprocess.Popen(self.command, cwd=ROOT)
        self.started_at, self.failures = time.monotonic(), 0
        log(f"Web server started, PID {self.child.pid}")

    def stop(self) -> None:
        if self.child is None or self.child.poll() is not None:
            return
        self.child.terminate()
        try:
            self.child.wait(STOP_TIMEOUT)
        except subprocess.TimeoutExpired:
            log("Web server ignored the stop request, killing it")
            self.child.kill()
            self.child.wait()

    def restart(self, reason: str) -> None:
        log(f"{reason}; restarting in {self.restart_delay:.0f} s")
        self.stop()
        if not self.stopping.wait(self.restart_delay):
            self.restart_delay = min(self.restart_delay * 2, MAX_RESTART_DELAY)
            self.start()

    def step(self) -> None:
        """One check. Repeated restarts wait longer and longer."""
        code = self.child.poll()
        if code is not None:
            self.restart(f"Web server exited with code {code}")
            return
        if self.check():
            self.failures = 0
            if time.monotonic() - self.started_at > 600:
                self.restart_delay = 1.0
            return
        if time.monotonic() - self.started_at < START_GRACE:
            return
        self.failures += 1
        log(f"No answer ({self.failures} of {FAILURES_BEFORE_RESTART})")
        if self.failures >= FAILURES_BEFORE_RESTART:
            self.restart("Web server does not answer")

    def run(self) -> None:
        self.start()
        while not self.stopping.wait(CHECK_INTERVAL):
            self.step()
        self.stop()
        log("Stopped")


def main() -> None:
    watchdog = Watchdog()
    for name in (signal.SIGTERM, signal.SIGINT):
        signal.signal(name, lambda *_: watchdog.stopping.set())
    watchdog.run()


if __name__ == "__main__":
    main()
