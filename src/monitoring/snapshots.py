"""Save the public API answers as plain files, so visitors do not cause work.

Once a minute this job asks the local API for each public report and stores
the answer. The site serves the files under /snapshots/. The number of
visitors no longer matters, and when a report cannot be refreshed the last good
copy stays in place with its own time stamp.

A web server that is down or restarting is not a failure of this job: the
watchdog looks after it. Wrong or oversized answers are.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path

import requests

from ..storage.atomic import read_json, write_json, write_text

SNAPSHOTS = {
    "site": "/api/site",
    "observatory": "/api/observatory",
    "coverage": "/api/coverage",
    "forecast": "/api/forecast/space-weather",
    "forecast-benchmark": "/api/research/kp-benchmark",
    "evidence": "/api/evidence",
    "quality": "/api/research/quality",
    "lags": "/api/research/lags",
    "matrix": "/api/research/matrix",
    "control-links": "/api/research/control-links",
    "coincidence-study": "/api/research/prospective-multiscale",
    "coincidence-year": "/api/research/coincidence-year",
    "predictions": "/api/research/predictions",
    "moments": "/api/research/moments",
    "findings": "/api/research/findings",
}
MAX_BYTES = 5_000_000


def refresh(folder: Path, base_url: str, now: float | None = None, get=requests.get) -> dict:
    previous = (read_json(folder / "index.json", {}) or {}).get("snapshots", {})
    entries = {}
    for name, route in SNAPSHOTS.items():
        old = previous.get(name, {})
        checked = time.time() if now is None else now
        try:
            response = get(base_url + route, timeout=20)
            response.raise_for_status()
            if len(response.content) > MAX_BYTES:
                raise ValueError(f"answer is larger than {MAX_BYTES} bytes")
            text = json.dumps(response.json(), ensure_ascii=False, separators=(",", ":"))
            write_text(folder / f"{name}.json", text)
            entries[name] = {"updated_at": checked, "bytes": len(text.encode()), "ok": True}
        except (requests.RequestException, ValueError, OSError) as error:
            entries[name] = {**old, "ok": False, "error": type(error).__name__}
    index = {"generated_at": time.time() if now is None else now, "snapshots": entries}
    write_json(folder / "index.json", index, separators=(",", ":"))
    return index


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("logs/snapshots"))
    parser.add_argument("--base-url", default=os.environ.get("MATRIX_WATCHER_API", "http://127.0.0.1:5555"))
    args = parser.parse_args()
    index = refresh(args.out, args.base_url)
    failed = sorted(name for name, entry in index["snapshots"].items() if not entry["ok"])
    print(json.dumps({"saved": len(index["snapshots"]) - len(failed), "failed": failed}))
    if any(index["snapshots"][name]["error"] != "ConnectionError" for name in failed):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
