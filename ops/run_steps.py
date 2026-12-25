#!/usr/bin/env python3
"""Run several jobs one after another; a failed one does not stop the rest.

Steps are separated by ``--``. The exit code is 1 when any step failed, so
systemd still reports the failure:

    ops/run_steps.py -m src.analyzers.offline.quality_atlas --days 30 -- ops/other.py
"""

import subprocess
import sys


def split_steps(arguments: list[str]) -> list[list[str]]:
    steps: list[list[str]] = [[]]
    for argument in arguments:
        if argument == "--":
            steps.append([])
        else:
            steps[-1].append(argument)
    return [step for step in steps if step]


def main(arguments: list[str]) -> int:
    failed = []
    for step in split_steps(arguments):
        print("==>", " ".join(step), flush=True)
        if subprocess.run([sys.executable, *step]).returncode:
            failed.append(" ".join(step))
    for step in failed:
        print("FAILED:", step, file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
