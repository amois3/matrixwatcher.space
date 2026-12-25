#!/bin/bash
# Start the collector, the web server and all timers.
set -euo pipefail
cd "$(dirname "$0")"
if ! systemctl --user cat matrix-watcher-main.service >/dev/null 2>&1; then
    echo "The services are not installed yet. Run: ops/install_units.sh" >&2
    exit 1
fi
systemctl --user start matrix-watcher-main.service matrix-watcher-watchdog.service
for timer in ops/systemd/*.timer; do
    systemctl --user start "$(basename "$timer")"
done
./status.sh
