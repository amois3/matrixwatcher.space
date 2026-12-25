#!/bin/bash
# Stop the timers, the collector and the web server. Nothing else is touched.
set -euo pipefail
cd "$(dirname "$0")"
for timer in ops/systemd/*.timer; do
    systemctl --user stop "$(basename "$timer")"
done
systemctl --user stop matrix-watcher-watchdog.service matrix-watcher-main.service
echo "Stopped. The Cloudflare tunnel is a separate service and still runs."
