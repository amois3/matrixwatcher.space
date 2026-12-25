#!/bin/bash
# Show the state of the services, the last job results and the data.
cd "$(dirname "$0")" || exit 1
port="${MATRIX_WATCHER_WEB_PORT:-5555}"

echo "== Services"
for unit in ops/systemd/*.service; do
    name="$(basename "$unit" .service)"
    case "$name" in *@) continue ;; esac
    state="$(systemctl --user show "$name.service" -p ActiveState --value 2>/dev/null)"
    result="$(systemctl --user show "$name.service" -p Result --value 2>/dev/null)"
    printf '%-28s %-10s last result: %s\n' "$name" "${state:-unknown}" "${result:-unknown}"
done
pgrep -f "cloudflared.*tunnel" >/dev/null && echo "cloudflared                  running" || echo "cloudflared                  NOT RUNNING"

echo "== Website"
for address in "http://127.0.0.1:$port/api/health" "https://matrixwatcher.space/api/health"; do
    code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 "$address")"
    echo "$address: $code"
done

echo "== Data"
curl -s --max-time 20 "http://127.0.0.1:$port/api/coverage" | python3 -c '
import json, sys
try:
    report = json.load(sys.stdin)
except ValueError:
    sys.exit("The API does not answer")
for name, feed in report["sensors"].items():
    if feed["status"] not in ("ok", "disabled"):
        print(name, feed["status"], "; ".join(feed["issues"]), sep=": ")
print("feeds:", report["summary"], "| pipeline:", report["pipeline"]["status"])
'
