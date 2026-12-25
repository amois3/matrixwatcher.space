#!/bin/bash
# Install or update the user units and timers. Safe to run again.
#
#   ops/install_units.sh            install, start the timers, restart nothing
#   ops/install_units.sh --restart  also restart the collector and the web server
set -euo pipefail

project="$(cd "$(dirname "$0")/.." && pwd -P)"
units="$HOME/.config/systemd/user"
settings="$HOME/.config/matrix-watcher.env"

if [ "$project" != "$(readlink -f "$HOME/matrix-watcher")" ]; then
    echo "The units expect the project in $HOME/matrix-watcher, but this is $project" >&2
    exit 1
fi

mkdir -p "$units"
if [ ! -e "$HOME/matrix-watcher-python.sh" ]; then
    install -m 755 "$project/ops/matrix-watcher-python.sh" "$HOME/matrix-watcher-python.sh"
fi
if [ ! -e "$settings" ]; then
    install -m 600 "$project/ops/matrix-watcher.env.example" "$settings"
    echo "Created $settings: add the alert address there"
fi

saved="$units/matrix-watcher-previous-$(date -u +%Y%m%dT%H%M%S)"
for unit in "$project"/ops/systemd/*; do
    name="$(basename "$unit")"
    if [ -e "$units/$name" ] && ! cmp -s "$unit" "$units/$name"; then
        mkdir -p "$saved"
        cp "$units/$name" "$saved/"
    fi
    install -m 644 "$unit" "$units/$name"
done
[ -d "$saved" ] && echo "Your previous units are in $saved"

systemctl --user daemon-reload
for timer in "$project"/ops/systemd/*.timer; do
    systemctl --user enable --now "$(basename "$timer")"
done
systemctl --user enable matrix-watcher-main.service matrix-watcher-watchdog.service
if [ "${1:-}" = "--restart" ]; then
    systemctl --user restart matrix-watcher-main.service matrix-watcher-watchdog.service
fi

if [ "$(loginctl show-user "$USER" --property=Linger --value 2>/dev/null || true)" != "yes" ]; then
    echo "Run once so that everything also works without a login: sudo loginctl enable-linger $USER"
fi
systemctl --user list-timers 'matrix-watcher-*' --no-pager
