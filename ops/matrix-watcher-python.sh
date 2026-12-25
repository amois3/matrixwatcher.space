#!/bin/sh
# Run the project's Python. The systemd units call ~/matrix-watcher-python.sh,
# a copy of this file. MATRIX_WATCHER_PYTHON overrides the search.
project="$HOME/matrix-watcher"
for python in "$MATRIX_WATCHER_PYTHON" "$project/venv/bin/python" "$project/.venv/bin/python"; do
    [ -n "$python" ] && [ -x "$python" ] && exec "$python" "$@"
done
exec python3 "$@"
