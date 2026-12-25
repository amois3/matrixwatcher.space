#!/usr/bin/env python3
"""Run the Matrix Watcher web server.

Listens on this machine only; the public address is served by the tunnel.
Set MATRIX_WATCHER_WEB_HOST=0.0.0.0 to open it on the local network.
"""

import os
import sys

import uvicorn

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

if __name__ == "__main__":
    host = os.environ.get("MATRIX_WATCHER_WEB_HOST", "127.0.0.1")
    port = int(os.environ.get("MATRIX_WATCHER_WEB_PORT", "5555"))
    print(f"Matrix Watcher: http://localhost:{port}")
    uvicorn.run("web.api:app", host=host, port=port, reload=False, log_level="info",
                timeout_keep_alive=75, limit_concurrency=512)
