"""The site's own files, served under an address that names their version.

Cloudflare tells browsers to keep scripts and styles for a day, whatever this
server says. With fixed names a visitor could get a new page with old modules.
So the pages ask for ``/static/site-<version>/main.js``, where the version is a
hash of everything in the folder: a change of any file changes every address,
and imports between modules follow because they are relative.

The files are read once, at start. An update that lands on disk before the
restart therefore cannot be served under the old version's address.
"""

import hashlib
import mimetypes
import re
from pathlib import Path

from fastapi import APIRouter, HTTPException
from fastapi.responses import RedirectResponse, Response

STATIC = Path("web/static")
FOREVER = {"Cache-Control": "public, max-age=31536000, immutable"}
NOT_KEPT = {"Cache-Control": "no-store"}
_TYPES = {".js": "text/javascript", ".woff2": "font/woff2"}
# Only addresses inside quotes: share pictures are named with the full host and
# keep their fixed address, because other sites remember it.
_LOCAL = re.compile(r"(?<=[\"'`])/static/site/")


def _read(folder: Path) -> tuple[str, dict[str, bytes]]:
    files = {path.relative_to(folder).as_posix(): path.read_bytes()
             for path in sorted(folder.rglob("*")) if path.is_file()}
    digest = hashlib.sha256()
    for name, body in files.items():
        digest.update(f"{name}\0{len(body)}\0".encode())
        digest.update(body)
    return digest.hexdigest()[:12], files


VERSION, FILES = _read(STATIC / "site")
ROOT = f"/static/site-{VERSION}/"
router = APIRouter()


def versioned(name: str) -> bytes:
    """A page or the service worker, with the current addresses filled in."""
    return _LOCAL.sub(ROOT, (STATIC / name).read_text(encoding="utf-8")).encode()


@router.api_route("/static/site-{version}/{name:path}", methods=["GET", "HEAD"])
async def site_file(version: str, name: str):
    body = FILES.get(name)
    if body is None:
        raise HTTPException(status_code=404, detail="Not found")
    if version != VERSION:
        # A page from before the update. After the redirect its imports resolve
        # against the new address, so it gets one complete version.
        return RedirectResponse(ROOT + name, status_code=302, headers=NOT_KEPT)
    kind = _TYPES.get(Path(name).suffix) or mimetypes.guess_type(name)[0] or "application/octet-stream"
    return Response(body, media_type=kind, headers=FOREVER)


# Picture addresses of earlier designs. An app installed back then shows its
# next notification with the icons it remembers, until it is opened again, and
# old posts still point at the old share picture.
MOVED = {
    "icon-32.png": "icon-192.png", "icon-192.png": "icon-192.png", "icon-512.png": "icon-512.png",
    "icon-maskable-192.png": "icon-maskable-512.png", "icon-maskable-512.png": "icon-maskable-512.png",
    "apple-touch-icon.png": "icon-180.png", "favicon.svg": "icon.svg",
    "notification-badge.png": "badge-96.png", "og-image.png": "share.png",
    "brand/observatory-icon-32.png": "icon-192.png", "brand/observatory-icon-180.png": "icon-180.png",
    "brand/observatory-icon-192.png": "icon-192.png", "brand/observatory-icon-512.png": "icon-512.png",
    "brand/observatory-maskable-192.png": "icon-maskable-512.png",
    "brand/observatory-maskable-512.png": "icon-maskable-512.png",
    "brand/observatory-badge-96.png": "badge-96.png", "brand/observatory-favicon.svg": "icon.svg",
    "brand/observatory-og-1200x630.png": "share.png",
}


def _moved(old: str, new: str) -> None:
    async def redirect():
        return RedirectResponse("/static/site/" + new, status_code=302,
                                headers={"Cache-Control": "public, max-age=86400"})

    router.add_api_route("/static/" + old, redirect, methods=["GET", "HEAD"], name="moved " + old)


for _old, _new in MOVED.items():
    _moved(_old, _new)
