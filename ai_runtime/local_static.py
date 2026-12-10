"""Optional built-in static hosting for the single-host Windows deployment.

The Linux deployment serves the built frontend (``dist/``) and the image library
(``imgs/``) through ``csbot-nginx``.  A local Windows install has no nginx, so
this module can serve the same two roots straight from the FastAPI app that
NoneBot already runs (``:8888``).  It is **opt-in**: with
``CS_LOCAL_STATIC_ENABLE`` unset or ``0`` nothing is registered and the app is
byte-for-byte what it was before.

Safety rules (they are the whole point of the module):

* only regular files inside the configured roots are ever served -- ``..``,
  absolute paths and symlinks that resolve outside the root are rejected;
* hidden segments (``.git``, ``.env``, any dot-directory) are rejected;
* directories are never listed, a missing file is a plain ``404``;
* API prefixes (``/api``, ``/onebot``) and the image prefix (``/imgs``) are
  never intercepted by the SPA catch-all.

The resolution logic is pure and synchronous so it can be unit tested without a
running FastAPI/NoneBot application.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

REPO = Path(__file__).resolve().parent.parent
IMGS_PREFIX = '/imgs/'
IMMUTABLE_CACHE = 'public, max-age=2592000'
SPA_CACHE = 'no-cache, no-store, must-revalidate'
# Prefixes owned by the API: the SPA catch-all must never answer for them.
PROTECTED_PREFIXES = ('/api', '/onebot', '/imgs')


def enabled() -> bool:
    """Whether the built-in static hosting is switched on (default: off)."""
    return str(os.getenv('CS_LOCAL_STATIC_ENABLE', '0')).strip().lower() in {'1', 'true', 'yes', 'on'}


def default_imgs_dir() -> Path:
    raw = str(os.getenv('CS_LOCAL_IMGS_DIR', '') or '').strip()
    return Path(raw) if raw else REPO / 'imgs'


def default_dist_dir() -> Path:
    raw = str(os.getenv('CS_LOCAL_DIST_DIR', '') or '').strip()
    return Path(raw) if raw else REPO / 'dist'


@dataclass(frozen=True)
class StaticHit:
    """Result of resolving a request path against one static root."""

    status: int
    path: Optional[Path] = None
    headers: dict = field(default_factory=dict)


def _parts(raw: str) -> list:
    return [part for part in str(raw or '').replace('\\', '/').split('/') if part not in ('', '.')]


def is_hidden_path(raw: str) -> bool:
    """True when any segment is hidden (dot-prefixed) or a traversal attempt."""
    for part in str(raw or '').replace('\\', '/').split('/'):
        if part in ('..',):
            return True
        if part.startswith('.') and part not in ('',):
            return True
    return False


def _inside(root: Path, candidate: Path) -> bool:
    try:
        candidate.relative_to(root)
    except ValueError:
        return False
    return True


def resolve_file(root: Path, relative: str) -> Optional[Path]:
    """Resolve ``relative`` under ``root``; only a plain file inside root hits."""
    text = str(relative or '').strip()
    if not text or is_hidden_path(text):
        return None
    if text.startswith('/') or text.startswith('\\') or ':' in text.split('/')[0]:
        return None
    try:
        base = Path(root).resolve()
    except OSError:
        return None
    if not base.is_dir():
        return None
    try:
        candidate = (base / text).resolve()
    except OSError:
        return None
    if not _inside(base, candidate):
        return None
    try:
        if not candidate.is_file():
            return None
    except OSError:
        return None
    return candidate


def resolve_imgs(root: Path, subpath: str) -> StaticHit:
    """GET /imgs/{subpath}: long-lived cache, 404 for anything else."""
    hit = resolve_file(root, subpath)
    if hit is None:
        return StaticHit(404)
    return StaticHit(200, hit, {'Cache-Control': IMMUTABLE_CACHE})


def spa_route_allowed(full_path: str) -> bool:
    """False for API/OneBot/image prefixes the SPA catch-all must not answer."""
    normalized = '/' + str(full_path or '').strip().lstrip('/')
    for prefix in PROTECTED_PREFIXES:
        if normalized == prefix or normalized.startswith(prefix + '/'):
            return False
    return True


def resolve_spa(dist_root: Path, full_path: str) -> StaticHit:
    """Static file when it exists, else ``index.html`` for a client-side route.

    A request that carries a file suffix (``/assets/index-abc.js``) is a real
    asset request: when it is missing the honest answer is ``404`` instead of an
    ``index.html`` body the browser cannot execute.
    """
    if not spa_route_allowed(full_path):
        return StaticHit(404)
    root = Path(dist_root)
    if not root.is_dir():
        return StaticHit(404)
    text = str(full_path or '').strip().strip('/')
    if text:
        hit = resolve_file(root, text)
        if hit is not None:
            return StaticHit(200, hit, {'Cache-Control': SPA_CACHE})
        if Path(text).suffix:
            return StaticHit(404)
    index = resolve_file(root, 'index.html')
    if index is None:
        return StaticHit(404)
    return StaticHit(200, index, {'Cache-Control': SPA_CACHE})


def register(app, imgs_root=None, dist_root=None) -> bool:
    """Mount the two read-only routes on ``app``; returns False when disabled.

    Must be called after every API route so FastAPI's registration order keeps
    the catch-all last.
    """
    if not enabled():
        return False
    images = Path(imgs_root) if imgs_root is not None else default_imgs_dir()
    dist = Path(dist_root) if dist_root is not None else default_dist_dir()

    # Imported lazily so importing this module stays cheap and dependency-free.
    from fastapi.responses import FileResponse, JSONResponse

    @app.get('/imgs/{subpath:path}')
    async def local_static_image(subpath: str):
        hit = resolve_imgs(images, subpath)
        if hit.path is None:
            return JSONResponse({'detail': 'Not Found'}, status_code=hit.status)
        return FileResponse(hit.path, headers=hit.headers)

    @app.get('/{full_path:path}')
    async def local_static_spa(full_path: str):
        hit = resolve_spa(dist, full_path)
        if hit.path is None:
            return JSONResponse({'detail': 'Not Found'}, status_code=hit.status)
        return FileResponse(hit.path, headers=hit.headers)

    return True
