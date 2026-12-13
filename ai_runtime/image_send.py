"""Fail-closed validation for the ``send_image`` tool.

Sending is deliberately decoupled from *getting* an image: this module accepts
only paths the turn already authorized (the same whitelist ``read_image`` and
``generate_image`` use) and never re-encodes the file, so an animated GIF keeps
its frames and the bytes the user sees are the bytes that were read.

Pure logic only: the module never touches the database, the network or a QQ
session. The caller (``runner.dispatch_rpc``) owns the actual delivery callback
and the per-turn budget counters.
"""
from __future__ import annotations

from io import BytesIO
from pathlib import Path
import re

from PIL import Image, UnidentifiedImageError

from .openai_support import resolve_authorized_image_paths

MAX_SEND_IMAGES_PER_TURN = 10
MAX_SEND_IMAGE_BYTES = 16 * 1024 * 1024
MAX_SEND_TURN_BYTES = 40 * 1024 * 1024
MAX_SEND_IMAGE_PIXELS = 64_000_000
SUPPORTED_SEND_IMAGE_FORMATS = frozenset({"PNG", "JPEG", "WEBP", "GIF"})

_URL_ERROR = (
    "send_image accepts authorized local file paths, not URLs; obtain a local "
    "path first with csdata.image(id), "
    "csdata.call('member_avatar', uid='QQ号') or download_group_file"
)
_UNREADABLE_ERROR = "image file is unavailable; the original image may have been evicted"
_UNSUPPORTED_ERROR = "unsupported send image format"
_OVERSIZED_PIXELS_ERROR = "image is too large to decode"


def _bounded_budget(value, name: str) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError):
        raise ValueError(f"{name} must be a non-negative integer") from None
    if number < 0:
        raise ValueError(f"{name} must be a non-negative integer")
    return number


def prepare_send_images(
    items,
    *,
    allowed_image_paths,
    workspace: Path | None = None,
    already_sent_count: int = 0,
    already_sent_bytes: int = 0,
) -> list[dict]:
    """Validate one ``send_image`` call and return plain delivery descriptors.

    Fail-closed: an empty/absent ``allowed_image_paths`` authorizes nothing, so
    a caller that forgets the turn's whitelist can never send an arbitrary host
    file or another group's image.
    """
    if not isinstance(items, (list, tuple)):
        raise ValueError("images must be a list of 1-10 local image items")
    count = len(items)
    if not 1 <= count <= MAX_SEND_IMAGES_PER_TURN:
        raise ValueError(f"每轮最多发送 {MAX_SEND_IMAGES_PER_TURN} 张图片")
    sent_count = _bounded_budget(already_sent_count, "already_sent_count")
    sent_bytes = _bounded_budget(already_sent_bytes, "already_sent_bytes")
    if sent_count + count > MAX_SEND_IMAGES_PER_TURN:
        raise ValueError(f"每轮最多发送 {MAX_SEND_IMAGES_PER_TURN} 张图片")

    raw_paths: list[str] = []
    captions: list[str] = []
    for item in items:
        if not isinstance(item, dict):
            raise ValueError("each image item must be an object with a path")
        raw_path = item.get("path")
        if not isinstance(raw_path, str):
            raise ValueError("each image item needs a non-empty local path")
        text = raw_path.strip()
        if not text or "\x00" in text:
            raise ValueError("each image item needs a non-empty local path")
        if re.match(r"^https?://", text, re.IGNORECASE):
            raise ValueError(_URL_ERROR)
        raw_paths.append(text)
        captions.append(str(item.get("caption") or "").strip()[:120])

    # Reuse the read-image whitelist resolver: it rejects URLs, symlink chains,
    # evicted originals and anything outside this turn's authorized images.
    resolved_paths = resolve_authorized_image_paths(
        raw_paths,
        workspace=workspace,
        allowed_image_paths=allowed_image_paths,
        max_items=MAX_SEND_IMAGES_PER_TURN,
    )

    prepared: list[dict] = []
    running_bytes = sent_bytes
    for index, resolved in enumerate(resolved_paths):
        try:
            raw = Path(resolved).read_bytes()
        except OSError:
            raise ValueError(_UNREADABLE_ERROR) from None
        if not 1 <= len(raw) <= MAX_SEND_IMAGE_BYTES:
            raise ValueError("image is empty or exceeds the 16 MiB send limit")
        running_bytes += len(raw)
        if running_bytes > MAX_SEND_TURN_BYTES:
            raise ValueError("每轮累计发送图片不能超过 40 MiB")
        try:
            with Image.open(BytesIO(raw)) as probe:
                width, height = probe.size
                fmt = str(probe.format or "").upper()
                # Verification only: the original bytes are never re-encoded, so
                # animated GIFs keep every frame.
                probe.verify()
        except (UnidentifiedImageError, OSError, ValueError, SyntaxError,
                Image.DecompressionBombError):
            raise ValueError(_UNSUPPORTED_ERROR) from None
        if fmt not in SUPPORTED_SEND_IMAGE_FORMATS:
            raise ValueError(_UNSUPPORTED_ERROR)
        if not 1 <= width * height <= MAX_SEND_IMAGE_PIXELS:
            raise ValueError(_OVERSIZED_PIXELS_ERROR)
        prepared.append({
            "path": str(resolved),
            "caption": captions[index],
            "format": fmt,
            "width": width,
            "height": height,
            "bytes": len(raw),
        })
    return prepared
