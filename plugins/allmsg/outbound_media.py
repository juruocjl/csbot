"""出站大图的临时公网 HTTP 外链（内存暂存 + `/api/outbound-media/`）。

现场约束：本机 LLBot 与后端之间的单条反向 OneBot WS 带宽只有 ~40 KB/s，一条
1~2 MiB 的 ``base64://`` 图片会占满这条连接数十秒，同时把后面的 AI 文字回复
堵在队列里（体感甚至反序）。这里把大图字节暂存在后端内存里，通过随机 token +
短 TTL 的 HTTP 端点交给平台异步拉取，WS 上只留 ~100 字节的 URL。

设计原则：

* 只改写 ``base64://`` 且解码后达到阈值、魔数可识别的图片；``http(s)://``、
  ``file://``（例如 NapCat 容器里的 ``/app/imgs/...``）与未知二进制一律原样
  放行，不碰远端容器路径。
* 任何解码/暂存异常都 fail-open：返回原 payload 并打 warning，绝不导致消息
  发不出去。
* ``plugins/allmsg/outgoing.py`` 的归档发生在本改写之前，因此 durable outbox
  保存的仍是原始像素，不会把会过期的临时外链写进历史/索引。
* 存储有条目数与总字节双上限，写入前惰性清理过期条目，再按 LRU/FIFO 淘汰
  最旧条目；单图超限（> 20 MiB）或不识别时优雅降级为原直发。

本模块只用标准库，离线测试可以像 ``checks/gcp_migrate_test.py`` 那样直接加载，
FastAPI 只在 ``register_routes()`` 内部延迟导入。
"""
from __future__ import annotations

import base64
import hashlib
import math
import os
import re
import secrets
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass

DEFAULT_BASE_URL = "https://cs.ave-mujica.top"
DEFAULT_MIN_BYTES = 32768
DEFAULT_TTL_SECONDS = 180.0
DEFAULT_MAX_ITEMS = 256
DEFAULT_MAX_TOTAL_BYTES = 128 * 1024 * 1024
#: 单张图的内存上限：更大的图直接保留内联，避免一次编码/暂存吃满内存。
SINGLE_IMAGE_MAX_BYTES = 20 * 1024 * 1024
ROUTE_PREFIX = "/api/outbound-media/"
FILENAME_PATTERN = re.compile(r"^[A-Za-z0-9_-]{24,64}\.(?:png|jpg|jpeg|gif|webp)$")
BASE64_PREFIX = "base64://"
_FALSE_VALUES = {"0", "false", "no", "off"}



def _warn(message: str) -> None:
    """Best-effort warning: offline checks may not have a NoneBot logger."""
    try:
        from nonebot import logger

        logger.warning(message)
    except Exception:  # pragma: no cover - 只有离线/极端情况下会走到
        pass


def _debug(message: str) -> None:
    try:
        from nonebot import logger

        logger.debug(message)
    except Exception:  # pragma: no cover
        pass


def _info(message: str) -> None:
    try:
        from nonebot import logger

        logger.info(message)
    except Exception:  # pragma: no cover
        pass


def _env_int(name: str, default: int, *, minimum: int) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        return max(minimum, int(raw.strip()))
    except (TypeError, ValueError):
        return default


def _env_float(name: str, default: float, *, minimum: float) -> float:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = float(raw.strip())
    except (TypeError, ValueError):
        return default
    if not math.isfinite(value):
        return default
    return max(minimum, value)


@dataclass(frozen=True)
class Settings:
    """每次改写时从环境变量解析出的快照（改环境变量无需重载模块）。"""

    enabled: bool = True
    base_url: str = DEFAULT_BASE_URL
    min_bytes: int = DEFAULT_MIN_BYTES
    ttl_seconds: float = DEFAULT_TTL_SECONDS
    max_items: int = DEFAULT_MAX_ITEMS
    max_total_bytes: int = DEFAULT_MAX_TOTAL_BYTES

    @property
    def rewriting(self) -> bool:
        return bool(self.enabled and self.base_url)

    @classmethod
    def from_env(cls) -> "Settings":
        raw_enable = os.getenv("CS_OUTBOUND_IMAGE_URL_ENABLE")
        enabled = True if raw_enable is None else (
            raw_enable.strip().lower() not in _FALSE_VALUES
        )
        raw_base = os.getenv("CS_OUTBOUND_IMAGE_URL_BASE")
        base_url = DEFAULT_BASE_URL if raw_base is None else raw_base.strip().rstrip("/")
        return cls(
            enabled=enabled,
            base_url=base_url,
            min_bytes=_env_int("CS_OUTBOUND_IMAGE_MIN_BYTES", DEFAULT_MIN_BYTES, minimum=0),
            ttl_seconds=_env_float(
                "CS_OUTBOUND_IMAGE_TTL_SECONDS", DEFAULT_TTL_SECONDS, minimum=1.0
            ),
            max_items=_env_int("CS_OUTBOUND_IMAGE_MAX_ITEMS", DEFAULT_MAX_ITEMS, minimum=1),
            max_total_bytes=_env_int(
                "CS_OUTBOUND_IMAGE_MAX_TOTAL_BYTES", DEFAULT_MAX_TOTAL_BYTES, minimum=1
            ),
        )


def sniff_image(data: bytes) -> tuple[str, str] | None:
    """按魔数返回 ``(扩展名, MIME)``；只认路由白名单里的四种格式。"""
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "png", "image/png"
    if data.startswith(b"\xff\xd8\xff"):
        return "jpg", "image/jpeg"
    if data.startswith(b"GIF87a") or data.startswith(b"GIF89a"):
        return "gif", "image/gif"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "webp", "image/webp"
    return None


class _Entry:
    __slots__ = ("data", "mime", "expires_at", "digest")

    def __init__(self, data: bytes, mime: str, expires_at: float, digest: str):
        self.data = data
        self.mime = mime
        self.expires_at = expires_at
        self.digest = digest


class OutboundMediaStore:
    """进程内大图暂存：条目数 / 总字节双上限，过期惰性清理。

    ``put`` 与 ``get`` 都只用一把短临界区的 ``threading.Lock``（纯内存操作，
    不 await、不触网），因此可以从事件循环和 ``asyncio.to_thread`` 里同时调用。
    ``get`` 会把命中的条目移到队尾，淘汰顺序即 LRU。
    """

    def __init__(self) -> None:
        self._entries: "OrderedDict[str, _Entry]" = OrderedDict()
        self._by_digest: dict[str, str] = {}
        self._total = 0
        self._lock = threading.Lock()

    # ------------------------------------------------------------- internals
    def _drop(self, filename: str) -> None:
        entry = self._entries.pop(filename, None)
        if entry is None:
            return
        self._total -= len(entry.data)
        if self._by_digest.get(entry.digest) == filename:
            self._by_digest.pop(entry.digest, None)

    def _purge_expired(self, now: float) -> None:
        expired = [name for name, entry in self._entries.items() if entry.expires_at <= now]
        for name in expired:
            self._drop(name)

    # ---------------------------------------------------------------- public
    def put(
        self,
        data: bytes,
        ext: str,
        mime: str,
        *,
        ttl: float,
        max_items: int,
        max_total_bytes: int,
        now: float | None = None,
    ) -> str | None:
        """存入一份图片字节并返回可下载文件名；不能安全存放时返回 ``None``。"""
        size = len(data)
        if not data or ttl <= 0 or size > SINGLE_IMAGE_MAX_BYTES:
            return None
        if size > max_total_bytes:
            return None
        digest = hashlib.sha256(data).hexdigest()
        current = time.monotonic() if now is None else now
        with self._lock:
            self._purge_expired(current)
            existing = self._by_digest.get(digest)
            if existing is not None:
                entry = self._entries.get(existing)
                if entry is not None:
                    entry.expires_at = max(entry.expires_at, current + ttl)
                    self._entries.move_to_end(existing)
                    return existing
            while self._entries and (
                len(self._entries) >= max_items or self._total + size > max_total_bytes
            ):
                self._drop(next(iter(self._entries)))
            if self._total + size > max_total_bytes:
                return None
            filename = f"{secrets.token_urlsafe(24)}.{ext}"
            while filename in self._entries:  # token 碰撞几乎不可能，仍然兜底
                filename = f"{secrets.token_urlsafe(24)}.{ext}"
            self._entries[filename] = _Entry(data, mime, current + ttl, digest)
            self._by_digest[digest] = filename
            self._total += size
            return filename

    def get(self, filename: str, *, now: float | None = None) -> tuple[bytes, str] | None:
        """按文件名取回 ``(bytes, mime)``；不存在/过期/格式非法都返回 ``None``。"""
        if not FILENAME_PATTERN.match(filename):
            return None
        current = time.monotonic() if now is None else now
        with self._lock:
            entry = self._entries.get(filename)
            if entry is None:
                return None
            if entry.expires_at <= current:
                self._drop(filename)
                return None
            self._entries.move_to_end(filename)
            return entry.data, entry.mime

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
            self._by_digest.clear()
            self._total = 0

    def stats(self) -> dict:
        with self._lock:
            return {"items": len(self._entries), "total_bytes": self._total}


_STORE = OutboundMediaStore()


def media_store() -> OutboundMediaStore:
    return _STORE


def public_url(filename: str, *, base_url: str | None = None) -> str:
    base = (DEFAULT_BASE_URL if base_url is None else base_url).rstrip("/")
    return f"{base}{ROUTE_PREFIX}{filename}"


def lookup(filename: str, *, now: float | None = None) -> tuple[bytes, str] | None:
    return _STORE.get(filename, now=now)


def _base64_file_to_url(value: str, settings: Settings) -> str | None:
    if not value.startswith(BASE64_PREFIX):
        return None
    encoded = value[len(BASE64_PREFIX):].strip()
    if not encoded:
        return None
    if len(encoded) * 3 // 4 < settings.min_bytes:
        return None  # 明显低于阈值，省掉一次解码
    if len(encoded) * 3 // 4 > SINGLE_IMAGE_MAX_BYTES:
        return None  # 明显超单图上限，省掉一次大内存解码
    try:
        raw = base64.b64decode(encoded, validate=True)
    except Exception as exc:
        _warn(f"出站图片 base64 解码失败，保留原内联发送: {type(exc).__name__}")
        return None
    if len(raw) < settings.min_bytes:
        return None
    sniffed = sniff_image(raw)
    if sniffed is None:
        return None  # 未知格式（如 BMP/AVIF）保留原发送，路由白名单也不接受
    ext, mime = sniffed
    filename = _STORE.put(
        raw,
        ext,
        mime,
        ttl=settings.ttl_seconds,
        max_items=settings.max_items,
        max_total_bytes=settings.max_total_bytes,
    )
    if filename is None:
        return None
    _debug(f"出站大图转为临时外链: {len(raw)} bytes -> {filename}")
    return public_url(filename, base_url=settings.base_url)


def _segment_parts(item):
    if isinstance(item, dict):
        kind = item.get("type")
        data = item.get("data")
    else:
        kind = getattr(item, "type", None)
        data = getattr(item, "data", None)
    if not isinstance(kind, str) or not isinstance(data, dict):
        return None, None
    return kind, dict(data)


def _rewrite_items(items, settings: Settings) -> list:
    result = []
    for item in items:
        kind, data = _segment_parts(item)
        if kind is None:
            result.append(item)
            continue
        if kind == "image":
            url = _base64_file_to_url(str(data.get("file") or ""), settings)
            if url:
                data["file"] = url
        elif kind == "node":
            content = data.get("content")
            if content is not None:
                data["content"] = _rewrite_value(content, settings)
        result.append({"type": kind, "data": data})
    return result


def _rewrite_value(value, settings: Settings):
    if isinstance(value, str) or value is None:
        return value
    if isinstance(value, (list, tuple)):
        return _rewrite_items(value, settings)
    if isinstance(value, dict):
        return _rewrite_items([value], settings)[0]
    if hasattr(value, "type") and hasattr(value, "data"):
        return _rewrite_items([value], settings)[0]
    return value


def rewrite_outbound_message(value, *, settings: Settings | None = None):
    """返回改写后的 payload 副本；任何异常都 fail-open 返回原值。

    常规消息（``message``）与合并转发（``messages``，包括 node 递归内嵌）都走
    同一入口；只把大 ``base64://`` 图片换成临时 URL，文本/at/表情等原样保留。
    """
    settings = settings or Settings.from_env()
    if not settings.rewriting:
        return value
    try:
        return _rewrite_value(value, settings)
    except Exception as exc:  # 兜底：绝不因为外链改造让消息发不出去
        _warn(f"出站图片外链改写失败，回退原 payload: {type(exc).__name__}: {exc}")
        return value


def _serve(filename: str, *, with_body: bool):
    from fastapi import Response

    headers = {"Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff"}
    entry = lookup(filename)
    if entry is None:
        return Response(content=b"", status_code=404, media_type="text/plain", headers=headers)
    data, mime = entry
    headers["Content-Length"] = str(len(data))
    return Response(content=data if with_body else b"", media_type=mime, headers=headers)


def register_routes(app) -> None:
    """把 ``GET``/``HEAD /api/outbound-media/{filename}`` 注册到 NoneBot 的 FastAPI。

    先注册 HEAD、再注册 GET：框架一旦把 HEAD 自动补进 GET 路由，GET 在前就会被
    截走并回一整个响应体；当前 FastAPI 版本不会，但这个顺序对两种行为都安全。
    """
    settings = Settings.from_env()
    # 启动时打印一次生效值：同机却仍显示公网域名时，就是漏配
    # CS_OUTBOUND_IMAGE_URL_BASE（会绕回隧道并触发 30s 超时）。
    _info(f"出站大图外链: enabled={settings.enabled} base={settings.base_url or '(disabled)'}")
    route = f"{ROUTE_PREFIX}{{filename}}"

    @app.head(route, include_in_schema=False)
    async def outbound_media_head(filename: str):  # noqa: ANN001 - FastAPI handler
        return _serve(filename, with_body=False)

    @app.get(route, include_in_schema=False)
    async def outbound_media_get(filename: str):  # noqa: ANN001 - FastAPI handler
        return _serve(filename, with_body=True)
