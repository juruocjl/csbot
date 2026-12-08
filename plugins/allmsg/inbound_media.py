"""入站大图的 HTTPS 直推暂存（`POST /api/inbound-media/`）。

现场约束：本机 ``llbot`` 与后端之间只有一条 ~40 KB/s 的反向 OneBot WS。群友发
2 MiB 原图时，``get_image`` 回传的 base64 会膨胀到 ~2.7 MB，既堵住心跳也把后面
的 AI 回复一起拖死。这里让 ``llbot`` 把 >= 32 KiB 的原图直接 HTTPS POST 到本
端点（原始二进制，不做 base64），WS 上只回一个 ~40 字节的 ``media_id``；后端
消费 ``get_image`` 时直接在进程内存里按 ``media_id`` 命中，零二次 HTTP 往返。

设计原则（与 ``outbound_media.py`` 对称）：

* 核心逻辑只用标准库，FastAPI 只在 ``register_routes()`` 内部延迟导入，离线单测
  可以按文件路径直接加载。
* 只接受魔数可识别的图片；``media_id`` 是随机 token，短 TTL 自动过期，条目数
  与总字节双上限，避免内存被大图撑爆。
* 上传必须携带 ``CS_INBOUND_MEDIA_TOKEN``（为空时回退
  ``ONEBOT_ACCESS_TOKEN``）；两者都没有时 fail-closed 返回 503，绝不匿名收图。
* 任何异常/日志/响应都不回显 token 值。
* 不提供公网 ``GET``/``DELETE`` 下载接口，最小化暴露面。

注意：``get()`` 命中后只刷新 LRU、不立即删除条目，靠短 TTL 惰性过期，避免同图
并发消费或重试时误丢。
"""
from __future__ import annotations

import hashlib
import hmac
import math
import os
import re
import secrets
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass

ROUTE_PATH = "/api/inbound-media/"
MEDIA_ID_PATTERN = re.compile(
    r"^[A-Za-z0-9_-]{24,64}\.(?:png|jpg|jpeg|gif|webp|bmp)$"
)
DEFAULT_TTL_SECONDS = 180.0
DEFAULT_MAX_ITEMS = 256
DEFAULT_MAX_TOTAL_BYTES = 128 * 1024 * 1024
DEFAULT_MAX_SINGLE_BYTES = 20 * 1024 * 1024
#: 单图硬上限：再大的请求直接 413，避免一次流式读取吃掉过多内存。
MAX_SINGLE_BYTES_CEILING = 32 * 1024 * 1024
_FALSE_VALUES = {"0", "false", "no", "off"}
_SAFE_HEADERS = {
    "Cache-Control": "private, no-store",
    "X-Content-Type-Options": "nosniff",
}


def _read_config_raw(name: str) -> str | None:
    """依次读取环境变量与 NoneBot ``driver.config``（兼容 ``.env.prod``）。

    ``csbot.service`` 由 NoneBot 直接加载 ``.env.prod`` 至 ``driver.config``，
    不会把其中的键导出到 ``os.environ``；这里优先读 ``os.environ``（方便单测与
    systemd 覆盖），缺省时再读 ``nonebot.get_driver().config``。
    """
    env_val = os.getenv(name)
    if env_val is not None:
        return env_val
    try:
        import nonebot

        cfg = nonebot.get_driver().config
    except Exception:
        return None
    for attr in (name.lower(), name):
        val = getattr(cfg, attr, None)
        if val is not None:
            return str(val)
    extra = getattr(cfg, "model_extra", None)
    if isinstance(extra, dict):
        for key in (name.lower(), name):
            if key in extra and extra[key] is not None:
                return str(extra[key])
    return None


def _env_int(name: str, default: int, *, minimum: int) -> int:
    raw = _read_config_raw(name)
    if raw is None or not raw.strip():
        return default
    try:
        return max(minimum, int(raw.strip()))
    except (TypeError, ValueError):
        return default


def _env_float(name: str, default: float, *, minimum: float) -> float:
    raw = _read_config_raw(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = float(raw.strip())
    except (TypeError, ValueError):
        return default
    if not math.isfinite(value):
        return default
    return max(minimum, value)


def _env_bool(name: str, default: bool) -> bool:
    raw = _read_config_raw(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() not in _FALSE_VALUES


@dataclass(frozen=True)
class Settings:
    """每次上传时从环境变量解析出的快照（改环境变量无需重载模块）。"""

    enabled: bool = True
    ttl_seconds: float = DEFAULT_TTL_SECONDS
    max_items: int = DEFAULT_MAX_ITEMS
    max_total_bytes: int = DEFAULT_MAX_TOTAL_BYTES
    max_single_bytes: int = DEFAULT_MAX_SINGLE_BYTES

    @classmethod
    def from_env(cls) -> "Settings":
        single = _env_int(
            "CS_INBOUND_MEDIA_MAX_SINGLE_BYTES", DEFAULT_MAX_SINGLE_BYTES, minimum=1
        )
        return cls(
            enabled=_env_bool("CS_INBOUND_MEDIA_ENABLE", True),
            ttl_seconds=_env_float(
                "CS_INBOUND_MEDIA_TTL_SECONDS", DEFAULT_TTL_SECONDS, minimum=1.0
            ),
            max_items=_env_int(
                "CS_INBOUND_MEDIA_MAX_ITEMS", DEFAULT_MAX_ITEMS, minimum=1
            ),
            max_total_bytes=_env_int(
                "CS_INBOUND_MEDIA_MAX_TOTAL_BYTES",
                DEFAULT_MAX_TOTAL_BYTES,
                minimum=1,
            ),
            max_single_bytes=min(single, MAX_SINGLE_BYTES_CEILING),
        )


def resolve_token() -> str:
    """解析上传鉴权 token：专用变量优先，回退 OneBot ws-reverse token。

    返回值只用于常量时间比对，调用方严禁打印、回显或写日志。
    """
    token = (_read_config_raw("CS_INBOUND_MEDIA_TOKEN") or "").strip()
    if token:
        return token
    return (_read_config_raw("ONEBOT_ACCESS_TOKEN") or "").strip()


def sniff_image(data: bytes) -> tuple[str, str] | None:
    """按魔数返回 ``(扩展名, MIME)``；只认路由白名单里的六种格式。"""
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "png", "image/png"
    if data.startswith(b"\xff\xd8\xff"):
        return "jpg", "image/jpeg"
    if data.startswith(b"GIF87a") or data.startswith(b"GIF89a"):
        return "gif", "image/gif"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "webp", "image/webp"
    if (
        len(data) >= 26
        and data[:2] == b"BM"
        and data[6:10] == b"\x00\x00\x00\x00"
        and int.from_bytes(data[14:18], "little") in {12, 40, 52, 56, 108, 124}
    ):
        return "bmp", "image/bmp"
    return None


class _Entry:
    __slots__ = ("data", "mime", "expires_at", "digest")

    def __init__(self, data: bytes, mime: str, expires_at: float, digest: str):
        self.data = data
        self.mime = mime
        self.expires_at = expires_at
        self.digest = digest


class InboundMediaStore:
    """进程内入站原图暂存：条目数 / 总字节双上限，过期惰性清理。

    读写都是纯内存短临界区（不 await、不触网），因此可以在事件循环与
    ``asyncio.to_thread`` 里同时调用。``put`` 与 ``get`` 命中都会刷新 LRU。
    """

    def __init__(self) -> None:
        self._entries: "OrderedDict[str, _Entry]" = OrderedDict()
        self._by_digest: dict[str, str] = {}
        self._total = 0
        self._lock = threading.Lock()

    # ------------------------------------------------------------- internals
    def _drop(self, media_id: str) -> None:
        entry = self._entries.pop(media_id, None)
        if entry is None:
            return
        self._total -= len(entry.data)
        if self._by_digest.get(entry.digest) == media_id:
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
        max_single_bytes: int,
        now: float | None = None,
    ) -> str | None:
        """存入一份原图字节并返回 ``media_id``；不能安全存放时返回 ``None``。"""
        size = len(data)
        if not data or ttl <= 0:
            return None
        if size > max_single_bytes or size > max_total_bytes:
            return None
        digest = hashlib.sha256(data).hexdigest()
        current = time.monotonic() if now is None else now
        with self._lock:
            self._purge_expired(current)
            existing = self._by_digest.get(digest)
            if existing is not None:
                entry = self._entries.get(existing)
                if entry is not None:
                    # 同图重传：续期并刷新 LRU，不重复占内存。
                    entry.expires_at = max(entry.expires_at, current + ttl)
                    self._entries.move_to_end(existing)
                    return existing
            while self._entries and (
                len(self._entries) >= max_items or self._total + size > max_total_bytes
            ):
                self._drop(next(iter(self._entries)))
            if self._total + size > max_total_bytes:
                return None
            media_id = f"{secrets.token_urlsafe(24)}.{ext}"
            while media_id in self._entries:  # token 碰撞几乎不可能，仍然兜底
                media_id = f"{secrets.token_urlsafe(24)}.{ext}"
            self._entries[media_id] = _Entry(data, mime, current + ttl, digest)
            self._by_digest[digest] = media_id
            self._total += size
            return media_id

    def get(
        self, media_id: str, *, now: float | None = None
    ) -> tuple[bytes, str] | None:
        """按 ``media_id`` 取回 ``(bytes, mime)``；不存在/过期/格式非法返回 ``None``。

        过期条目不在这里立即删除：靠 ``put`` 时的惰性清理回收，避免同图并发消费
        或重试期间把仍在被读取的字节丢掉。
        """
        if not isinstance(media_id, str) or not MEDIA_ID_PATTERN.match(media_id):
            return None
        current = time.monotonic() if now is None else now
        with self._lock:
            entry = self._entries.get(media_id)
            if entry is None:
                return None
            if entry.expires_at <= current:
                return None
            self._entries.move_to_end(media_id)
            return entry.data, entry.mime

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
            self._by_digest.clear()
            self._total = 0

    def stats(self) -> dict:
        with self._lock:
            return {"items": len(self._entries), "total_bytes": self._total}


_STORE = InboundMediaStore()


def media_store() -> InboundMediaStore:
    return _STORE


def lookup(media_id: str, *, now: float | None = None) -> tuple[bytes, str] | None:
    return _STORE.get(media_id, now=now)


# ------------------------------------------------------------------------- HTTP
def _json_response(status_code: int, payload: dict):
    from fastapi.responses import JSONResponse

    return JSONResponse(status_code=status_code, content=payload, headers=dict(_SAFE_HEADERS))


def _extract_token(headers) -> str:
    authorization = str(headers.get("authorization") or "").strip()
    if authorization:
        scheme, _, value = authorization.partition(" ")
        if scheme.lower() == "bearer":
            return value.strip()
    return str(headers.get("x-inbound-media-token") or "").strip()


def _token_matches(candidate: str, expected: str) -> bool:
    if not candidate or not expected:
        return False
    try:
        return hmac.compare_digest(candidate.encode("utf-8"), expected.encode("utf-8"))
    except Exception:  # pragma: no cover - 极端编码/类型异常一律按不匹配处理
        return False


async def _read_bounded(request, limit: int) -> bytes | None:
    """流式有界读取；超过 ``limit`` 立即返回 ``None``（绝不用无界 ``request.body()``）。"""
    buffer = bytearray()
    async for chunk in request.stream():
        if not chunk:
            continue
        buffer.extend(chunk)
        if len(buffer) > limit:
            return None
    return bytes(buffer)


async def _handle_upload(request):
    """共同的 POST 处理器：鉴权 -> 预检长度 -> 有界读取 -> 魔数 -> 暂存。"""
    settings = Settings.from_env()
    expected_token = resolve_token()
    if not settings.enabled or not expected_token:
        return _json_response(503, {"detail": "inbound media upload disabled"})

    if not _token_matches(_extract_token(request.headers), expected_token):
        return _json_response(401, {"detail": "unauthorized"})

    raw_length = str(request.headers.get("content-length") or "").strip()
    if raw_length:
        try:
            declared = int(raw_length)
        except (TypeError, ValueError):
            declared = None
        if declared is not None:
            if declared < 0:
                return _json_response(400, {"detail": "invalid content length"})
            if declared > settings.max_single_bytes or declared > settings.max_total_bytes:
                return _json_response(413, {"detail": "payload too large"})

    limit = min(settings.max_single_bytes, settings.max_total_bytes)
    body = await _read_bounded(request, limit)
    if body is None:
        return _json_response(413, {"detail": "payload too large"})
    if not body:
        return _json_response(400, {"detail": "empty body"})

    sniffed = sniff_image(body)
    if sniffed is None:
        return _json_response(415, {"detail": "unsupported image format"})
    ext, mime = sniffed

    media_id = _STORE.put(
        body,
        ext,
        mime,
        ttl=settings.ttl_seconds,
        max_items=settings.max_items,
        max_total_bytes=settings.max_total_bytes,
        max_single_bytes=settings.max_single_bytes,
    )
    if media_id is None:
        return _json_response(413, {"detail": "media store rejected payload"})
    return _json_response(
        200, {"media_id": media_id, "size": len(body), "mime": mime}
    )


def register_routes(app) -> None:
    """把 ``POST /api/inbound-media/``（含无尾斜杠）注册到 NoneBot 的 FastAPI。"""
    from fastapi import Request

    async def inbound_media_upload(request):
        return await _handle_upload(request)

    # ``from __future__ import annotations`` 会把注解编译成字符串，而 FastAPI 只会
    # 在模块全局域里解析它，看不到 register_routes 里局部导入的 Request。这里直接
    # 写入运行时类型，确保 Request 依赖注入生效（否则会退化成必填 query 参数）。
    inbound_media_upload.__annotations__["request"] = Request

    for path in (ROUTE_PATH, ROUTE_PATH.rstrip("/")):
        app.post(path, include_in_schema=False)(inbound_media_upload)
