"""入站图片 URL 统一补全（OneBot V11 ``image`` 段 ``url`` 为空 / 纯哈希 ``file``）。

现场根因：本机 ``llbot`` 上报的入站图片段只有 ``file='<md5>.png'``、``url=''``。
``nonebot_plugin_alconna.uniseg`` 的 OneBot V11 builder 会退化成
``Image(url=seg.data["url"] or seg.data["file"])``，随后 ``image_fetch`` 直接
``GET https://<md5>.png``，``nonebot_plugin_memes``（如 ``/对称``）因此抛
``httpx.ConnectError``。

治本方案：在 NoneBot ``event_preprocessor`` 里仅对“空/不可用 url + 纯哈希或
base64 file”的 image 段做补全：

1. ``file`` 是 ``base64://`` 时直接本地解码，不调任何 API；
2. 纯哈希 ``file`` 通过 ``get_image`` 取原图（复用 ``llbot`` 的 ``[inmedia]``
   直推与 ``inbound_media`` 暂存），把字节放进同一个短时内存暂存；
3. 将 ``event.message``、``event.original_message`` 以及 ``event.reply.message``
   中对应 image 段的 ``url`` 改写为 ``http://127.0.0.1:<port>/api/inbound-media/<id>``。
   该端点只接受本机回环读取，随机 ``media_id`` 是高熵 token，短 TTL 自动过期。

兼容性：纯文本消息在扫描到没有待补全 image 段后立即返回，零 API 调用；已有
合法 URL 的图片段原样保留；``get_image`` 失败只记 warning 并 fail-open，绝不
阻断事件分发。``allmsg`` 归档、``fudu`` 复读仍可按 ``file`` 命中这里的短时
缓存，避免重复调一次 ``get_image``。
"""
from __future__ import annotations

import asyncio
import base64
import os
import re
import stat
import threading
import time
from collections import OrderedDict
from urllib.parse import urlsplit

from . import inbound_media

ENABLE_ENV = "CS_INBOUND_IMAGE_REPAIR_ENABLE"
BASE_URL_ENV = "CS_INBOUND_IMAGE_REPAIR_BASE_URL"
DEFAULT_PORT = 8888
#: llbot 的入站图片 ``file`` 是内容哈希文件名；允许 16~64 位十六进制与可选扩展名。
HASH_FILE_PATTERN = re.compile(r"^[A-Fa-f0-9]{16,64}(?:\.[A-Za-z0-9]{1,8})?$")
MAX_IMAGE_BYTES = 32 * 1024 * 1024
MAX_CACHED_FILES = 256
_FALSE_VALUES = {"0", "false", "no", "off"}
_BASE64_PREFIX = "base64://"
_LOOPBACK_HOSTS = {"127.0.0.1", "::1", "localhost"}

_FILE_MEDIA: "OrderedDict[str, tuple[str, float]]" = OrderedDict()
_FILE_LOCK = threading.Lock()
_registered = False


def _warn(message: str) -> None:
    try:
        from nonebot import logger

        logger.warning(message)
    except Exception:  # pragma: no cover - 离线/极端环境
        pass


def _debug(message: str) -> None:
    try:
        from nonebot import logger

        logger.debug(message)
    except Exception:  # pragma: no cover
        pass


def _enabled() -> bool:
    raw = inbound_media._read_config_raw(ENABLE_ENV)
    if raw is None or not str(raw).strip():
        return True
    return str(raw).strip().lower() not in _FALSE_VALUES


def _safe_base_url(value: str | None) -> str | None:
    """只接受本机回环 base URL，防止误配把群图外链到公网。"""
    text = str(value or "").strip().rstrip("/")
    if not text:
        return None
    try:
        parts = urlsplit(text)
    except Exception:
        return None
    if parts.scheme not in {"http", "https"}:
        return None
    if (parts.hostname or "").lower() not in _LOOPBACK_HOSTS:
        return None
    return text


def local_base_url() -> str:
    override = _safe_base_url(inbound_media._read_config_raw(BASE_URL_ENV))
    if override:
        return override
    port = inbound_media._env_int("PORT", DEFAULT_PORT, minimum=1)
    return f"http://127.0.0.1:{port}"


def local_media_url(media_id: str) -> str:
    return f"{local_base_url()}{inbound_media.ROUTE_PATH}{media_id}"


def is_local_repair_url(url: str) -> bool:
    """判断 URL 是否为本模块生成的回环短时外链。"""
    try:
        parts = urlsplit(str(url or ""))
    except Exception:
        return False
    if parts.scheme not in {"http", "https"}:
        return False
    if (parts.hostname or "").lower() not in _LOOPBACK_HOSTS:
        return False
    return parts.path.startswith(inbound_media.ROUTE_PATH)


def url_needs_rkey(url: str) -> bool:
    """NT 1407/1406 直链缺 rkey 或 rkey 为空时公网必 400。"""
    if "multimedia.nt.qq.com.cn" not in url:
        return False
    tail = url.split("rkey=", 1)
    return len(tail) < 2 or not tail[1].split("&", 1)[0]


def _url_usable(url: str) -> bool:
    return url.startswith(("http://", "https://")) and not url_needs_rkey(url)


def is_hash_file(value: str) -> bool:
    text = str(value or "").strip()
    if not text or text.startswith(("http://", "https://", "file://", _BASE64_PREFIX)):
        return False
    return bool(HASH_FILE_PATTERN.match(text))


def _file_of(data: dict) -> str:
    return str(data.get("file") or data.get("path") or "")


def needs_repair(data) -> bool:
    """该 image 段是否需要在事件分发前补全 ``url``。

    * ``url`` 已是可用 http(s) 且不缺 rkey -> 不改写；
    * 纯哈希 ``file`` 或 ``base64://`` 内联字节 -> 需要补全；
    * 本地绝对路径等未知形态 -> 保守跳过（不读取任意本地文件）。
    """
    if not isinstance(data, dict):
        return False
    url = str(data.get("url") or "")
    if _url_usable(url):
        return False
    file = _file_of(data)
    return file.startswith(_BASE64_PREFIX) or is_hash_file(file)


def _cached_media_id(file: str, *, now: float | None = None) -> str | None:
    current = time.monotonic() if now is None else now
    with _FILE_LOCK:
        item = _FILE_MEDIA.get(file)
        if item is None:
            return None
        media_id, expires_at = item
        if expires_at <= current:
            _FILE_MEDIA.pop(file, None)
            return None
        _FILE_MEDIA.move_to_end(file)
    if inbound_media.lookup(media_id, now=current) is None:
        with _FILE_LOCK:
            if _FILE_MEDIA.get(file, (None,))[0] == media_id:
                _FILE_MEDIA.pop(file, None)
        return None
    return media_id


def remembered_url(file: str) -> str | None:
    media_id = _cached_media_id(file)
    return local_media_url(media_id) if media_id else None


def cached_bytes_for_file(file: str) -> bytes | None:
    """供 ``allmsg.get_image`` 直接命中的短时原图字节（避免二次 HTTP/API）。"""
    media_id = _cached_media_id(file)
    if not media_id:
        return None
    entry = inbound_media.lookup(media_id)
    return entry[0] if entry else None


def _remember_file(file: str, media_id: str, ttl: float) -> None:
    if not file or not media_id:
        return
    expires_at = time.monotonic() + max(1.0, float(ttl))
    with _FILE_LOCK:
        _FILE_MEDIA[file] = (media_id, expires_at)
        _FILE_MEDIA.move_to_end(file)
        while len(_FILE_MEDIA) > MAX_CACHED_FILES:
            _FILE_MEDIA.popitem(last=False)


def _store_bytes(file: str, data: bytes, *, remember: bool = True) -> str | None:
    media_id = inbound_media.remember_image(data)
    if not media_id:
        return None
    if remember and file:
        _remember_file(file, media_id, inbound_media.Settings.from_env().ttl_seconds)
    return local_media_url(media_id)


def _base64_payload(file: str) -> bytes | None:
    encoded = file[len(_BASE64_PREFIX):].strip()
    if not encoded:
        return None
    if len(encoded) > MAX_IMAGE_BYTES * 4 // 3 + 64:
        return None
    try:
        data = base64.b64decode(encoded, validate=True)
    except Exception:
        return None
    if not data or len(data) > MAX_IMAGE_BYTES:
        return None
    return data


def local_path_bytes(path, *, limit: int = MAX_IMAGE_BYTES) -> bytes | None:
    """读取 OneBot ``get_image`` 回传的本机原图绝对路径。

    现场 ``llbot`` 已把原图落到本机 ``nt_data/Pic``，但 HTTPS 直推超过 15s
    超时、原图又大于 WS 内联阈值（256 KiB）时，响应只带 ``file`` 本地绝对
    路径，没有 ``media_id``/``base64``/``url``。csbot 与 llbot 同机时可直接
    读盘，避免 7 MiB 大图被误判成“无可用字节”。

    只接受绝对路径的普通文件，大小上限与其它取图路径一致；任何异常返回
    ``None``，由调用方继续回退 base64/URL。路径来自可信的本机 llbot，且
    后续 ``remember_image`` 会按魔数校验图片格式。
    """
    text = str(path or "").strip()
    if not text or len(text) > 4096 or not os.path.isabs(text):
        return None
    try:
        info = os.stat(text)
    except (OSError, ValueError):
        return None
    if not stat.S_ISREG(info.st_mode) or info.st_size <= 0 or info.st_size > limit:
        return None
    try:
        with open(text, "rb") as handle:
            data = handle.read(limit + 1)
    except (OSError, ValueError):
        return None
    if not data or len(data) > limit:
        return None
    return data


async def _fetch_via_get_image(bot, file: str):
    """返回 ``bytes`` 或可直接使用的公网 ``str`` URL；失败抛异常。

    大图直推超时时 llbot 只回 ``file`` 本地绝对路径，这里按需直接读盘。
    """
    result = await bot.call_api("get_image", file=file)
    if not isinstance(result, dict):
        raise ValueError("OneBot get_image returned no data")
    media_id = result.get("media_id")
    if isinstance(media_id, str) and media_id.strip():
        entry = inbound_media.lookup(media_id.strip())
        if entry is not None:
            content, _mime = entry
            if content:
                if len(content) > MAX_IMAGE_BYTES:
                    raise ValueError("image exceeds download limit")
                return content
    encoded = result.get("base64")
    if isinstance(encoded, str) and encoded:
        if encoded.startswith("data:"):
            encoded = encoded.split(",", 1)[-1]
        if len(encoded) > MAX_IMAGE_BYTES * 4 // 3 + 64:
            raise ValueError("image exceeds download limit")
        content = base64.b64decode(encoded, validate=True)
        if content:
            if len(content) > MAX_IMAGE_BYTES:
                raise ValueError("image exceeds download limit")
            return content
    local = await asyncio.to_thread(
        local_path_bytes, result.get("file"), limit=MAX_IMAGE_BYTES
    )
    if local:
        return local
    url = result.get("url")
    if isinstance(url, str) and _url_usable(url):
        return url
    raise ValueError("OneBot get_image returned no usable bytes or url")


async def _resolve_hash_file(bot, file: str, *, fetch=None):
    cached = remembered_url(file)
    if cached:
        return cached
    try:
        result = await (fetch or _fetch_via_get_image)(bot, file)
    except Exception as exc:  # noqa: BLE001 - fail-open，绝不阻断事件分发
        _warn(f"入站图片 URL 补全失败，fail-open: {type(exc).__name__}: {exc}")
        return None
    if isinstance(result, str):
        return result if _url_usable(result) else None
    if not result:
        return None
    return _store_bytes(file, bytes(result))


def _message_segments(message) -> list:
    if message is None or isinstance(message, (str, bytes)):
        return []
    try:
        return list(message)
    except TypeError:
        return []


def _image_data(segment) -> dict | None:
    if isinstance(segment, dict):
        if str(segment.get("type", "")).lower() != "image":
            return None
        data = segment.get("data")
        return data if isinstance(data, dict) else None
    if getattr(segment, "type", None) != "image":
        return None
    data = getattr(segment, "data", None)
    return data if isinstance(data, dict) else None


def collect_image_data(event) -> list[dict]:
    """收集 ``message`` / ``original_message`` / ``reply.message`` 的 image data。"""
    messages = [
        getattr(event, "message", None),
        getattr(event, "original_message", None),
    ]
    reply = getattr(event, "reply", None)
    if reply is not None:
        if isinstance(reply, dict):
            messages.append(reply.get("message"))
        else:
            messages.append(getattr(reply, "message", None))
    targets: list[dict] = []
    seen: set[int] = set()
    for message in messages:
        for segment in _message_segments(message):
            data = _image_data(segment)
            if data is None or id(data) in seen:
                continue
            seen.add(id(data))
            targets.append(data)
    return targets


def _event_group_allowed(event) -> bool:
    """与 ``blocker`` 的 ``CS_EVENT_GROUP_LIST`` 保持一致，避免为被丢弃的群做白工。"""
    group_id = getattr(event, "group_id", None)
    if group_id is None:
        return True
    try:
        import nonebot

        config = nonebot.get_driver().config
    except Exception:
        return True
    allowed = getattr(config, "cs_event_group_list", None)
    if allowed is None:
        extra = getattr(config, "model_extra", None)
        if isinstance(extra, dict):
            allowed = extra.get("cs_event_group_list")
    if allowed is None:
        return True
    return str(group_id) in {str(item) for item in allowed}


async def repair_event_images(bot, event, *, fetch=None) -> int:
    """就地补全事件中的入站图片 URL，返回改写的段数；任何异常都 fail-open。"""
    if not _enabled():
        return 0
    try:
        if getattr(event, "post_type", None) != "message":
            return 0
        self_id = getattr(bot, "self_id", None)
        user_id = getattr(event, "user_id", None)
        if self_id is not None and user_id is not None and str(user_id) == str(self_id):
            # 机器人自己发出消息的平台回声不是入站图片，无需补全。
            return 0
        if not _event_group_allowed(event):
            return 0
        targets = collect_image_data(event)
        if not targets:
            return 0
        pending = [data for data in targets if needs_repair(data)]
        if not pending:
            return 0
        resolved: dict[str, str | None] = {}
        patched = 0
        for data in pending:
            file = _file_of(data)
            if not file:
                continue
            if file in resolved:
                url = resolved[file]
            elif file.startswith(_BASE64_PREFIX):
                raw = _base64_payload(file)
                url = _store_bytes(file, raw, remember=False) if raw else None
            else:
                url = await _resolve_hash_file(bot, file, fetch=fetch)
            resolved[file] = url
            if url:
                data["url"] = url
                patched += 1
        if patched:
            _debug(f"入站图片 URL 已补全: {patched} 段")
        return patched
    except Exception as exc:  # noqa: BLE001 - 预处理器抛错会让整个事件被忽略
        _warn(f"入站图片 URL 补全异常，已放行: {type(exc).__name__}: {exc}")
        return 0


async def _repair_preprocessor(bot, event, state) -> None:  # noqa: ARG001 - NoneBot 依赖签名
    try:
        await repair_event_images(bot, event)
    except Exception as exc:  # noqa: BLE001 - 双保险：绝不阻断事件分发
        _warn(f"入站图片 URL 预处理器异常，已放行: {type(exc).__name__}: {exc}")


def install() -> None:
    """注册全局 ``event_preprocessor``；离线/无 NoneBot 环境静默跳过。"""
    global _registered
    if _registered:
        return
    try:
        from nonebot.message import event_preprocessor
    except Exception as exc:  # pragma: no cover - 离线单测桩环境
        _debug(f"event_preprocessor 不可用，跳过注册: {type(exc).__name__}")
        return
    event_preprocessor(_repair_preprocessor)
    _registered = True
