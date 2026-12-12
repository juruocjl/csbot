from ai_runtime.image_archive import image_segment
from nonebot import get_plugin_config
from nonebot.plugin import PluginMetadata
from nonebot.adapters.onebot.v11 import Message, GroupMessageEvent, MessageSegment
from nonebot.params import CommandArg
from nonebot import on_command, on_message
from nonebot import logger
from nonebot import require
from nonebot import get_driver
from nonebot.adapters.onebot.v11 import Bot

require("utils")
from ..utils import getcard
from ..utils import async_session_factory
from ..utils import get_session, get_today_start_timestamp
from ..utils import local_storage
from ..utils.forward import send_or_forward_group_text

require("models")
from ..models import GroupMsg, ImgCacheInfo, GroupMember

require("chat_history")
from ..chat_history import db as chat_history_db


from .config import Config

from collections import defaultdict
import msgpack
import time
import hashlib
from typing import Awaitable, Callable
from pathlib import Path
import random
import json
import html
import asyncio
import base64
import math
import os
import re
from io import BytesIO
from datetime import date, datetime, timedelta
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from sqlalchemy import String, Integer, LargeBinary, select, func, desc, text, Boolean
from sqlalchemy.orm import Mapped, mapped_column
from ai_runtime.media import media_cache
from ai_runtime.mentions import at_display_name

__plugin_meta__ = PluginMetadata(
    name="allmsg",
    description="",
    usage="",
    config=Config,
)


config = get_plugin_config(Config)
# Send staging and the platform echo can differ by a few seconds. A numeric
# message ID alone can also refer to an unrelated historical message.
MESSAGE_DEDUP_SECONDS = 120

plt.rcParams["font.sans-serif"] = [
    "WenQuanYi Micro Hei",
    "Noto Sans CJK SC",
    "SimHei",
    "Arial Unicode MS",
    "DejaVu Sans",
]
plt.rcParams["axes.unicode_minus"] = False


class DataManager:
    async def insert_groupmsg(self, mid: int, sid: str, timestamp: int, data_bytes: bytes) -> int:
        async with async_session_factory() as session:
            async with session.begin():
                gid = sid.split("_")[1]
                await session.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:key,0))"),
                                      {"key": f"group-message:{gid}:{mid}"})
                existing = await session.scalar(select(GroupMsg.id).where(
                    GroupMsg.mid == mid,
                    GroupMsg.sid == sid,
                    GroupMsg.timestamp.between(timestamp - MESSAGE_DEDUP_SECONDS, timestamp + MESSAGE_DEDUP_SECONDS),
                ).order_by(GroupMsg.id.asc()).limit(1))
                if existing is not None:
                    return existing
                msg = GroupMsg(mid=mid, sid=sid, timestamp=timestamp, data=data_bytes)
                session.add(msg)
                await session.flush()
                return msg.id

    async def touch_img_cache(self, hashval: str) -> tuple[bool, bool]:
        async with async_session_factory() as session:
            async with session.begin():
                row = await session.get(ImgCacheInfo, hashval)
                if row is None:
                    row = ImgCacheInfo(hash=hashval, count=1, valid=True)
                    session.add(row)
                    return False, False
                valid = row.valid
                row.valid = True
                row.count = (row.count or 0) + 1
                return True, valid

    async def touch_group_member(self, gid: str, uid: str) -> None:
        async with async_session_factory() as session:
            async with session.begin():
                row = await session.get(GroupMember, {"gid": gid, "uid": uid})
                if row is None:
                    session.add(GroupMember(gid=gid, uid=uid))
    

    async def get_id_by_mid(
        self, mid: int, group_id: str | None = None, *,
        timestamp: int | None = None, sid: str | None = None,
    ) -> int:
        async with async_session_factory() as session:
            stmt = select(GroupMsg.id).where(GroupMsg.mid == mid)\
                .order_by(GroupMsg.timestamp.desc())\
                .limit(1)
            if group_id is not None:
                stmt = stmt.where(GroupMsg.sid.like(f"group\\_{group_id}\\_%", escape="\\"))
            if sid is not None:
                stmt = stmt.where(GroupMsg.sid == sid)
            if timestamp is not None:
                stmt = stmt.where(GroupMsg.timestamp.between(
                    timestamp - MESSAGE_DEDUP_SECONDS, timestamp + MESSAGE_DEDUP_SECONDS,
                ))
            
            result = await session.execute(stmt)
            row_id = result.scalar()
            return row_id if row_id is not None else -1

    async def get_groupmsg_data(self, record_id: int) -> bytes | None:
        async with async_session_factory() as session:
            row = await session.get(GroupMsg, record_id)
            return bytes(row.data) if row is not None and row.data is not None else None

    async def update_groupmsg_data(self, record_id: int, data_bytes: bytes) -> bool:
        async with async_session_factory() as session:
            async with session.begin():
                row = await session.get(GroupMsg, record_id)
                if row is None:
                    return False
                row.data = data_bytes
                return True

    async def get_all_msg(self, groupid: str, userid: str="%", tmrange: tuple[int, int]=(0, int(1e10))) -> dict:
        async with async_session_factory() as session:
            # 构造 LIKE 字符串: group_{groupid}_{userid}
            like_str = f"group_{groupid}_{userid}"
            
            stmt = select(GroupMsg).where(
                GroupMsg.sid.like(like_str),
                GroupMsg.timestamp >= int(tmrange[0]),
                GroupMsg.timestamp <= int(tmrange[1])
            )
            
            result = await session.execute(stmt)
            msgs = result.scalars().all() # 获取所有对象列表
            
            msgdict = {}
            for msg in msgs:
                # 保持原本的返回格式
                msgdict[msg.id] = (msg.sid, msg.timestamp, msgpack.loads(msg.data))
            return msgdict

    async def get_active_user(self, groupid) -> list[str]:
        async with async_session_factory() as session:
            like_str = f"group_{groupid}_%"
            today_start = get_today_start_timestamp()
            
            stmt = select(GroupMsg.sid).distinct().where(
                GroupMsg.sid.like(like_str),
                GroupMsg.timestamp >= today_start
            )
            
            result = await session.execute(stmt)
            return list(result.scalars().all())

    async def get_msg_count(self, groupid) -> int:
        async with async_session_factory() as session:
            like_str = f"group_{groupid}_%"
            
            stmt = select(func.count()).select_from(GroupMsg).where(
                GroupMsg.sid.like(like_str)
            )
            
            result = await session.execute(stmt)
            count = result.scalar()
            return count if count is not None else 0

    async def get_user_daily_msg_count(self, groupid: str, userid: str, days: int = 30) -> list[tuple[datetime, int]]:
        async with async_session_factory() as session:
            sid = f"group_{groupid}_{userid}"
            now = datetime.now()
            today = datetime(now.year, now.month, now.day)
            start_date = today - timedelta(days=days - 1)
            start_ts = int(start_date.timestamp())
            end_ts = int((today + timedelta(days=1)).timestamp()) - 1

            stmt = select(GroupMsg.timestamp).where(
                GroupMsg.sid == sid,
                GroupMsg.timestamp >= start_ts,
                GroupMsg.timestamp <= end_ts
            )
            result = await session.execute(stmt)
            rows = result.scalars().all()

            counter: defaultdict[datetime, int] = defaultdict(int)
            for ts in rows:
                day = datetime.fromtimestamp(ts)
                day_key = datetime(day.year, day.month, day.day)
                counter[day_key] += 1

            return [
                (start_date + timedelta(days=i), counter[start_date + timedelta(days=i)])
                for i in range(days)
            ]

    

full_dir = Path("imgs") / "history" / "full"
small_dir = Path("imgs") / "history" / "small"

cache_dir = Path("imgs") / "cache"

img_lock = asyncio.Lock()
img_cache_lock = asyncio.Lock()

if not full_dir.exists():
    full_dir.mkdir(parents=True)
if not small_dir.exists():
    small_dir.mkdir(parents=True)
if not cache_dir.exists():
    cache_dir.mkdir(parents=True)

db = DataManager()

allmsg = on_message(priority=0, block=False)

report = on_command("统计", priority=10, block=True)
talk_trend = on_command("发言", priority=10, block=True)

async def get_msg_status(groupid) -> str:
    count = await db.get_msg_count(groupid)
    return f"本群已记录消息数：{count}"

def _url_needs_rkey(url: str) -> bool:
    """NT 1407/1406 直链缺 rkey（或 rkey 为空）时公网必 400，直接走 OneBot 原图回传。"""
    if "multimedia.nt.qq.com.cn" not in url:
        return False
    tail = url.split("rkey=", 1)
    return len(tail) < 2 or not tail[1].split("&", 1)[0]


def _lookup_inbound_media(media_id: str):
    """按 media_id 读取本进程入站暂存；模块/存储异常一律返回 None（fail-open）。"""
    try:
        from .inbound_media import lookup as _lookup
    except Exception as exc:  # noqa: BLE001 - 离线加载/异常环境都回退旧路径
        logger.warning(f"入站图片暂存模块不可用，回退旧路径: {type(exc).__name__}")
        return None
    try:
        return _lookup(media_id)
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"入站图片暂存读取失败，回退旧路径: {type(exc).__name__}")
        return None


async def _get_image_via_onebot(bot: Bot, file: str) -> bytes:
    """llbot 已把原图落到本机时，优先按 media_id 内存直读，回退 base64/本地路径。

    现场大图（>256 KiB）的 HTTPS 直推在 15s 超时后，llbot 会故意不回 base64
    （避免撑爆 WS 心跳），只在响应 ``file`` 里给出本机原图绝对路径。csbot 与
    llbot 同机时直接读盘，避免 7 MiB 大图归档失败。
    """
    result = await bot.call_api("get_image", file=file)
    if not isinstance(result, dict):
        raise ValueError("OneBot get_image returned no data")
    limit = 32 * 1024**2
    media_id = result.get("media_id")
    if isinstance(media_id, str) and media_id.strip():
        entry = _lookup_inbound_media(media_id.strip())
        if entry is not None:
            content, _mime = entry
            if not content:
                raise ValueError("image has no accessible bytes")
            if len(content) > limit:
                raise ValueError("image exceeds download limit")
            return content
        logger.warning("llbot get_image media_id 未命中或已过期，尝试兼容回退")
    encoded = result.get("base64")
    if encoded:
        if encoded.startswith("data:"):
            encoded = encoded.split(",", 1)[-1]
        if len(encoded) > limit * 4 // 3 + 32:
            raise ValueError("image exceeds download limit")
        content = base64.b64decode(encoded, validate=True)
        if not content:
            raise ValueError("image has no accessible bytes")
        return content
    try:
        from .inbound_image_repair import local_path_bytes as _local_path_bytes
        local = await asyncio.to_thread(
            _local_path_bytes, result.get("file"), limit=limit
        )
    except Exception:  # noqa: BLE001 - 本地路径不可用时保持原有报错
        local = None
    if local:
        return local
    raise ValueError("OneBot get_image returned no base64")


async def get_image(file: str, url: str, bot: Bot | None = None) -> bytes:
    limit = 32 * 1024**2
    if file.startswith("base64://"):
        if len(file) > limit * 4 // 3 + 32:
            raise ValueError("image exceeds download limit")
        return base64.b64decode(file[9:], validate=True)
    try:
        from .inbound_image_repair import cached_bytes_for_file as _cached_bytes
        cached = _cached_bytes(file)
        if cached:
            return cached
    except Exception:  # noqa: BLE001 - 缓存不可用时继续原有下载/回传路径
        pass
    target = url or (file if file.startswith(("https://", "http://")) else "")
    last_error: Exception | None = None
    if target and not _url_needs_rkey(target):
        try:
            # Do not retain a second, unbounded copy in imgs/cache.
            async with get_session().get(target) as res:
                res.raise_for_status()
                content = bytearray()
                async for chunk in res.content.iter_chunked(65536):
                    content.extend(chunk)
                    if len(content) > limit:
                        raise ValueError("image exceeds download limit")
                return bytes(content)
        except Exception as exc:  # noqa: BLE001 - fall through to llbot native path
            last_error = exc
            logger.warning(f"图片公网下载失败，尝试 llbot 原图回传: {type(exc).__name__}")
    if bot is not None and file and not file.startswith(("http://", "https://")):
        try:
            return await _get_image_via_onebot(bot, file)
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            logger.warning(f"llbot get_image 回传失败: {type(exc).__name__}: {exc}")
    if not target:
        raise ValueError("image has no accessible bytes or URL") from last_error
    if last_error is not None:
        raise ValueError(f"image download failed: {last_error}") from last_error
    raise ValueError("image has no accessible bytes or URL")


_REPEAT_IMAGE_MAX_BYTES = 32 * 1024**2
_IMAGE_HASH_RE = re.compile(r"^[a-f0-9]{64}$")


def _needs_repeat_image_rebuild(data) -> bool:
    """入站图片段能否原样回发：能则 False，需要换成本地原图字节则 True。

    现场 ``llbot:18332`` 的 ``uri2local`` 只认本地绝对路径 / URL / base64；
    入站 ``url`` 为空、``file`` 只剩纯哈希文件名时会被判成
    ``不支持的文件类型: 2`` -> ``ActionFailed``。已有可用公网 URL（含 rkey）、
    base64 内联字节或真实存在的本地绝对路径都保持原样。本模块补全的回环短时
    URL 必须视为“需要重建”，否则复读会把只在本机有效的链接发到平台。
    """
    if not isinstance(data, dict):
        return False
    file = str(data.get("file") or data.get("path") or "")
    url = str(data.get("url") or "")
    if url.startswith(("http://", "https://")) and not _url_needs_rkey(url):
        try:
            from .inbound_image_repair import is_local_repair_url as _is_local_repair
            if _is_local_repair(url):
                return True
        except Exception:  # noqa: BLE001 - 模块不可用时保持旧行为
            pass
        return False
    if file.startswith(("base64://", "http://", "https://", "file://")):
        return False
    if file and os.path.isabs(file) and os.path.isfile(file):
        return False
    return True


async def _archived_repeat_images(record_id: int) -> list[bytes | None]:
    """按 ``imagev2`` 顺序取归档原图字节；缺失/淘汰的位置写 ``None``。

    归档的 ``full/<hash>.png`` 保留入站原始字节（GIF 不会被缩略图覆盖），因此
    复读动图能原样保留；读不到时返回 ``None`` 交给 OneBot 回传兜底。
    """
    if not record_id or record_id <= 0:
        return []
    data = await db.get_groupmsg_data(record_id)
    if not data:
        return []
    try:
        msglist = msgpack.loads(data)
    except Exception as exc:  # noqa: BLE001 - 归档损坏时按无缓存处理
        logger.warning(f"复读原图归档解析失败: {type(exc).__name__}")
        return []
    try:
        cache = media_cache()
    except Exception as exc:  # noqa: BLE001 - 缓存不可用时退回 OneBot 回传
        logger.warning(f"原图缓存不可用: {type(exc).__name__}")
        return []
    images: list[bytes | None] = []
    for seg in msglist:
        if not (isinstance(seg, (list, tuple)) and seg and seg[0] == "imagev2"):
            continue
        digest = str(seg[1]) if len(seg) > 1 else ""
        content: bytes | None = None
        if _IMAGE_HASH_RE.match(digest):
            try:
                with cache.lease(digest) as path:
                    if path.stat().st_size <= _REPEAT_IMAGE_MAX_BYTES:
                        content = await asyncio.to_thread(path.read_bytes)
            except Exception as exc:  # noqa: BLE001 - 淘汰/丢失都回退 OneBot
                logger.warning(f"复读原图缓存读取失败: {type(exc).__name__}")
        images.append(content)
    return images


async def build_repeat_message(bot: Bot, group_id: str, message_id: int,
                               message: Message,
                               timestamp: int | None = None) -> tuple[Message, int]:
    """把待复读的入站消息改写成可安全回发的 payload。

    每个不可原样回发的 ``image`` 段优先使用本地原图缓存里的原始字节，其次才走
    ``get_image`` 的 OneBot 原图回传；两条路都拿不到时跳过该图并记 warning，
    绝不让 ``ActionFailed`` 冒到 matcher 层。返回 ``(payload, dropped)``，
    ``dropped`` 是被跳过的图片数。
    """
    # 纯文本复读占绝大多数：没有需要换字节的图片段时直接原样返回，不查库。
    if not any(
        getattr(seg, "type", None) == "image"
        and _needs_repeat_image_rebuild(getattr(seg, "data", None) or {})
        for seg in message
    ):
        return message, 0
    try:
        record_id = await db.get_id_by_mid(
            message_id, str(group_id), timestamp=timestamp)
    except Exception as exc:  # noqa: BLE001 - 查不到归档只影响缓存优先
        logger.warning(f"复读消息归档定位失败: {type(exc).__name__}")
        record_id = -1
    try:
        archived = await _archived_repeat_images(record_id)
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"复读原图缓存查询失败: {type(exc).__name__}")
        archived = []
    rebuilt = Message()
    dropped = 0
    image_index = 0
    for seg in message:
        if getattr(seg, "type", None) != "image":
            rebuilt.append(seg)
            continue
        data = getattr(seg, "data", None) or {}
        slot = archived[image_index] if image_index < len(archived) else None
        image_index += 1
        if not _needs_repeat_image_rebuild(data):
            rebuilt.append(seg)
            continue
        content = slot
        if not content:
            try:
                content = await get_image(
                    str(data.get("file") or data.get("path") or ""),
                    str(data.get("url") or ""), bot=bot)
            except Exception as exc:  # noqa: BLE001 - 拿不到就跳过，绝不阻断复读
                logger.warning(f"复读图片 OneBot 回传失败: {type(exc).__name__}: {exc}")
                content = None
        if not content:
            dropped += 1
            logger.warning("复读图片既无本地原图缓存也无入站字节，已跳过该图")
            continue
        rebuilt.append(MessageSegment.image(content))
    if dropped:
        logger.info(f"复读消息重建完成: 保留 {len(rebuilt)} 段，跳过 {dropped} 张不可用图片")
    return rebuilt, dropped


def _image_payload(data) -> dict | None:
    """把 OneBot 图片段 data 归一成 file/url/sub_type/summary。"""
    if not isinstance(data, dict):
        return None
    file = data.get("file") or data.get("path") or ""
    url = data.get("url") or ""
    if not file and not url:
        return None
    sub_type = data.get("sub_type", data.get("subType", data.get("subtype", "")))
    return {
        "file": str(file),
        "url": str(url),
        "sub_type": sub_type if sub_type is not None else "",
        "summary": str(data.get("summary") or ""),
    }


def _parse_cq_image(text: str) -> dict | None:
    body = str(text or "").strip()
    prefix = "[CQ:image,"
    if not body.startswith(prefix) or not body.endswith("]"):
        return None
    data = {}
    for part in body[len(prefix):-1].split(","):
        key, sep, value = part.partition("=")
        if sep:
            data[key.strip()] = html.unescape(value)
    return _image_payload(data)


def _quoted_image_segments(quoted) -> list[dict]:
    """兼容真实 OneBot 的 dict / MessageSegment / CQ 串三种返回形态。"""
    if quoted is None:
        return []
    if isinstance(quoted, dict):
        payload = quoted
        if isinstance(payload.get("data"), dict):
            payload = payload["data"]
        if "message" in payload:
            items = payload.get("message")
        elif "messages" in payload:
            items = payload.get("messages")
        elif payload.get("type"):
            items = [payload]
        else:
            return []
        if isinstance(items, str) or isinstance(items, dict):
            items = [items]
        if not isinstance(items, (list, tuple)):
            return []
        segments = list(items)
    elif isinstance(quoted, str):
        segments = [quoted]
    else:
        try:
            segments = list(quoted)
        except TypeError:
            return []

    images = []
    for seg in segments:
        if isinstance(seg, str):
            image = _parse_cq_image(seg)
        elif isinstance(seg, dict):
            if str(seg.get("type", "")).lower() != "image":
                continue
            image = _image_payload(seg.get("data"))
        else:
            if getattr(seg, "type", None) != "image":
                continue
            image = _image_payload(getattr(seg, "data", None))
        if image:
            images.append(image)
    return images


async def repair_reply_image(bot: Bot, group_id: str, reply_mid: int,
                             target_id: int | None = None) -> None:
    """引用历史图时回查 llbot 原图，就地修复当年缺 rkey 导致的 error 归档。"""
    try:
        if target_id is None:
            target_id = await db.get_id_by_mid(reply_mid, group_id)
        if target_id <= 0:
            return
        data = await db.get_groupmsg_data(target_id)
        if not data:
            return
        msglist = msgpack.loads(data)
        bad = [i for i, seg in enumerate(msglist)
               if seg and seg[0] == "imagev2" and str(seg[1]).startswith("error")]
        if not bad:
            return
        quoted = await bot.get_msg(message_id=reply_mid)
        images = _quoted_image_segments(quoted)
        if not images:
            logger.warning(f"引用消息未解析到图片 mid={reply_mid} shape={type(quoted).__name__}")
            return
        changed = False
        for slot, image in zip(bad, images):
            try:
                content = await get_image(image["file"], image["url"], bot=bot)
                filehash = await asyncio.to_thread(media_cache().put, content)
                await db.touch_img_cache(filehash)
                msglist[slot] = ["imagev2", filehash, image["sub_type"], image["summary"]]
                changed = True
            except Exception as exc:  # noqa: BLE001 - keep the rest of the record intact
                logger.warning(f"回填引用图片失败 record={target_id}: {type(exc).__name__}: {exc}")
        if changed:
            await db.update_groupmsg_data(target_id, msgpack.dumps(msglist))
            await chat_history_db.index_group_message(target_id, rebuild_tail=False)
            logger.info(f"已回填引用消息图片 record={target_id} count={len(bad)}")
    except Exception as exc:  # noqa: BLE001 - never block the inbound message
        logger.warning(f"修复引用图片归档失败 mid={reply_mid}: {type(exc).__name__}: {exc}")

def _lookup_timeout() -> float:
    """OneBot member lookup timeout; a cross-ocean RTT needs headroom over 2s."""
    raw = os.getenv("CS_ONEBOT_LOOKUP_TIMEOUT", "").strip()
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return 4.0
    if math.isnan(value):
        return 4.0
    return min(10.0, max(1.0, value))


async def _at_names(bot: Bot, group_id: str, uids: set[str]) -> dict[str, str | None]:
    """Capture group display names now; a later lookup is not historical data."""
    async def lookup(uid: str):
        try:
            info = await asyncio.wait_for(bot.get_group_member_info(
                group_id=int(group_id), user_id=int(uid), no_cache=True), timeout=_lookup_timeout())
            return at_display_name(info.get("card") or info.get("nickname"))
        except Exception:
            return None

    targets=sorted(uids)[:16]
    values=await asyncio.gather(*(lookup(uid) for uid in targets))
    return dict(zip(targets,values))


async def snapshot_outgoing_ats(bot: Bot, group_id: str, payload: list[dict]) -> None:
    """Freeze names before send, so a delayed outbox drain cannot invent them."""
    def at_items(items):
        for item in items:
            if item.get("type")=="at":
                yield item
            elif item.get("type")=="node":
                yield from at_items(item.get("data",{}).get("content",[]))

    mentions=list(at_items(payload))
    uids={str(item.get("data",{}).get("qq","")) for item in mentions}
    names=await _at_names(bot,group_id,{uid for uid in uids if uid.isdecimal()})
    for item in mentions:
        item["data"]["_csbot_at_name"] = names.get(str(item["data"].get("qq")))


async def insert_message(bot: Bot, mid: int, sid: str, timestamp: int, message: Message, *, strict_index: bool = False) -> str:
    # A platform echo must not re-download images already archived semantically.
    existing = await db.get_id_by_mid(mid, sid.split('_')[1], timestamp=timestamp, sid=sid)
    if existing > 0:
        await chat_history_db.index_group_message(existing)
        return hashlib.sha256(str(existing).encode()).hexdigest()
    msglist = []
    mhs: str | None = None
    at_names={}
    if not strict_index:
        at_names=await _at_names(bot,sid.split('_')[1],{
            str(seg.data.get("qq","")) for seg in message
            if seg.type=="at" and str(seg.data.get("qq","")).isdecimal()})
    for seg in message:
        if seg.type == "text":
            msglist.append(["text", seg.data["text"]])
        elif seg.type == "reply":
            reply_mid = int(seg.data["id"])
            reply_group_id = sid.split("_")[1]
            reply_record_id = await db.get_id_by_mid(reply_mid, reply_group_id)
            msglist.append(["reply", reply_record_id, reply_mid])
            if not strict_index and reply_record_id > 0:
                await repair_reply_image(bot, reply_group_id, reply_mid, target_id=reply_record_id)
        elif seg.type == "at":
            uid=str(seg.data["qq"])
            name=(at_display_name(seg.data.get("_csbot_at_name")) if strict_index
                  else at_names.get(uid))
            msglist.append(["atv2", uid, name])
        elif seg.type == "face":
            msglist.append(["face", seg.data["id"]])
        elif seg.type == "image_meta" and strict_index:
            from ai_runtime.image_archive import validate_metadata
            msglist.append(["image_meta", validate_metadata(seg.data)])
        elif seg.type == "image":
            # print(seg.data)
            try:
                content = await get_image(str(seg.data.get("file", "")), str(seg.data.get("url", "")), bot=bot)
                filehash = await asyncio.to_thread(media_cache().put, content)
                await db.touch_img_cache(filehash)
            except Exception as e:
                if strict_index:
                    raise
                logger.error(f"图片处理失败: {e}")
                filehash = "error" + random.randbytes(32).hex()

            msglist.append(["imagev2", filehash, seg.data.get("sub_type", ""), seg.data.get("summary", "")])
        elif seg.type == "forward":
            # 合并转发只保存可再次打开的 forward_id，不落任何临时直链。
            forward_id = str(seg.data.get("id") or seg.data.get("res_id") or "").strip()[:256]
            msglist.append(["forwardv2", forward_id])
            mhs = random.randbytes(32).hex()
        elif seg.type == "file":
            # 群文件只保存定位元数据；下载链接带短期签名，绝不入库。
            raw_size = seg.data.get("file_size", seg.data.get("size", 0))
            try:
                file_size = max(0, int(raw_size or 0))
            except (TypeError, ValueError):
                file_size = 0
            file_meta = {
                "file_id": str(seg.data.get("file_id") or "").strip()[:512],
                "file_name": str(seg.data.get("file") or seg.data.get("name") or "").strip()[:255],
                "file_size": file_size,
                "busid": seg.data.get("busid"),
            }
            msglist.append(["filev2", file_meta])
            mhs = random.randbytes(32).hex()
        else:
            msglist.append([seg.type, ])
            mhs = random.randbytes(32).hex()
    record_id = await db.insert_groupmsg(
        mid, sid, timestamp,
        msgpack.dumps(msglist)
    )
    try:
        await chat_history_db.index_group_message(record_id)
    except Exception as e:
        if strict_index:
            raise
        logger.warning(f"index chat message {record_id} failed: {e}")
    if mhs is not None:
        return mhs
    # Fudu compares message content, not member display-name snapshots.
    content_segments=[["at",seg[1]] if seg[0]=="atv2" else seg for seg in msglist]
    return hashlib.sha256(msgpack.dumps(content_segments)).hexdigest()

FuduType = Callable[[Bot, GroupMessageEvent, str], Awaitable[None]]

class MyDecorator:
    def __init__(self):
        self.registered_funcs: list[FuduType] = []

    def handle(self) -> Callable[[FuduType], FuduType]:
        def decorator(func: FuduType) -> FuduType:
            self.registered_funcs.append(func)
            return func
        return decorator

    async def run(self, bot: Bot, message: GroupMessageEvent, mhs: str) -> None:
        for func in self.registered_funcs:
            await func(bot, message, mhs)

myallmsg = MyDecorator()

def seed_member_hint(message: GroupMessageEvent) -> None:
    """P1-3：把进站 event.sender 的显示名交给 ai_runtime 成员快照（只补名字，不补权限）。"""
    try:
        from ai_runtime.group import remember_sender_hint
        sender = getattr(message, "sender", None)
        remember_sender_hint(
            getattr(message, "group_id", ""),
            getattr(message, "user_id", ""),
            getattr(sender, "nickname", "") or "",
            getattr(sender, "card", "") or "",
        )
    except Exception:
        logger.debug("进站 event.sender 名字快照登记失败，已忽略")


@allmsg.handle()
async def allmsg_function(bot: Bot, message: GroupMessageEvent) -> None:
    assert(message.get_session_id().startswith("group"))
    is_bot = message.get_user_id() == str(bot.self_id)
    if is_bot:
        # The durable send wrapper is authoritative even if echo beats send ACK.
        # Draining retries indexing only; it never resends a platform message.
        from .outgoing import drain
        await drain(bot)
        return
    if not is_bot:
        await db.touch_group_member(str(message.group_id), message.get_user_id())
        seed_member_hint(message)
    mhs = await insert_message(
        bot,
        message.message_id,
        message.get_session_id(),
        message.time,
        message.original_message
    )
    if not is_bot:
        await myallmsg.run(bot, message, mhs)


@get_driver().on_startup
async def reconcile_image_cache():
    result = await asyncio.to_thread(media_cache().reconcile)
    logger.info(f"original image cache: {result}")
    registered=json.loads(await local_storage.get("img_cache_dict","{}"))
    remaining=await asyncio.to_thread(media_cache().migrate_downloads,cache_dir,registered)
    await local_storage.set("img_cache_dict",json.dumps(remaining))
    if remaining: logger.warning(f"legacy image cache requires review: {len(remaining)} files retained")


require("nonebot_plugin_apscheduler")
from .member_info_cache import install as install_member_info_cache
from .group_info_cache import install as install_group_info_cache
from .outgoing import install as install_outgoing_archive
from .inbound_image_repair import install as install_inbound_image_repair
install_member_info_cache()
install_group_info_cache()
install_outgoing_archive()
install_inbound_image_repair()

@talk_trend.handle()
async def talk_trend_function(event: GroupMessageEvent, args: Message = CommandArg()):
    target_uids: list[str] = []
    for seg in args:
        if seg.type == "at":
            uid = str(seg.data["qq"])
            if uid not in target_uids:
                target_uids.append(uid)
    if len(target_uids) == 0:
        target_uids.append(event.get_user_id())

    display_names: dict[str, str] = {}
    for uid in target_uids:
        display_names[uid] = await getcard(event.bot, str(event.group_id), uid)

    uid_histories: list[tuple[str, list[tuple[date, int]]]] = []
    for target_uid in target_uids:
        history = await db.get_user_daily_msg_count(str(event.group_id), target_uid, 30)
        uid_histories.append((target_uid, history))

    fig, ax = plt.subplots(figsize=(11, 5.5))
    try:
        for target_uid, history in uid_histories:
            xs = [day for day, _ in history]
            ys = [count for _, count in history]
            ax.plot(xs, ys, marker="o", linewidth=1.8, markersize=3.5, label=display_names[target_uid])

        if len(target_uids) == 1:
            ax.set_title(f"用户 {display_names[target_uids[0]]} 最近30天发言条数")
        else:
            ax.set_title("多用户最近30天发言条数")
        ax.set_xlabel("日期")
        ax.set_ylabel("发言条数")
        ax.grid(True, linestyle="--", alpha=0.4)
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%m-%d"))
        if len(target_uids) > 1:
            ax.legend(title="用户")
        fig.autofmt_xdate()
        fig.tight_layout()

        buffer = BytesIO()
        fig.savefig(buffer, format="png", dpi=160)
        buffer.seek(0)
        image = buffer.getvalue()
    finally:
        plt.close(fig)

    from ai_runtime.image_archive import snapshot_image
    image = snapshot_image(image, '最近30天发言统计', {'series': [
        {'qq': uid, 'nickname': display_names[uid], 'daily_counts': [[day.isoformat(), count] for day, count in history]}
        for uid, history in uid_histories]})
    await talk_trend.finish(image_segment(image))

@report.handle()
async def report_function(bot: Bot, message: GroupMessageEvent) -> None:
    sid = message.get_session_id()
    assert(sid.startswith("group"))
    gid = sid.split('_')[1]
    myid = (await bot.get_login_info())['user_id']
    attocnt: defaultdict[int, int] = defaultdict(int)
    atfromcnt: defaultdict[int, int] = defaultdict(int)
    atpaircnt: defaultdict[tuple[int, int], int] = defaultdict(int)
    msgdict = await db.get_all_msg(gid)
    # print(len(msgdict))
    for sid, _, msg in msgdict.values():
        atset = set()
        atall = False
        for seg in msg:
            if seg[0] in ("at", "atv2"):
                if seg[1] == "all":
                    atall = True
                else:
                    atset.add(int(seg[1]))
        uid = int(sid.split('_')[2])
        for toid in atset:
            attocnt[toid] += 1
            atpaircnt[(uid, toid)] += 1
        if len(atset) or atall:
            atfromcnt[uid] += 1
    result = Message()

    maxatfrom = sorted(atfromcnt.items(), key=lambda x: x[1])[-1]
    result += "最多 at 次数：" 
    result += await getcard(bot, gid, str(maxatfrom[0]))
    result += f" {maxatfrom[1]}次\n"

    maxatto = sorted(attocnt.items(), key=lambda x: x[1])[-1]
    result += "最多被 at 次数：" 
    result += await getcard(bot, gid, str(maxatto[0]))
    result += f" {maxatto[1]}次\n"

    maxatpair = sorted(atpaircnt.items(), key=lambda x: x[1])[-1]
    result += "最多 at 对次数：" 
    result += await getcard(bot, gid, str(maxatpair[0][0]))
    result += " -> "
    result += await getcard(bot, gid, str(maxatpair[0][1]))
    result += f" {maxatpair[1]}次\n"
    
    await report.send(result)

    lastattime: dict[int, int] = {}
    waittime: dict[int, list[int]] = {}
    for sid, tm, msg in msgdict.values():
        uid = int(sid.split('_')[2])
        if uid in lastattime:
            if uid not in waittime:
                waittime[uid] = [0, 0]
            waittime[uid][0] += min(600, tm - lastattime[uid])
            waittime[uid][1] += 1
            del lastattime[uid]
        atset = set()
        for seg in msg:
            if seg[0] in ("at", "atv2") and seg[1] != "all" and int(seg[1]) != uid:
                atset.add(int(seg[1]))
        for toid in atset:
            if toid not in lastattime:
                lastattime[toid] = tm
            elif tm - lastattime[toid] >= 600:
                if toid not in waittime:
                    waittime[toid] = [0, 0]
                waittime[toid][0] += 600
                waittime[toid][1] += 1
                lastattime[toid] = tm
    for uid in lastattime:
        if uid not in waittime:
            waittime[uid] = [0, 0]
        waittime[uid][0] += min(600, int(time.time()) - lastattime[uid])
        waittime[uid][1] += 1
    result = Message("平均at回复时间")
    waittime_list = sorted(waittime.items(), key=lambda x: x[1][0] / x[1][1], reverse=True)
    for data in waittime_list:
        if data[0] != myid:
            result += "\n"
            result += await getcard(bot, gid, str(data[0]))
            result += f" {data[1][0]}/{data[1][1]}={data[1][0]/data[1][1]:.0f}"
    await send_or_forward_group_text(
        bot, gid, str(result), title="群聊 @ 回复耗时统计", node_nickname="群聊统计")

def extra_plain_text(msg):
    result = ""
    for seg in msg:
        if seg[0] == "text":
            result += seg[1]
    return result
