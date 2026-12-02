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
import asyncio
import base64
import math
import os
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

async def get_image(file: str, url: str) -> bytes:
    limit = 32 * 1024**2
    if file.startswith("base64://"):
        if len(file) > limit * 4 // 3 + 32:
            raise ValueError("image exceeds download limit")
        return base64.b64decode(file[9:], validate=True)
    target = url or (file if file.startswith(("https://", "http://")) else "")
    if not target:
        raise ValueError("image has no accessible bytes or URL")
    # Do not retain a second, unbounded copy in imgs/cache.
    async with get_session().get(target) as res:
        res.raise_for_status()
        content = bytearray()
        async for chunk in res.content.iter_chunked(65536):
            content.extend(chunk)
            if len(content) > limit:
                raise ValueError("image exceeds download limit")
        return bytes(content)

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
            msglist.append(["reply", await db.get_id_by_mid(reply_mid, sid.split("_")[1]), reply_mid])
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
                content = await get_image(str(seg.data.get("file", "")), str(seg.data.get("url", "")))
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
from .outgoing import install as install_outgoing_archive
install_outgoing_archive()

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
