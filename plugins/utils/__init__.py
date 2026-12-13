from nonebot import get_plugin_config
from nonebot import get_driver
from nonebot.adapters import Bot
from nonebot import logger
from nonebot import require

from typing import overload
from collections.abc import Iterator
import base64
import contextlib
from io import BytesIO
import tempfile
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker
import datetime
import time
import aiohttp
import os
from PIL import Image
from ai_runtime.screenshot_browser import screenshot_browser
import asyncio
from pathlib import Path
from alembic.runtime.migration import MigrationContext
from alembic.autogenerate import compare_metadata
from nonebot.adapters.onebot.v11 import MessageSegment

from nonebot.plugin import PluginMetadata

require("models")
from ..models import StorageItem, Base

from .config import Config



__plugin_meta__ = PluginMetadata(
    name="utils",
    description="",
    usage="",
    config=Config,
)

config = get_plugin_config(Config)

logger.info("开始加载基本组件...")

img_dir = Path("imgs")
img_dir.mkdir(exist_ok=True)

avatar_dir = img_dir / "avatar"
avatar_dir.mkdir(exist_ok=True)

goods_dir = img_dir / "goodsimg"
goods_dir.mkdir(exist_ok=True)

driver = get_driver()

def get_today_start_timestamp(refreshtime = 0):
    today = datetime.date.today()
    today_start = datetime.datetime.combine(today, datetime.time.min)
    timestamp = int(time.mktime(today_start.timetuple()))
    now = time.time()
    if now - timestamp < refreshtime:
        timestamp = timestamp - 86400 + refreshtime
    else:
        timestamp = timestamp + refreshtime
    return timestamp

def output(val, format):
    if format.startswith("d"):
        return f"{val: .{int(format[1:])}f}"
    elif format.startswith("p"):
        return f"{val * 100: .{int(format[1:])}f}%"



def _database_pool_options() -> dict:
    """Optional QueuePool sizing for low-memory hosts (defaults unchanged).

    Only ``CS_DB_POOL_SIZE`` (>= 1) and ``CS_DB_MAX_OVERFLOW`` (>= 0) are read;
    when unset or invalid SQLAlchemy keeps its own defaults.
    """
    options = {}
    for name, minimum in (("CS_DB_POOL_SIZE", 1), ("CS_DB_MAX_OVERFLOW", 0)):
        raw = os.getenv(name)
        if raw is None:
            continue
        try:
            value = int(str(raw).strip())
        except (TypeError, ValueError):
            continue
        if value >= minimum:
            options["pool_size" if name == "CS_DB_POOL_SIZE" else "max_overflow"] = value
    return options


engine = create_async_engine(
    config.cs_database,
    pool_pre_ping=True,
    pool_recycle=3600,
    **_database_pool_options(),
)
async_session_factory = async_sessionmaker(engine, expire_on_commit=False)

class LocalStorage:
    async def set(self, key: str, val: str) -> None:
        async with async_session_factory() as session:
            async with session.begin():
                new_item = StorageItem(key=key, val=val)
                await session.merge(new_item)

    @overload
    async def get(self, key: str) -> str | None: ...

    @overload
    async def get(self, key: str, default: str) -> str: ...

    @overload
    async def get(self, key: str, default: None) -> str | None: ...

    async def get(self, key: str, default: str | None = None) -> str | None:
        async with async_session_factory() as session:
            item = await session.get(StorageItem, key)
            return item.val if item else default

session = None
local_storage = LocalStorage()

@driver.on_startup
async def init_session():
    global session
    session = aiohttp.ClientSession()

    if os.getenv("CS_SKIP_SCHEMA_CHECK") == "1":
        logger.info("skip database schema check")
        return

    logger.info("正在检查数据库结构与模型定义是否一致...")
    
    # 定义同步检查函数
    def check_diff(connection):
        # 配置迁移上下文
        opts = {
            'compare_type': True,  # 检查字段类型改变
            'compare_server_default': True, # 检查默认值改变
        }
        mc = MigrationContext.configure(connection, opts=opts)
        
        # 执行对比：返回差异列表
        diff = compare_metadata(mc, Base.metadata)
        return diff


    async with engine.connect() as conn:
        # 运行同步对比逻辑
        diff = await conn.run_sync(check_diff)

    if diff:
        logger.warning("!!! 检测到数据库结构变更 !!!")
        raise RuntimeError("数据库结构与代码模型不一致，已停止启动！")
    else:
        logger.success("数据库结构一致，继续启动。")

def get_session() -> aiohttp.ClientSession:
    global session
    assert session is not None, "Session 未初始化完成"
    return session



def path_to_file_url(path: str | Path) -> str:
    """Return a canonical ``file://`` URI for a local path.

    On Windows the old string concatenation produced ``file://C:\\...`` which no
    browser accepts; ``Path.as_uri()`` yields ``file:///C:/...``.
    """
    return Path(path).resolve().as_uri()


@contextlib.contextmanager
def temp_html_file(
    html: str, *, suffix: str = ".html", encoding: str = "utf-8",
) -> Iterator[Path]:
    """把 HTML 写进一个浏览器可读的临时文件，退出时一定删除。

    Windows 的 ``tempfile.NamedTemporaryFile`` 在 ``with`` 块内持有独占删除句柄，
    外部进程（Chromium/pyppeteer）读取 ``file:///.../tmp*.html`` 会被系统拒绝，
    直接抛 ``pyppeteer.errors.PageError: net::ERR_FAILED``。这里改用
    ``delete=False`` 写完后立刻 ``close()`` 释放共享锁，再交由调用方截图，最后在
    ``finally`` 中 ``unlink`` 兜底，正常退出与异常退出都不会残留临时文件。
    """
    handle = tempfile.NamedTemporaryFile(
        mode="w", encoding=encoding, suffix=suffix, delete=False,
    )
    path = Path(handle.name)
    try:
        try:
            handle.write(html)
            handle.flush()
        finally:
            # 必须在外层进程读取前关闭：Windows 上句柄不关，浏览器就打不开。
            handle.close()
        yield path
    finally:
        handle.close()
        try:
            path.unlink(missing_ok=True)
        except OSError as exc:  # 删除失败不能掩盖截图本身的异常
            logger.warning(f"临时 HTML 清理失败: {path}, {type(exc).__name__}: {exc}")


async def screenshot_html_content_to_png(html: str, width: int, height: int, **kwargs):
    """把 HTML 字符串直接渲染成 PNG（内部走 ``temp_html_file`` 安全临时文件）。

    其余关键字参数（``archive_title`` / ``archive_source`` / ``archive_snapshot``
    等）原样透传给 ``screenshot_html_to_png``，返回值语义完全一致。
    """
    with temp_html_file(html) as html_path:
        return await screenshot_html_to_png(path_to_file_url(html_path), width, height, **kwargs)


# 完美/CDN 头像对无 Referer、无 UA 的请求会返回 403 HTML，导致 Pillow 无法识别。
AVATAR_REQUEST_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Referer": "https://www.wmpvp.com/",
    "Accept": "image/avif,image/webp,image/apng,image/png,image/jpeg,*/*;q=0.8",
}

# 同一 SteamID 的并发补图只下载一次，避免 /查看数据 连续触发重复请求。
_avatar_locks: dict[str, asyncio.Lock] = {}
# 失败冷却：死链/被墙的头像不在每次渲染时重试，避免每次 /查看数据 都等满超时。
AVATAR_RETRY_COOLDOWN = 600.0
_avatar_failed_at: dict[str, float] = {}


async def download_avatar(steamid: str, url: str | None, *, timeout: float = 15.0) -> bool:
    """下载并缓存头像到 imgs/avatar/{steamid}.png；失败返回 False 且不留下残缺文件。"""
    if not steamid or not url:
        return False
    target = avatar_dir / f"{steamid}.png"
    temp = avatar_dir / f".{steamid}.png.tmp"
    try:
        async with asyncio.timeout(timeout):
            async with get_session().get(url, headers=AVATAR_REQUEST_HEADERS) as resp:
                if resp.status != 200:
                    raise RuntimeError(
                        f"HTTP {resp.status} ({resp.headers.get('Content-Type', 'unknown')})"
                    )
                payload = await resp.read()
        image = Image.open(BytesIO(payload))
        image.load()  # 强制解码，HTML/截断内容在这里直接失败，而不是等到渲染
        image.resize((128, 128), Image.Resampling.LANCZOS).save(temp, "PNG")
        os.replace(temp, target)
        return True
    except Exception as exc:
        logger.warning(f"头像下载失败，跳过头像保存: {steamid}, {type(exc).__name__}: {exc}")
        try:
            temp.unlink(missing_ok=True)
        except OSError:
            pass
        return False


async def ensure_avatar(
    steamid: str, url: str | None, *, timeout: float = 10.0, force: bool = False,
) -> bool:
    """本地已有头像时直接返回 True，缺失时才下载（修复历史缓存缺口）。

    ``force=True`` 用于头像链接已变更：即使本地存在旧图也要覆盖重下。
    """
    if not steamid or not url:
        return False
    if not force and (avatar_dir / f"{steamid}.png").exists():
        return True
    if not force:
        failed_at = _avatar_failed_at.get(steamid)
        if failed_at is not None and time.monotonic() - failed_at < AVATAR_RETRY_COOLDOWN:
            return False
    lock = _avatar_locks.setdefault(steamid, asyncio.Lock())
    try:
        async with lock:
            if not force and (avatar_dir / f"{steamid}.png").exists():
                return True
            ok = await download_avatar(steamid, url, timeout=timeout)
        if ok:
            _avatar_failed_at.pop(steamid, None)
        else:
            if len(_avatar_failed_at) > 4096:
                _avatar_failed_at.clear()
            _avatar_failed_at[steamid] = time.monotonic()
        return ok
    finally:
        if not lock.locked():
            _avatar_locks.pop(steamid, None)


def local_record_segment(path: str | Path) -> MessageSegment:
    data = Path(path).read_bytes()
    encoded = base64.b64encode(data).decode("ascii")
    return MessageSegment.record(f"base64://{encoded}")

async def screenshot_html_to_png(url: str, width: int, height: int, *, archive_title="数据卡片", archive_source=None, archive_snapshot=None):
    return await screenshot_browser.run(
        lambda page: _render_html_page(page, url, width, height, archive_title, archive_source, archive_snapshot)
    )


async def _render_html_page(page, url, width, height, archive_title, archive_source, archive_snapshot):
    await page.setViewport({'width': width, 'height': height})
    await page.goto(url)
    await asyncio.sleep(1)
    from ai_runtime.image_archive import snapshot_image
    content = await page.screenshot()
    image = snapshot_image(content, archive_title, archive_snapshot, source=archive_source) if archive_snapshot is not None else bytes(content)
    return image

async def getcard(bot: Bot, gid: str, uid: str):
    try:
        info = await bot.get_group_member_info(group_id=gid, user_id=uid, no_cache=False)
        if info["card"]:
            return info["card"]
        return info["nickname"]
    except:
        try:
            info = await bot.get_stranger_info(user_id=uid, no_cache=False)
            return info["nickname"]
        except:
            return uid
