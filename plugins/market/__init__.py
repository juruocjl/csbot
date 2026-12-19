from ai_runtime.image_archive import image_segment
from nonebot import get_plugin_config
from nonebot.plugin import PluginMetadata
from nonebot.adapters.onebot.v11 import Message, MessageEvent, MessageSegment
from nonebot.permission import SUPERUSER
from nonebot.params import CommandArg
from nonebot import on_command
from nonebot import get_bot
from nonebot import get_driver
from nonebot import require
from nonebot import logger

import json
import time
import asyncio
import os
from pathlib import Path

from .config import Config

scheduler = require("nonebot_plugin_apscheduler").scheduler

require("utils")
from ..utils import goods_dir
from ..utils import async_session_factory
from ..utils import get_session, path_to_file_url, screenshot_html_content_to_png

require("models")
from ..models import GoodsInfo, MemberGoods

from sqlalchemy import select

__plugin_meta__ = PluginMetadata(
    name="market",
    description="",
    usage="",
    config=Config,
)

config = get_plugin_config(Config)



headers = {'ApiToken': config.csqaq_api, 'Content-Type': 'application/json'}

driver = get_driver()

CSQAQ_API_BASE = "https://api.csqaq.com"
CSQAQ_BIND_LOCAL_IP_URL = CSQAQ_API_BASE + "/api/v1/sys/bind_local_ip"
# api.csqaq.com 的 Nginx 侧限制 1 QPS：业务请求与 bind_local_ip 共用同一出口，
# 因此所有请求（含 429 重试）统一走 _throttle_csqaq()，保证相邻请求起始间隔不小于该值。
CSQAQ_MIN_REQUEST_INTERVAL = 1.2
# 命中 HTTP 429 后的退避时间与最大重试次数（不含首次请求），避免无限重试。
CSQAQ_429_BACKOFF = 1.2
CSQAQ_429_MAX_RETRIES = 1
# 自动重绑最短冷却：上游连续报“IP不符”或并发请求时不反复刷 bind_local_ip。
CSQAQ_REBIND_COOLDOWN = 30.0
# AI 通用查询工具的请求边界：流式读取后按字节截断，避免超大 JSON 撑爆上下文。
CSQAQ_API_TIMEOUT = 8.0
CSQAQ_API_MAX_RESPONSE_BYTES = 256 * 1024
# 仅记录“自动重绑”的最近一次时间；启动阶段的强制绑定不占用冷却。
_last_auto_bind_at: float | None = None
_bind_lock = asyncio.Lock()
# 全局限流状态：所有对 api.csqaq.com 的请求共享最近一次请求的起始时间。
_last_csqaq_request_at: float | None = None
_csqaq_throttle_lock = asyncio.Lock()


def _is_csqaq_ip_mismatch(payload: object) -> bool:
    """识别 csqaq“当前环境IP与账户所绑定的IP不符”类错误。"""
    if not isinstance(payload, dict) or payload.get("code") == 200:
        return False
    msg = str(payload.get("msg") or payload.get("message") or "")
    compact = msg.replace(" ", "").lower()
    if not compact:
        return False
    return "ip不符" in compact or ("ip" in compact and ("绑定" in msg or "不符" in msg))


def _csqaq_redact_text(value: object) -> str:
    """去掉文本中的 ApiToken 明文；只替换当前配置值，不改写正常业务字段。"""
    text = str(value)
    try:
        token = str(config.csqaq_api or "")
    except Exception:
        token = ""
    if token:
        text = text.replace(token, "[REDACTED]")
    return text


def _csqaq_redact(value):
    """递归脱敏响应，保证工具返回值、异常文案和日志都不回显 ApiToken。"""
    if isinstance(value, str):
        return _csqaq_redact_text(value)
    if isinstance(value, dict):
        return {
            _csqaq_redact_text(key): _csqaq_redact(item)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_csqaq_redact(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_csqaq_redact(item) for item in value)
    return value


def _validate_csqaq_api_path(path: object) -> str:
    """只允许 api.csqaq.com 下的 /api/ 相对路径，挡住串站和请求行注入。"""
    if not isinstance(path, str) or not path.startswith("/api/"):
        raise ValueError("path 必须是以 /api/ 开头的相对路径，例如 /api/v1/info/good")
    if ".." in path or "://" in path or "@" in path:
        raise ValueError("path 不能包含 ..、:// 或 @")
    lowered = path.lower()
    if (
        any(ord(char) < 32 or ord(char) == 127 for char in path)
        or "%0d" in lowered
        or "%0a" in lowered
    ):
        raise ValueError("path 不能包含控制字符或 CR/LF")
    return path


def _normalize_csqaq_api_method(method: object) -> str:
    value = str(method or "GET").strip().upper()
    if value not in {"GET", "POST"}:
        raise ValueError("method 只支持 GET 或 POST")
    return value


async def _read_csqaq_text(response, limit: int) -> tuple[str, bool]:
    """流式读取响应，最多保留 ``limit`` 字节；超出时停止并标记截断。"""
    chunks: list[bytes] = []
    size = 0
    truncated = False
    async for chunk in response.content.iter_chunked(16384):
        if not chunk:
            continue
        room = limit - size
        if room <= 0:
            truncated = True
            break
        if len(chunk) > room:
            chunks.append(chunk[:room])
            size += room
            truncated = True
            break
        chunks.append(chunk)
        size += len(chunk)
    return b"".join(chunks).decode("utf-8", errors="replace"), truncated


async def _throttle_csqaq() -> None:
    """保证 api.csqaq.com 相邻请求起始间隔不小于 ``CSQAQ_MIN_REQUEST_INTERVAL``。

    Nginx 侧对同一出口限制 1 QPS，业务请求、bind_local_ip 与 429 重试必须共用
    同一节流状态，否则 401 之后立即重绑会直接撞 429。
    """
    global _last_csqaq_request_at
    async with _csqaq_throttle_lock:
        if _last_csqaq_request_at is not None:
            wait = CSQAQ_MIN_REQUEST_INTERVAL - (
                time.monotonic() - _last_csqaq_request_at
            )
            if wait > 0:
                await asyncio.sleep(wait)
        _last_csqaq_request_at = time.monotonic()


def _decode_csqaq_body(status: int, raw: str) -> tuple[dict, bool]:
    """安全解析响应体，返回 ``(载荷, 是否为合法 JSON 对象)``。

    HTML（429/502 等）或空体不再让 ``res.json()`` 抛 ``JSONDecodeError``，
    而是返回带 HTTP 状态码的可观测载荷，由调用方记录清晰日志。
    """
    text = (raw or "").strip()
    if text:
        try:
            payload = json.loads(text)
        except (TypeError, ValueError):
            payload = None
        else:
            if isinstance(payload, dict):
                return payload, True
            return {
                "code": status,
                "msg": f"HTTP {status} 响应不是 JSON 对象: {text[:200]}",
            }, False
        return {
            "code": status,
            "msg": f"HTTP {status} 非 JSON 响应: {text[:200]}",
        }, False
    return {"code": status, "msg": f"HTTP {status} 空响应"}, False


async def _csqaq_send_once(
    method: str, url: str, *, max_response_bytes: int | None = None, **kwargs
) -> tuple[int, dict, bool]:
    """单次调用 api.csqaq.com（已节流），返回 (HTTP 状态码, 载荷, 是否合法 JSON)。"""
    await _throttle_csqaq()
    async with get_session().request(method, url, headers=headers, **kwargs) as res:
        status = res.status
        if max_response_bytes is None:
            raw = await res.text()
            truncated = False
        else:
            raw, truncated = await _read_csqaq_text(res, max_response_bytes)
    # 上游异常文案可能回显请求头；在解析/日志/返回之前先做一次文本脱敏。
    payload, parsed = _decode_csqaq_body(status, _csqaq_redact_text(raw))
    payload = _csqaq_redact(payload)
    if truncated:
        payload = dict(payload)
        payload["truncated"] = True
        if not parsed:
            payload["msg"] = (
                f"CSQAQ 响应超过 {max_response_bytes} 字节上限，已截断；"
                "请缩小查询范围，或改用 execute_python 分批/过滤后处理。"
            )
            payload["code"] = status
    return status, payload, parsed


async def _csqaq_send(method: str, url: str, **kwargs) -> tuple[int, dict]:
    """调用 api.csqaq.com，429 时退避后有限重试，并安全处理非 JSON 响应。"""
    max_attempts = CSQAQ_429_MAX_RETRIES + 1
    for attempt in range(1, max_attempts + 1):
        status, payload, parsed = await _csqaq_send_once(method, url, **kwargs)
        if status == 429 and attempt < max_attempts:
            logger.warning(
                f"csqaq 触发 429 限流(HTTP {status})，{CSQAQ_429_BACKOFF:.1f}s 后重试 "
                f"{attempt}/{CSQAQ_429_MAX_RETRIES}: {method} {url}"
            )
            await asyncio.sleep(CSQAQ_429_BACKOFF)
            continue
        if not parsed:
            logger.error(
                f"csqaq 响应无法解析为 JSON: {method} {url} HTTP {status} "
                f"msg={payload.get('msg')}"
            )
        if status == 429:
            logger.error(
                f"csqaq 429 限流重试 {CSQAQ_429_MAX_RETRIES} 次后仍失败: {method} {url}"
            )
        return status, payload
    return status, payload


async def bind_csqaq_local_ip(*, force: bool = True) -> bool:
    """用与所有业务请求完全相同的 ``get_session()`` 重新绑定 csqaq 出口 IP。

    旧实现走 ``requests``（默认 ``trust_env=True``，会继承代理环境变量），
    与 aiohttp 业务请求不是同一条出口，导致绑定 IP 与请求 IP 不一致。
    ``force=False`` 时受 ``CSQAQ_REBIND_COOLDOWN`` 冷却保护并串行化，
    返回是否绑定成功。绑定请求同样受 1 QPS 节流与 429 退避保护。
    """
    global _last_auto_bind_at
    async with _bind_lock:
        now = time.monotonic()
        if (
            not force
            and _last_auto_bind_at is not None
            and now - _last_auto_bind_at < CSQAQ_REBIND_COOLDOWN
        ):
            logger.warning(
                f"csqaq 自动重绑仍在 {CSQAQ_REBIND_COOLDOWN:.0f}s 冷却内，本次跳过 bind_local_ip"
            )
            return False
        if not force:
            _last_auto_bind_at = now
        try:
            status, data = await _csqaq_send(
                "POST", CSQAQ_BIND_LOCAL_IP_URL, timeout=10
            )
        except Exception as exc:  # 网络异常只记日志，不冒泡打断业务
            logger.error(
                f"Bind csqaq api fail via shared session: "
                f"{_csqaq_redact_text(str(exc))}"
            )
            return False
    if isinstance(data, dict) and data.get("code") == 200:
        logger.info("Bind csqaq api success via shared aiohttp session")
        return True
    code_val = data.get("code") if isinstance(data, dict) else "invalid-response"
    msg = data.get("msg") if isinstance(data, dict) else data
    logger.error(
        f"Bind csqaq api fail via shared session: HTTP {status} "
        f"code={code_val} msg={msg}"
    )
    return False


async def _csqaq_request(method: str, url: str, **kwargs) -> dict:
    """所有 api.csqaq.com 业务请求的统一入口。

    命中“IP不符”时用同一个 ``get_session()`` 自动重绑并重试 1 次；
    重绑失败或处于冷却期则不重试，最终失败仍 ``logger.error`` 保留可观测性。
    """
    status, payload = await _csqaq_send(method, url, **kwargs)
    if _is_csqaq_ip_mismatch(payload):
        logger.warning(
            f"csqaq 返回 IP 不符(code={payload.get('code')})，尝试同出口自动重绑后重试 1 次"
        )
        if await bind_csqaq_local_ip(force=False):
            status, payload = await _csqaq_send(method, url, **kwargs)
    if payload.get("code") != 200:
        logger.error(
            f"csqaq 请求失败 {method} {url}: code={payload.get('code')} msg={payload.get('msg')}"
        )
    return payload


async def csqaq_api_call(
    method: str = "GET",
    path: str = "",
    params: dict | None = None,
    body: dict | None = None,
) -> dict:
    """供 AI 运行时复用的通用 CSQAQ 透明代签调用。

    - 复用本模块的 ``config.csqaq_api``、全局 1 QPS 节流锁、429 退避重试、
      同出口 IP 自动重绑，因此 AI 查询与 market 定时任务不会各刷一套限流；
    - 只校验相对路径 / 方法 / 参数类型，不维护接口白名单；
    - 返回任何内容前都会脱敏，异常也只给出不含密钥的通用错误。
    """
    method = _normalize_csqaq_api_method(method)
    path = _validate_csqaq_api_path(path)
    if params is not None and not isinstance(params, dict):
        raise ValueError("params 必须是 JSON 对象（dict）")
    if body is not None and not isinstance(body, dict):
        raise ValueError("body 必须是 JSON 对象（dict）")
    kwargs: dict = {
        "timeout": CSQAQ_API_TIMEOUT,
        "max_response_bytes": CSQAQ_API_MAX_RESPONSE_BYTES,
    }
    if params:
        kwargs["params"] = params
    if body is not None:
        try:
            kwargs["data"] = json.dumps(body, ensure_ascii=False, allow_nan=False)
        except (TypeError, ValueError):
            raise ValueError("body 必须能序列化为 JSON 对象") from None
    try:
        payload = await _csqaq_request(method, CSQAQ_API_BASE + path, **kwargs)
    except Exception as exc:
        logger.warning(
            "csqaq_api 请求异常 %s %s: %s",
            method, _csqaq_redact_text(path), type(exc).__name__,
        )
        payload = {
            "ok": False,
            "code": None,
            "msg": "CSQAQ 请求失败（网络或上游异常），请稍后重试。",
            "data": None,
            "error": type(exc).__name__,
        }
    if not isinstance(payload, dict):
        payload = {
            "ok": False,
            "code": None,
            "msg": "CSQAQ 返回了无法识别的内容。",
            "data": None,
        }
    payload = _csqaq_redact(payload)
    if payload.get("truncated"):
        payload = dict(payload)
        payload["hint"] = (
            "响应超过体积上限，已截断；请缩小查询范围，"
            "或用 execute_python 分批/过滤后再画图。"
        )
    return payload


@driver.on_startup
async def _bind_csqaq_local_ip_on_startup():
    """启动阶段先绑一次；事件循环就绪后才能复用 aiohttp session。"""
    await bind_csqaq_local_ip(force=True)


class DataManager:
    def __init__(self):
        pass
    
    async def addgoods(self, uid: str, name: str):
        async with async_session_factory() as session:
            async with session.begin():
                await session.merge(MemberGoods(uid=uid, marketHashName=name))
        
    async def update_goods(self, goods_list: list[str]):
        while len(goods_list) > 0:
            now_goods = goods_list[:50]
            goods_list = goods_list[50:]
            data = await _csqaq_request("POST", CSQAQ_API_BASE + "/api/v1/goods/getPriceByMarketHashName", data=json.dumps({"marketHashNameList": now_goods}))
            if data.get('code') == 200:
                async with async_session_factory() as session:
                    async with session.begin():
                        for marketHashName, good_info in data['data']['success'].items():
                            new_info = GoodsInfo(
                                marketHashName=marketHashName,
                                timeStamp=int(time.time()),
                                goodId=good_info['goodId'],
                                name=good_info['name'],
                                buffSellPrice=round(good_info['buffSellPrice'] * 100),
                                buffSellNum=good_info['buffSellNum'],
                                yyypSellPrice=round(good_info['yyypSellPrice'] * 100),
                                yyypSellNum=good_info['yyypSellNum'],
                                steamSellPrice=round(good_info['steamSellPrice'] * 100),
                                steamSellNum=good_info['steamSellNum']
                            )
                            session.add(new_info)
            else:
                logger.error("update_goods " + str(data.get('msg')))

    async def getallgoods(self) -> list[str]:
        async with async_session_factory() as session:
            stmt = select(MemberGoods.marketHashName).distinct()
            result = await session.execute(stmt)
            return list(result.scalars().all())
    
    async def getgoodsinfo(self, marketHashName: str) -> GoodsInfo | None:
        async with async_session_factory() as session:
            stmt = select(GoodsInfo).where(GoodsInfo.marketHashName == marketHashName).order_by(GoodsInfo.timeStamp.desc()).limit(1)
            result = await session.execute(stmt)
            return result.scalar_one_or_none()

    async def getgoodsinfo_time(self, marketHashName: str, TimeStamp: int) -> GoodsInfo | None:
        async with async_session_factory() as session:
            stmt = select(GoodsInfo).where(GoodsInfo.marketHashName == marketHashName).where(GoodsInfo.timeStamp >= TimeStamp).order_by(GoodsInfo.timeStamp.asc()).limit(1)
            result = await session.execute(stmt)
            return result.scalar_one_or_none()

db = DataManager()

baojia = on_command("报价", priority=10, block=True)

search = on_command("搜索", priority=10, block=True)

addgoods = on_command("加仓", priority=10, block=True)

updallgoods = on_command("更新饰品", priority=10, block=True, permission=SUPERUSER)

with open(Path("assets") / "market.html", 'r', encoding='utf-8') as file:
    market_content = file.read().split("<!--SPLIT--->")

async def get_baojia(title: str = "当前底价"):
    allgoods = await db.getallgoods()
    logger.info(allgoods)
    data = []
    for goods in allgoods:
        info = await db.getgoodsinfo(goods)
        info1d = await db.getgoodsinfo_time(goods, int(time.time() - 24 * 3600))
        info7d = await db.getgoodsinfo_time(goods, int(time.time() - 7 * 24 * 3600))
        
        if not info: continue

        delta1d = "无数据"
        if info1d and info.timeStamp - info1d.timeStamp >= 20 * 3600:
             delta1d = str((info.yyypSellPrice - info1d.yyypSellPrice) / 100)
        
        delta7d = "无数据"
        if info7d and info.timeStamp - info7d.timeStamp >= 6 * 24 * 3600:
             delta7d = str((info.yyypSellPrice - info7d.yyypSellPrice) / 100)
        
        data.append((info.name, info.yyypSellPrice, delta1d, delta7d))
    data = sorted(data, key = lambda x: x[1])
    return (title + "\n" + "\n".join([a[0] + "\n> " + str(a[1]/100) + "   Δ1d=" + a[2] + "   Δ7d=" + a[3] for a in data])).strip()

async def get_baojia_image(title: str = "当前底价"):
    allgoods = await db.getallgoods()
    logger.info(allgoods)
    data = []
    html = market_content[0].replace("_TITLE_", title)
    for goods in allgoods:
        info = await db.getgoodsinfo(goods)
        info1d = await db.getgoodsinfo_time(goods, int(time.time() - 24 * 3600))
        info7d = await db.getgoodsinfo_time(goods, int(time.time() - 7 * 24 * 3600))
        
        if not info: continue

        price1d = None
        if info1d and info.timeStamp - info1d.timeStamp >= 20 * 3600:
            price1d = info1d.yyypSellPrice
        
        price7d = None
        if info7d and info.timeStamp - info7d.timeStamp >= 6 * 24 * 3600:
            price7d = info7d.yyypSellPrice
        
        data.append((info.goodId, info.name, info.yyypSellPrice, price1d, price7d))
    data = sorted(data, key = lambda x: x[2])
    for item in data:
        temp_html = market_content[1]
        temp_html = temp_html.replace("_IMG_", path_to_file_url(goods_dir / f"{item[0]}.jpg"))
        temp_html = temp_html.replace("_NAME_", item[1])
        temp_html = temp_html.replace("_PRICE_", str(item[2]/100))
        if item[3] != None:
            delta1d = item[2] - item[3]
            if delta1d > 0:
                temp_html = temp_html.replace("_1DC_", "red")
            elif delta1d < 0:
                temp_html = temp_html.replace("_1DC_", "green")
            else:
                temp_html = temp_html.replace("_1DC_", "black")
            temp_html = temp_html.replace("_1D_", f"{delta1d/100}")
            if item[3] != 0:
                temp_html = temp_html.replace("_1DP_", f"{delta1d / item[3] * 100:.1f}%")
            else:
                temp_html = temp_html.replace("_1DP_", f"Nan")
        else:
            temp_html = temp_html.replace("_1DC_", "black")
            temp_html = temp_html.replace("_1D_", "无数据")
            temp_html = temp_html.replace("_1DP_", "无数据")

        if item[4] != None:
            delta7d = item[2] - item[4]
            if delta7d > 0:
                temp_html = temp_html.replace("_7DC_", "red")
            elif delta7d < 0:
                temp_html = temp_html.replace("_7DC_", "green")
            else:
                temp_html = temp_html.replace("_7DC_", "black")
            temp_html = temp_html.replace("_7D_", f"{delta7d/100}")
            if item[4] != 0:
                temp_html = temp_html.replace("_7DP_", f"{delta7d / item[4] * 100:.1f}%")
            else:
                temp_html = temp_html.replace("_7DP_", f"Nan")
        else:
            temp_html = temp_html.replace("_7DC_", "black")
            temp_html = temp_html.replace("_7D_", "无数据")
            temp_html = temp_html.replace("_7DP_", "无数据")
        html += temp_html
    html += market_content[2]
    # 临时 HTML 由 temp_html_file 写入并立刻释放 Windows 共享锁，否则 Chromium
    # 读 file:// 会 net::ERR_FAILED（12-12/12-13 10:00 send_baojia 报错根因）。
    img = await screenshot_html_content_to_png(
        html, 850, 120 + len(data) * 60,
        archive_title='市场报价 ' + title,
        archive_snapshot={'rows': data},
    )
    return img

@baojia.handle()
async def baojia_function():
    # await baojia.finish(get_baojia())
    await baojia.finish(image_segment(await get_baojia_image()))

@search.handle()
async def search_function(args: Message = CommandArg()):
    data = await _csqaq_request(
        "GET",
        CSQAQ_API_BASE + "/api/v1/search/suggest",
        params={"text": args.extract_plain_text()},
    )
    if data.get('code') == 200:
        await search.finish(("搜索结果\n" + "\n".join([f"{item['id']}. {item['value']}" for item in data['data'][:10]])).strip())
    else:
        await search.finish("搜索出错 " + str(data.get('msg')))

@addgoods.handle()
async def addgoods_function(message: MessageEvent, args: Message = CommandArg()):
    uid = message.get_user_id()
    res = ""
    try:
        data = await _csqaq_request(
            "GET",
            CSQAQ_API_BASE + "/api/v1/info/good",
            params={"id": args.extract_plain_text()},
        )
        if data.get("code") != 200:
            raise RuntimeError(data.get("msg") or f"code={data.get('code')}")
        await asyncio.sleep(1.1)
        await db.update_goods([data['data']['goods_info']['market_hash_name']])
        with open(goods_dir / f"{data['data']['goods_info']['id']}.jpg", "wb") as f:
            async with get_session().get(data['data']['goods_info']['img']) as imgres:
                f.write(await imgres.read())
        await db.addgoods(uid, data['data']['goods_info']['market_hash_name'])
        res = "成功加仓 "+data['data']['goods_info']['market_hash_name']
    except Exception as e:
        res = f"加仓失败 {e}"
    await addgoods.finish(res)

@scheduler.scheduled_job("cron", hour="0-9,11-23", id="hourupdate")
async def hour_update_baojia():
    await db.update_goods(await db.getallgoods())

@scheduler.scheduled_job("cron", hour="10", id="baojia")
async def send_baojia():
    await db.update_goods(await db.getallgoods())
    bot = get_bot()
    for groupid in config.cs_group_list:
        await bot.send_msg(
            message_type="group",
            group_id=groupid,
            message=image_segment(await get_baojia_image(title="10点自动更新"))
        )

@updallgoods.handle()
async def updallgoods_function():
    goods = await db.getallgoods()
    msg = "成功更新 {} 件饰品".format(len(goods))
    try:
        await db.update_goods(goods)
    except:
        msg = "更新失败"
    await updallgoods.finish(msg)
