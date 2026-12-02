from nonebot import get_plugin_config
from nonebot.plugin import PluginMetadata
from nonebot.adapters.onebot.v11 import Bot, Message, MessageEvent, MessageSegment
import re
from nonebot.params import CommandArg
from nonebot.permission import SUPERUSER
from nonebot import on_command
from nonebot import get_bot
from nonebot import logger
from nonebot import require

import uuid
import asyncio

require("nonebot_plugin_apscheduler")
from nonebot_plugin_apscheduler import scheduler

require("utils")
from ..utils import output
from ..utils.forward import send_or_forward_group_text

require("cs_db_val")
from ..cs_db_val import db as db_val
from ..cs_db_val import NoValueError

require("cs_db_upd")
from ..cs_db_upd import db as db_upd
from ..cs_db_upd import LockingError

require("cs_ai")
from ..cs_ai import ai_ask_main


from .config import Config

__plugin_meta__ = PluginMetadata(
    name="cs_report",
    description="",
    usage="",
    config=Config,
)

config = get_plugin_config(Config)


weekreport = on_command("周报", priority=10, block=True)

dayreport = on_command("日报", priority=10, block=True)

send_day_report = on_command("发送日报", priority=10, block=True, permission=SUPERUSER)


def render_at_segments(text: str) -> Message:
    result = Message()
    last = 0
    # 支持 [at:123]、[at：123]、[AT: 123] 等格式
    at_pattern = re.compile(r"\[(?:at|AT)\s*[:：]\s*(\d+)\]")
    for match in at_pattern.finditer(text):
        start, end = match.span()
        if start > last:
            result += text[last:start]
        result += MessageSegment.at(match.group(1))
        last = end
    if last < len(text):
        result += text[last:]
    return result


async def get_report_part(rank_type, time_type, steamids, reverse, fmt, n=3, filter = lambda x: True):
    prize_name = "🥇🥈🥉456789"
    datas = []
    config = db_val.get_value_config(rank_type)
    if time_type is None:
        time_type = config.default_time
    if time_type not in config.allowed_time:
        raise ValueError(f"无效的时间范围，支持的有 {config.allowed_time}")
    for steamid in steamids:
        try:
            val = await config.func(steamid, time_type)
            if filter(val[0]):
                datas.append((steamid, val))
        except NoValueError as e:
            pass
    datas = sorted(datas, key=lambda x: x[1][0], reverse=reverse)
    if len(datas) == 0:
        return "没有人类了\n"
    rk = [0] * len(datas)
    for i in range(1, len(datas)):
        if datas[i][1][0] == datas[i-1][1][0]:
            rk[i] = rk[i-1]
        else:
            rk[i] = i
    result = ""
    for i in range(len(datas)):
        if rk[i] < n:
            baseinfo = await db_val.get_base_info(datas[i][0])
            if baseinfo is None:
                continue
            result += prize_name[rk[i]] + ". " + baseinfo.name + " " + output(datas[i][1][0], fmt) + "\n"
    return result

async def get_report(time_type, steamids):
    result = ""
    result += "= 场次榜 =\n" + await get_report_part("场次", time_type, steamids, True, "d0")
    result += "= 高手榜 =\n" + await get_report_part("rt", time_type, steamids, True, "d2", filter = lambda x: x > 1)
    result += "= 菜逼榜 =\n" + await get_report_part("rt", time_type, steamids, False, "d2", filter = lambda x: x < 1)
    result += "= 演员榜 =\n" + await get_report_part("演员", time_type, steamids, False, "d2", filter = lambda x: x < 1)
    result += "= 上分榜 =\n" + await get_report_part("上分", time_type, steamids, True, "d0", filter = lambda x: x > 0)
    result += "= 掉分榜 =\n" + await get_report_part("上分", time_type, steamids, False, "d0", filter = lambda x: x < 0)
    result += "= 本周受益者 = " + await get_report_part("受益", "本周", steamids, True, "p2", n=1, filter = lambda x: x > 0)
    result += "= 本周受害者 = " + await get_report_part("受益", "本周", steamids, False, "p2", n=1, filter = lambda x: x < 0)
    return result

async def send_report_text(bot: Bot, message: MessageEvent, text: str, *, title: str) -> bool:
    """群聊走合并转发（短文自动直发）；私聊返回 False 由调用方原样直发。"""
    sid = message.get_session_id()
    if not sid.startswith("group_"):
        return False
    await send_or_forward_group_text(bot, sid.split("_")[1], text, title=title, node_nickname=title)
    return True


@weekreport.handle()
async def weekreport_function(bot: Bot, message: MessageEvent):
    sid = message.get_session_id()
    steamids = await db_val.get_member_steamid(sid)
    text = "== 周报 ==\n" + await get_report("本周", steamids)
    if await send_report_text(bot, message, text, title="CSBot 周报"):
        await weekreport.finish()
    await weekreport.finish(text)
    
@dayreport.handle()
async def dayreport_function(bot: Bot, message: MessageEvent):
    sid = message.get_session_id()
    steamids = await db_val.get_member_steamid(sid)
    text = "== 日报 ==\n" + await get_report("今日", steamids)
    if await send_report_text(bot, message, text, title="CSBot 日报"):
        await dayreport.finish()
    await dayreport.finish(text)

@scheduler.scheduled_job("cron", hour="23", minute="30", id="dayreport")
@send_day_report.handle()
async def send_day_report_function():
    for steamid in await db_val.get_all_steamid():
        while True:
            try:
                await db_upd.update_stats(steamid)
                break
            except LockingError:
                logger.info(f"db busy, waiting to update daily report player: {steamid}")
                await asyncio.sleep(1)
            except Exception as exc:
                logger.warning(f"daily report update failed, skip player: {steamid}, {exc}")
                break
    bot = get_bot()
    for groupid in config.cs_group_list:
        sid = f"group_{groupid}_?"
        steamids = await db_val.get_member_steamid(f"group_{groupid}")
        daily_report = await get_report("今日", steamids)
        await send_or_forward_group_text(
            bot, groupid, "== 23:30自动日报 ==\n" + daily_report,
            title="CSBot 日报", node_nickname="CSBot 日报")
        chat_id = str(uuid.uuid4())
        await bot.send_msg(
            message_type="group",
            group_id=groupid,
            message=Message("日报正在生成中：") + Message(config.cs_domain + f"/ai-chat?chatId={chat_id}")
        )
        ai_report = await ai_ask_main(
            "",
            sid,
            None,
            "请结合今日天梯，官匹，内战数据，锐评本群今日的cs情况，不必给出具体的数据，只需要总体的评价，尽可能犀利尖锐。",
            chat_id=chat_id,
        )
        await send_or_forward_group_text(
            bot, groupid, ai_report, title="CSBot 日报锐评", node_nickname="日报锐评",
            render_segment=render_at_segments)

@scheduler.scheduled_job("cron", day_of_week="sun", hour="23", minute="45", id="weekreport")
async def send_week_report():
    bot = get_bot()
    for groupid in config.cs_group_list:
        sid = f"group_{groupid}_?"
        steamids = await db_val.get_member_steamid(f"group_{groupid}")
        weekly_report = await get_report("本周", steamids)
        await send_or_forward_group_text(
            bot, groupid, "== 周日23:45自动周报 ==\n" + weekly_report,
            title="CSBot 周报", node_nickname="CSBot 周报")
        chat_id = str(uuid.uuid4())
        await bot.send_msg(
            message_type="group",
            group_id=groupid,
            message=Message("周报正在生成中：") + Message(config.cs_domain + f"/ai-chat?chatId={chat_id}")
        )
        ai_report = await ai_ask_main(
            "",
            sid,
            None,
            "请结合本周天梯，官匹，内战数据，锐评本群本周的cs情况，不必给出具体的数据，只需要总体的评价，尽可能犀利尖锐。",
            chat_id=chat_id,
        )
        await send_or_forward_group_text(
            bot, groupid, ai_report, title="CSBot 周报锐评", node_nickname="周报锐评",
            render_segment=render_at_segments)
