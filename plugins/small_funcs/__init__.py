from nonebot import get_plugin_config
from nonebot.plugin import PluginMetadata
from nonebot.adapters.onebot.v11 import Message, MessageEvent, GroupMessageEvent, MessageSegment, Bot
from nonebot import on_command, on_message
from nonebot import require
from nonebot import logger

require("allmsg")
from ..allmsg import get_msg_status
from ..utils import get_session
from ..utils.forward import send_or_forward_group_text

require("pic")
from ..pic import get_pic_status

import time
import psutil
import random
import asyncio

from .config import Config

__plugin_meta__ = PluginMetadata(
    name="small_funcs",
    description="",
    usage="",
    config=Config,
)

config = get_plugin_config(Config)


help = on_command("帮助", priority=20, block=True)

getstatus = on_command("状态", priority=10, block=True)

caigou = on_command("采购", priority=10, block=True)

langeng = on_command("烂梗", priority=10, block=True)

def need_delete_message(evt: MessageEvent) -> bool:
    return evt.get_user_id() in config.auto_delete_uid

autodelete = on_message(priority=0, block=False, rule=need_delete_message)

@help.handle()
async def help_function(bot: Bot, event: MessageEvent):
    text = f"""可用指令：
/绑定 steamid64
/解绑
/更新数据
/查看数据 (用户名匹配)
默认查看自己数据。你可以使用用户名匹配查看第一个匹配到用户的数据。
/记录 (用户名匹配) (时间)
默认查看自己记录。最多 20 条。如果只有一个参数，会优先判断是否为时间。默认时间为全部。
/分数变化 (时间) @人1 @人2 ...
查看多人天梯分数变化折线图（默认本赛季）。
/赛程 [页码]
查看已订阅赛事的正在进行与未来比赛，截图默认 90 秒后撤回。
/我的赛程 [页码]
查看自己关注队伍的赛程，截图默认 90 秒后撤回。
/关注队伍 队名或队伍ID
关注队伍并开启本群开赛、赛果 @提醒。名称不明确时按返回的队伍ID选择。
/搜索队伍 队名
/我的关注
/取消关注队伍 队名或队伍ID
/关闭赛果提醒 队名或队伍ID
也可使用 /关闭比赛提醒；关闭当前群对你的开赛、赛果提醒，保留个人赛程关注。
/发言 @人
查看该成员最近30天发言条数随天数变化折线图（不@默认自己）。
/排名 [选项] (时间)
查看指定时间指定排名，具体可选项可以使用 /排名 查看。
/ai /aitb /aixmm /aixhs [内容]
向ai提问，风格为 普通ai，贴吧老哥，可爱女友，小红书
/ai人设 [自动|白龙娘|大肥鱼]
查看当前 AI 基础人设；管理员可热切换，自动模式随模型切换。
需要记住或忘记信息时，直接在 /ai 或 @ 对话中说“记住…”或“忘记…”。
/搜索 [饰品名称]
/加仓 [饰品id]
/报价
/状态
查询服务器状态。
/时间 [地点]
查询中国、美国等已配置地点的当前时间；不填写地点时显示全部。
/生日 [@人]
查看生效生日与来源（读取生日库）。
/设置生日 <MM-DD|关闭|默认>
手动设置或关闭自己的自动生日祝福（24小时冷却）。
/清除生日
清除手动设置，恢复使用 QQ 资料生日。
/同步生日 [全量]
管理员手动补拉本群未入库成员；加“全量”强制重拉全部非手动/关闭成员。
/复读点数
/复读帮助
/我的词云 [时间]
/词云 (@人) [时间]
[时间] 和 (@人) 都为可选项，默认为全部，所有人

(用户名匹配) 使用语法为 % 匹配任意长度串，_ 匹配长度为 1 串。
可选 (时间)：{require("cs").valid_time}
在 /查看数据 /记录 /ai* 时你的@消息会被替换成对应的用户名，找不到则会被替换为<未找到用户>
    """
    sid = event.get_session_id()
    if sid.startswith("group_"):
        msg = await send_or_forward_group_text(
            bot, sid.split("_")[1], text, title="CSBot 可用指令帮助", node_nickname="指令帮助")
    else:
        msg = await help.send(text)
    await asyncio.sleep(config.cs_help_delete_delay)
    message_id = msg.get("message_id") if isinstance(msg, dict) else None
    if message_id is not None:
        await bot.delete_msg(message_id=message_id)


@caigou.handle()
async def caigou_function(bot: Bot, message: MessageEvent):
    sid = message.get_session_id()
    await caigou.send(MessageSegment.face(317))
    if sid.startswith('group'):
        await asyncio.sleep(random.random() * 5)
        await bot.call_api("group_poke", group_id=sid.split('_')[1], user_id=sid.split('_')[2])

@getstatus.handle()
async def getstatus_function(message: GroupMessageEvent):
    cpu_usage = psutil.cpu_percent()
    
    # 获取内存信息
    memory = psutil.virtual_memory()
    total_mem = memory.total / (1024 **3)  # 转换为GB
    used_mem = memory.used / (1024** 3)
    available_mem = memory.available / (1024 **3)
    mem_usage = memory.percent
    
    tuku = get_pic_status()

    msgcount = await get_msg_status(message.group_id)

    await getstatus.finish(
        MessageSegment.at(message.get_user_id()) +
        f"""\nCPU 总使用率: {cpu_usage}%
内存总容量: {total_mem: .2f}GB
已使用内存: {used_mem: .2f}GB ({mem_usage}%)
可用内存: {available_mem: .2f}GB
当前图库: {tuku}
{msgcount}""")

@langeng.handle()
async def langeng_function():
    async with get_session().get("https://hguofichp.cn:10086/machine/getRandOne") as res:
        data = await res.json()
        await langeng.finish(data['data']['barrage'])

@autodelete.handle()
async def autodelete_function(bot: Bot, message: MessageEvent):
    logger.info(f"message {message.message_id} will deleted.")
    await asyncio.sleep(config.auto_delete_delay)
    await bot.delete_msg(message_id = message.message_id)
