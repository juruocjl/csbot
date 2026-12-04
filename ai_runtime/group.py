"""Read-only group knowledge, scoped by the authenticated invocation.

Live OneBot calls have fixed names/arguments; no generic platform RPC, URLs,
configuration keys or group parameters are accepted from scripts.
"""
import asyncio
from collections import OrderedDict
from datetime import datetime, timedelta, timezone
from io import BytesIO
import math
import os
import re
import time

import aiohttp
from PIL import Image

CALLS = {
    'group_members': {'params': {'search': '', 'offset': 0, 'limit': 50}, 'description': 'QQ接口返回的成员快照，按QQ/昵称/群名片匹配；分页，返回 total/truncated。不提供QQ角色；昵称重复须确认QQ。'},
    'member_info': {'params': {'uid': '必填QQ字符串'}, 'description': '本群成员的QQ昵称、群名片、头像地址；不提供QQ角色，不会查群外陌生人。'},
    'member_avatar': {'params': {'uid': '必填QQ字符串'}, 'description': '核验本群成员后下载QQ头像，返回只读full_path/thumbnail_path供read_image查看；不自动发送。'},
    'group_admins': {'params': {}, 'description': '机器人自维护的在位竞选管理员及设置昵称权限，仅查询本群数据库状态，不查询或提供QQ角色。'},
    'election_rules': {'params': {}, 'description': '实际复读/管理员竞选规则、时间窗口、当前群是否启用定时竞选/禁言。'},
    'points_today': {'params': {'uid': '可选QQ字符串', 'day': 0}, 'description': '复读业务日（本机时区23:55起）常规点、奖励点、惩罚触发次数；day=1为上一业务日。不传uid返回有流水者排行，并非竞选概率。'},
    'group_files': {'params': {'folder_id': '', 'search': '', 'limit': 50}, 'description': '本群群文件与子目录列表（仅群号由服务端决定）；按文件名/上传者/目录名过滤，limit最大100。返回的file_id可在本轮用于download_group_file。'},
    'download_group_file': {'params': {'record_id': None, 'file_id': None, 'forward_ref': None}, 'description': '三者择一下载本群文件：record_id（[file:...]消息）、file_id（须先group_files）、forward_ref（read_forward返回的转发内图片/文件）。单文件≤20MiB、每轮≤4个且累计≤32MiB，落盘只读，返回container_path(/files/...)与host_path。'},
    'read_forward': {'params': {'record_id': '必填，[forward]消息的record_id', 'max_depth': 3, 'max_nodes': 100, 'fetch_images': False}, 'description': '展开本群合并转发聊天记录：返回发送者/时间/文本/图片/文件/嵌套节点，最多3层100节点；图片与文件给forward_ref供download_group_file。'},
}


def checked_at():
    return datetime.now(timezone.utc).isoformat()


def qq_id(value):
    if not isinstance(value, str) or not re.fullmatch(r'[0-9]{1,20}', value):
        raise ValueError('uid must be a QQ string')
    return value


# P1-3：AI 成员名单的进程级快照。原先每次 AI 会话都用 no_cache=True 全量强刷一次
# get_group_member_list，等于周期性触发整群成员拉取；改为 30 分钟 TTL + no_cache=False
# （走 QQ 原生本地缓存），并发请求合并成一次上游调用，失败回退上一份快照。
MEMBER_CACHE_TTL_ENV = 'CS_AI_MEMBER_CACHE_TTL'
DEFAULT_MEMBER_CACHE_TTL = 1800.0
MAX_MEMBER_CACHE_GROUPS = 8
MAX_SENDER_HINTS = 512

_MEMBER_SNAPSHOTS: OrderedDict[tuple[str, str], tuple[float, list[dict], str]] = OrderedDict()
_MEMBER_INFLIGHT: dict[tuple[str, str], asyncio.Task] = {}
_SENDER_HINTS: OrderedDict[tuple[str, str], tuple[float, dict[str, str]]] = OrderedDict()


def member_cache_ttl() -> float:
    """Seconds an AI member snapshot may be reused; 0 disables the cache."""
    raw = os.getenv(MEMBER_CACHE_TTL_ENV, '').strip()
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return DEFAULT_MEMBER_CACHE_TTL
    if not math.isfinite(value):
        return DEFAULT_MEMBER_CACHE_TTL
    return min(21600.0, max(0.0, value))


def clear_member_cache() -> None:
    """Drop the process-wide member snapshot and sender hints (tests/operators)."""
    _MEMBER_SNAPSHOTS.clear()
    _SENDER_HINTS.clear()


def remember_sender_hint(group_id, user_id, nickname="", card="") -> None:
    """Record one inbound ``event.sender`` display name for the cached member list.

    Only display names are stored: membership and roles always come from the
    OneBot snapshot, so a stale sender name can never grant access.
    """
    gid, uid = str(group_id or '').strip(), str(user_id or '').strip()
    if not gid or not uid:
        return
    nickname, card = str(nickname or '')[:200], str(card or '')[:200]
    if not nickname and not card:
        return
    ttl = member_cache_ttl()
    if ttl <= 0:
        return
    key = (gid, uid)
    _SENDER_HINTS[key] = (time.monotonic() + ttl, {'nickname': nickname, 'card': card})
    _SENDER_HINTS.move_to_end(key)
    while len(_SENDER_HINTS) > MAX_SENDER_HINTS:
        _SENDER_HINTS.popitem(last=False)


def _apply_sender_hints(gid: str, rows: list[dict]) -> list[dict]:
    now = time.monotonic()
    for row in rows:
        hint = _SENDER_HINTS.get((gid, row['uid']))
        if hint is None or now >= hint[0]:
            continue
        if hint[1]['nickname']:
            row['nickname'] = hint[1]['nickname']
        if hint[1]['card']:
            row['card'] = hint[1]['card']
    return rows


async def fetch_member_rows(bot, gid: str) -> list[dict]:
    """One ``get_group_member_list`` call (native local cache) normalised to AI rows."""
    async with asyncio.timeout(8):
        raw = await bot.get_group_member_list(group_id=int(gid), no_cache=False)
    if not isinstance(raw, list) or not raw:
        raise ValueError('invalid member list')
    rows = []
    for item in raw:
        if str(item.get('group_id', gid)) != str(gid):
            raise ValueError('unexpected group')
        uid = qq_id(str(item['user_id']))
        rows.append({'uid': uid, 'nickname': str(item.get('nickname') or '')[:200],
                     'card': str(item.get('card') or '')[:200],
                     'avatar_url': f'https://q1.qlogo.cn/g?b=qq&nk={uid}&s=640'})
    return rows


async def member_rows_cached(bot, self_id, gid: str) -> tuple[list[dict], str, bool]:
    """Process-wide member snapshot: TTL reuse, in-flight coalescing, stale fallback.

    Returns ``(rows, checked_at, stale)``.  A failed refresh falls back to the
    previous snapshot (marked stale) so AI answers keep working; with no previous
    snapshot the error propagates and the caller reports it.
    """
    ttl = member_cache_ttl()
    key = (str(self_id or ''), str(gid))
    now = time.monotonic()
    if ttl > 0:
        cached = _MEMBER_SNAPSHOTS.get(key)
        if cached is not None and now < cached[0]:
            _MEMBER_SNAPSHOTS.move_to_end(key)
            return [dict(row) for row in cached[1]], cached[2], False
    task = _MEMBER_INFLIGHT.get(key)
    if task is None:
        task = asyncio.ensure_future(fetch_member_rows(bot, gid))
        _MEMBER_INFLIGHT[key] = task

        def settle(done: asyncio.Task, key=key) -> None:
            if _MEMBER_INFLIGHT.get(key) is done:
                _MEMBER_INFLIGHT.pop(key, None)
            if not done.cancelled():
                done.exception()  # consume it; otherwise asyncio logs "never retrieved"

        task.add_done_callback(settle)
    try:
        rows = await asyncio.shield(task)
    except Exception:
        stale = _MEMBER_SNAPSHOTS.get(key)
        if stale is None:
            raise
        return [dict(row) for row in stale[1]], stale[2], True
    checked = checked_at()
    if ttl > 0:
        _MEMBER_SNAPSHOTS[key] = (now + ttl, [dict(row) for row in rows], checked)
        _MEMBER_SNAPSHOTS.move_to_end(key)
        while len(_MEMBER_SNAPSHOTS) > MAX_MEMBER_CACHE_GROUPS:
            _MEMBER_SNAPSHOTS.popitem(last=False)
    return [dict(row) for row in rows], checked, False


def live_bot():
    from nonebot import get_bots, get_driver
    from nonebot.adapters.onebot.v11 import Bot
    configured = str(getattr(get_driver().config, 'cs_botid', ''))
    bots = [bot for bot in get_bots().values() if isinstance(bot, Bot)]
    if configured and configured != '0':
        bots = [bot for bot in bots if bot.self_id == configured]
    if len(bots) != 1:
        raise ValueError('QQ connection unavailable or ambiguous; current group information cannot be confirmed')
    return bots[0]


def settings():
    from nonebot import get_driver
    config = get_driver().config
    return {key: getattr(config, key, default) for key, default in (
        ('cs_group_list', []), ('cs_fudu_ban_group_list', []), ('cs_fudu_delay', 10))}


def point_window(day=0, now=None):
    if type(day) is not int or not 0 <= day <= 365:
        raise ValueError('day must be an integer from 0 to 365')
    # Match plugins.utils.get_today_start_timestamp(refreshtime=86100).
    current = datetime.fromtimestamp(now) if now is not None else datetime.now()
    start = current.replace(hour=23, minute=55, second=0, microsecond=0)
    if current < start:
        start -= timedelta(days=1)
    start -= timedelta(days=day)
    return int(start.timestamp()), int(start.timestamp()) + 86400


class GroupKnowledge:
    def __init__(self, broker, *, bot_provider=live_bot, settings_provider=settings, cache=None,
                 files_dir=None, factory=None, pin_image=None):
        self.broker = broker
        self.gid = qq_id(broker.group_id)
        self.bot_provider = bot_provider
        self.settings_provider = settings_provider
        self.cache = cache
        self.files_dir = files_dir
        self.factory = factory
        self.pin_image = pin_image
        self._members = None
        self._members_checked = None
        self._members_stale = False
        self._avatars = {}
        self._media = None

    async def bot(self):
        try:
            return self.bot_provider()
        except Exception:
            raise ValueError('QQ connection unavailable; group file access cannot be confirmed') from None

    @property
    def media(self):
        if self._media is None:
            from .group_media import GroupMedia
            self._media = GroupMedia(self)
        return self._media

    async def members(self):
        # P1-3：进程级 30 分钟成员快照；默认 no_cache=False 走 QQ 本地缓存，不再每次
        # AI 会话 no_cache=True 全量强刷。刷新失败回退上一份快照，进站 event.sender 的
        # 显示名优先覆盖快照里的旧名片/昵称；平台角色一律丢弃。
        if self._members is None:
            try:
                bot = self.bot_provider()
                rows, checked, stale = await member_rows_cached(
                    bot, getattr(bot, 'self_id', ''), self.gid)
            except Exception:
                raise ValueError('QQ member lookup failed; current membership and names are unknown') from None
            self._members = sorted(_apply_sender_hints(self.gid, rows),
                                   key=lambda row: int(row['uid']))
            self._members_checked = checked
            self._members_stale = bool(stale)
        return self._members

    def member_provenance(self):
        provenance = {'source': 'OneBot get_group_member_list (names/membership only)',
                      'fetched_at': self._members_checked}
        if self._members_stale:
            provenance['stale'] = True
            provenance['note'] = 'QQ 成员刷新失败，返回上一次快照'
        return provenance

    async def election_admin(self):
        state = await self.broker.call('election_state')
        if state.get('truncated'):
            raise ValueError('incomplete election state; bot privileges cannot be confirmed')
        values = {row['key']: row['value'] for row in state['rows']}
        selected = values.get('selected_uid') or None
        if selected is not None:
            selected = qq_id(selected)
        # Match setcard_function's adminqq + int(adminqqalive) condition;
        # missing state is inactive, and malformed state must not grant access.
        try:
            active = bool(int(values.get('active', '0')))
        except (TypeError, ValueError):
            raise ValueError('invalid election state; bot privileges cannot be confirmed') from None
        uid = selected if active else None
        return {'active_uid': uid, 'selected_uid': selected,
                'set_nickname_allowed_uid': uid,
                'source': 'local_storage adminqq/adminqqalive (authenticated group)',
                'fetched_at': checked_at(), 'election_state': state}

    async def member(self, uid):
        qq_id(uid)
        for row in await self.members():
            if row['uid'] == uid:
                return row
        raise ValueError('member not found in this group')

    async def avatar(self, uid):
        row = await self.member(uid)
        if uid not in self._avatars:
            if len(self._avatars) >= 8:
                raise ValueError('avatar budget exhausted (8 per turn)')
            try:
                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8), trust_env=False) as session:
                    async with session.get(row['avatar_url'], allow_redirects=False) as response:
                        if response.status != 200:
                            raise ValueError('avatar HTTP failure')
                        content = bytearray()
                        async for chunk in response.content.iter_chunked(65536):
                            content.extend(chunk)
                            if len(content) > 2 * 1024**2:
                                raise ValueError('avatar too large')
                def save():
                    # Bound decompression separately from the general image cache.
                    with Image.open(BytesIO(content)) as picture:
                        if picture.width * picture.height > 4_000_000:
                            raise ValueError('avatar pixel limit')
                        picture.verify()
                    # MediaCache uses .png paths. DSH rejects JPEG bytes at a
                    # .png path, so normalize this fetched avatar before storage.
                    with Image.open(BytesIO(content)) as picture:
                        picture.seek(0)
                        picture.thumbnail((640, 640))
                        normalized = BytesIO()
                        picture.convert('RGBA').save(normalized, format='PNG')
                    return self.cache.put(normalized.getvalue(), private=True)
                self._avatars[uid] = await asyncio.to_thread(save)
            except Exception:
                raise ValueError('QQ avatar unavailable; do not claim to have viewed it') from None
        return self.cache.info(self._avatars[uid]) | {'uid': uid, 'source': 'QQ avatar CDN', 'fetched_at': checked_at()}

    def rules(self):
        config = self.settings_provider()
        return {
            'authority': '管理员指机器人自维护的竞选管理员；设置昵称与转让资格以本群adminqq/adminqqalive和具体命令条件为准，用group_admins/election_state查询。AI不提供QQ角色；旧工具或聊天里的QQ角色不作为当前依据。规则和动态数值不保存为永久记忆。',
            'set_nickname': '设置昵称仅允许uid等于本群adminqq且int(adminqqalive)非零的在位竞选管理员；QQ群主或其他QQ管理员不会仅凭QQ角色获得此命令权限。',
            'source': 'plugins/fudu + plugins/allmsg (deployed implementation)',
            'fetched_at': checked_at(),
            'scheduled_election_enabled': self.gid in {str(g) for g in config['cs_group_list']},
            'punishment_ban_enabled': self.gid in {str(g) for g in config['cs_fudu_ban_group_list']},
            'repeat_delay_seconds': config['cs_fudu_delay'],
            'schedule': '服务器本地时区每日23:55；点数业务日也在23:55切换。',
            'eligibility': '候选来自当日00:00以来发过消息的人，须绑定Steam；排除local_storage记录的上一位竞选管理员（即使已下放）及转让排除名单。',
            'weight': '(常规点数/(惩罚触发次数+1)+奖励点数+1)*ln(1+天梯场次+0.6*官匹场次+0.3*内战场次)',
            'selection': '按权重随机抽一人，不是最高分必当选；个人概率=个人权重/总权重。无候选或总权重<=0会失败。',
            'windows': '自动23:55竞选取刚结束的上一点数业务日(day=1)，比赛取当日；23:55前手动roll比赛取昨日。/点数排行取当前业务日(day=0)及当日比赛，是预测，不能等同刚结束的竞选结果。',
            'transfer': '当前在位竞选管理员可在最近23:55起12小时内转让给本群另一成员；转出者加入排除名单，成功新一轮竞选后清空。该窗口按每日23:55计算，不是按实际手动roll时间。',
            'points': '常规点与奖励点分开；奖励点不参与禁言/下放概率。同一句的已有参与者再复读或使用TS poke为5，新参与者依加入顺序加1、2、3、4…（并非封顶3）；每个新参与者给原发送者奖励1。指定@一人的sb/傻逼/艾斯比额外5；禁言操作给操作者按秒加点、解除禁言50。设置昵称的帮助写加20，但当前加点语句在finish之后，成功路径不会执行，不能声称一定加20。',
            'punishment': '普通成员max(0.02,tanh((本次点数*加点后累计常规点-50)/500))；竞选在位管理员max(0,tanh((本次点数*加点后累计常规点/100-50)/500))。',
            'zero_point_meaning': '常规point=0记录一次普通成员惩罚触发；未启用禁言的群也会记此记录，因此不是实际QQ禁言次数。下次触发的禁言分钟数=本业务日触发次数+1。',
        }

    async def call(self, name, params):
        if not isinstance(params, dict) or set(params) - set(CALLS[name]['params']):
            raise ValueError('unknown group query parameter; consult catalog')
        if name == 'election_rules':
            return self.rules()
        if name == 'group_files':
            return await self.media.group_files(params.get('folder_id', ''), params.get('search', ''),
                                                params.get('limit', 50))
        if name == 'download_group_file':
            return await self.media.download_group_file(record_id=params.get('record_id'),
                                                        file_id=params.get('file_id'),
                                                        forward_ref=params.get('forward_ref'))
        if name == 'read_forward':
            return await self.media.read_forward(params.get('record_id'),
                                                 params.get('max_depth', 3),
                                                 params.get('max_nodes', 100),
                                                 params.get('fetch_images', False))
        if name == 'points_today':
            start, end = point_window(params.get('day', 0))
            uid = params.get('uid')
            if uid is not None:
                await self.member(uid)
            sql = '''SELECT uid,
                COALESCE(SUM(CASE WHEN point_type=0 THEN point ELSE 0 END),0) AS regular_points,
                COALESCE(SUM(CASE WHEN point_type=1 THEN point ELSE 0 END),0) AS reward_points,
                SUM(CASE WHEN point_type=0 AND point=0 THEN 1 ELSE 0 END) AS punishment_triggers,
                COUNT(*) AS records FROM points WHERE timestamp>=:start AND timestamp<:end'''
            if uid is not None:
                sql += ' AND uid=:uid'
            result = await self.broker.query(sql + ' GROUP BY uid ORDER BY regular_points DESC,reward_points DESC,uid',
                                             {'start': start, 'end': end, 'uid': uid})
            if uid is not None and not result['rows']:
                result['rows'] = [{'uid': uid, 'regular_points': 0, 'reward_points': 0, 'punishment_triggers': 0, 'records': 0}]
            return result | {'window_start': datetime.fromtimestamp(start).astimezone().isoformat(),
                             'window_end': datetime.fromtimestamp(end).astimezone().isoformat(),
                             'note': '复读点数排行不是竞选权重排行；惩罚触发次数不代表实际禁言次数。'}
        if name == 'member_info':
            return {'member': await self.member(params.get('uid')), **self.member_provenance()}
        if name == 'member_avatar':
            return await self.avatar(params.get('uid'))
        if name == 'group_admins':
            return await self.election_admin()
        offset, limit = params.get('offset', 0), params.get('limit', 50)
        search = params.get('search', '')
        if type(offset) is not int or offset < 0 or type(limit) is not int or not 1 <= limit <= 100 or not isinstance(search, str) or len(search) > 100:
            raise ValueError('invalid member search/page')
        rows = [row for row in await self.members() if any(search.casefold() in row[key].casefold() for key in ('uid', 'nickname', 'card'))]
        return {'rows': rows[offset:offset+limit], 'total': len(rows), 'truncated': offset+limit < len(rows),
                **self.member_provenance()}
