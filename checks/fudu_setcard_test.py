"""Fudu /设置昵称 checks: AST-loaded handler + local stubs, no network/DB/QQ."""
from __future__ import annotations

import ast
import asyncio
import json
from pathlib import Path
import unittest
from typing import Optional

from nonebot.adapters.onebot.v11 import (
    Bot, GroupMessageEvent, Message, MessageSegment,
)
from nonebot.params import CommandArg
from pydantic import BaseModel

REPO = Path(__file__).resolve().parents[1]
PLUGIN = REPO / 'plugins' / 'fudu' / '__init__.py'
GID = '1058060222'
ADMIN = '2001'
USAGE = '请@要设置昵称的群成员，用法：/设置昵称 @成员 新昵称'


class _Finished(Exception):
    """Stand-in for NoneBot's FinishedException raised by Matcher.finish."""


class _MatcherStub:
    def __init__(self) -> None:
        self.messages: list[str] = []

    async def finish(self, message) -> None:
        self.messages.append(str(message))
        raise _Finished


class _LocalStorageStub:
    def __init__(self, values: dict | None = None) -> None:
        self.values = dict(values or {})

    async def get(self, key, default=None):
        return self.values.get(key, default)

    async def set(self, key, value) -> None:
        self.values[key] = value


class _BotStub:
    def __init__(self) -> None:
        self.cards: list[tuple] = []

    async def set_group_card(self, group_id, user_id, card) -> None:
        self.cards.append((group_id, user_id, card))


class _EventStub:
    def __init__(self, user_id: str = ADMIN) -> None:
        self.user_id = user_id

    def get_user_id(self) -> str:
        return self.user_id

    def get_session_id(self) -> str:
        return f'group_{GID}_{self.user_id}'


class SetCardTest(unittest.IsolatedAsyncioTestCase):
    def _load(self, values: dict | None = None) -> dict:
        tree = ast.parse(PLUGIN.read_text(encoding='utf-8'))
        nodes = []
        for node in tree.body:
            if isinstance(node, ast.ClassDef) and node.name in {'CardSet', 'CardManager'}:
                nodes.append(node)
            elif (isinstance(node, ast.AsyncFunctionDef)
                  and node.name == 'setcard_function'):
                node.decorator_list = []
                nodes.append(node)

        storage = _LocalStorageStub({
            f'adminqq{GID}': ADMIN,
            f'adminqqalive{GID}': '1',
            **(values or {}),
        })
        matcher = _MatcherStub()
        bot = _BotStub()
        points: list[tuple] = []

        async def addpoint(*args, **kwargs) -> None:
            points.append(args)

        ns = {
            '__name__': 'fudu_setcard_plugin_stub',
            'Optional': Optional,
            'BaseModel': BaseModel,
            'Bot': Bot,
            'GroupMessageEvent': GroupMessageEvent,
            'Message': Message,
            'MessageSegment': MessageSegment,
            'CommandArg': CommandArg,
            'local_storage': storage,
            'setcard': matcher,
            'card_lock': asyncio.Lock(),
            'addpoint': addpoint,
        }
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(PLUGIN), 'exec'), ns)
        ns['CardManager'].model_rebuild(_types_namespace=ns)
        ns['INIT_CARD_MANAGER'] = ns['CardManager']().model_dump_json()
        ns['_storage'] = storage
        ns['_matcher'] = matcher
        ns['_bot'] = bot
        ns['_points'] = points
        return ns

    async def _run(self, args: Message, user_id: str = ADMIN,
                   values: dict | None = None) -> dict:
        ns = self._load(values)
        with self.assertRaises(_Finished):
            await ns['setcard_function'](ns['_bot'], _EventStub(user_id), args)
        return ns

    async def test_missing_at_reports_usage(self) -> None:
        for args in (Message(), Message([MessageSegment.text(' 新昵称')])):
            ns = await self._run(args)
            self.assertEqual(ns['_matcher'].messages, [USAGE])
            self.assertEqual(ns['_bot'].cards, [])
            self.assertNotIn('card_manager', ns['_storage'].values)

    async def test_at_all_is_not_a_valid_target(self) -> None:
        ns = await self._run(Message([
            MessageSegment.at('all'), MessageSegment.text(' 新昵称'),
        ]))
        self.assertEqual(ns['_matcher'].messages, [USAGE])
        self.assertEqual(ns['_bot'].cards, [])

    async def test_non_numeric_at_is_ignored(self) -> None:
        ns = await self._run(Message([
            MessageSegment.at('abc'), MessageSegment.text(' 新昵称'),
        ]))
        self.assertEqual(ns['_matcher'].messages, [USAGE])
        self.assertEqual(ns['_bot'].cards, [])

    async def test_normal_at_sets_card_and_persists(self) -> None:
        ns = await self._run(Message([
            MessageSegment.at('1001'), MessageSegment.text(' 新昵称'),
        ]))
        self.assertEqual(len(ns['_matcher'].messages), 1)
        self.assertIn('设置成功', ns['_matcher'].messages[0])
        self.assertEqual(ns['_bot'].cards, [(int(GID), 1001, '新昵称')])
        payload = json.loads(ns['_storage'].values['card_manager'])
        self.assertEqual(len(payload['nickname_sets']), 1)
        entry = payload['nickname_sets'][0]
        self.assertEqual(entry['group_id'], GID)
        self.assertEqual(entry['user_id'], '1001')
        self.assertEqual(entry['card'], '新昵称')
        self.assertEqual(entry['admin_uid'], ADMIN)

    async def test_too_long_nickname_is_still_rejected(self) -> None:
        ns = await self._run(Message([
            MessageSegment.at('1001'), MessageSegment.text(' ' + '长' * 21),
        ]))
        self.assertEqual(ns['_matcher'].messages, ['昵称过长'])
        self.assertEqual(ns['_bot'].cards, [])

    async def test_non_admin_is_still_rejected(self) -> None:
        ns = await self._run(Message([
            MessageSegment.at('1001'), MessageSegment.text(' 新昵称'),
        ]), user_id='3001')
        self.assertEqual(ns['_matcher'].messages, ['只有管理员可以设置昵称'])
        self.assertEqual(ns['_bot'].cards, [])


if __name__ == '__main__':
    unittest.main()
