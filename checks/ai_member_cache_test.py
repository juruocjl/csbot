"""Offline tests for the 30-minute AI group-member snapshot (no bot, no network).

Covers P1-3: ``ai_runtime/group.py`` must stop forcing ``no_cache=True`` on every
AI turn, share one upstream call per group, fall back to the last snapshot when
the refresh fails, and merge inbound ``event.sender`` display names.
"""
import asyncio
import os
from pathlib import Path
import sys
from unittest import mock
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ai_runtime import group as GROUP  # noqa: E402

GID = '123456'
BOT_ID = '999'

ROWS = [
    {'group_id': 123456, 'user_id': 1001, 'nickname': '旧昵称', 'card': '旧名片'},
    {'group_id': 123456, 'user_id': 1002, 'nickname': '路人', 'card': ''},
]


class FakeBot:
    self_id = BOT_ID

    def __init__(self, rows=None, error=None, gate=None):
        self.rows = list(ROWS if rows is None else rows)
        self.error = error
        self.gate = gate
        self.calls = []

    async def get_group_member_list(self, group_id, no_cache=False):
        self.calls.append({'group_id': group_id, 'no_cache': no_cache})
        if self.gate is not None:
            await self.gate.wait()
        if isinstance(self.error, Exception):
            raise self.error
        return [dict(row) for row in self.rows]


class Broker:
    group_id = GID


def knowledge(bot):
    return GROUP.GroupKnowledge(Broker(), bot_provider=lambda: bot)


class AIMemberCacheTest(unittest.TestCase):
    def setUp(self) -> None:
        GROUP.clear_member_cache()
        self._env = mock.patch.dict(os.environ, {'CS_AI_MEMBER_CACHE_TTL': ''})
        self._env.start()

    def tearDown(self) -> None:
        GROUP.clear_member_cache()
        self._env.stop()

    def test_member_list_uses_native_local_cache(self):
        async def scenario():
            bot = FakeBot()
            result = await knowledge(bot).call('group_members', {})
            self.assertEqual(bot.calls, [{'group_id': 123456, 'no_cache': False}])
            self.assertEqual([row['uid'] for row in result['rows']], ['1001', '1002'])
            self.assertEqual(result['total'], 2)
            self.assertEqual(result['source'], 'OneBot get_group_member_list (names/membership only)')

        asyncio.run(scenario())

    def test_repeated_ai_turns_reuse_one_snapshot(self):
        async def scenario():
            bot = FakeBot()
            for _ in range(3):
                await knowledge(bot).call('group_members', {})
            self.assertEqual(len(bot.calls), 1)

        asyncio.run(scenario())

    def test_concurrent_turns_share_one_upstream_call(self):
        async def scenario():
            gate = asyncio.Event()
            bot = FakeBot(gate=gate)
            tasks = [asyncio.ensure_future(knowledge(bot).call('group_members', {}))
                     for _ in range(4)]
            for _ in range(10):
                await asyncio.sleep(0)
            self.assertEqual(len(bot.calls), 1)
            gate.set()
            results = await asyncio.gather(*tasks)
            self.assertTrue(all(result['total'] == results[0]['total'] for result in results))
            self.assertEqual(len(bot.calls), 1)

        asyncio.run(scenario())

    def test_snapshot_expires_after_ttl(self):
        async def scenario():
            bot = FakeBot()
            with mock.patch.dict(os.environ, {'CS_AI_MEMBER_CACHE_TTL': '0.2'}):
                await knowledge(bot).call('group_members', {})
                await knowledge(bot).call('group_members', {})
                self.assertEqual(len(bot.calls), 1)
                await asyncio.sleep(0.25)
                await knowledge(bot).call('group_members', {})
            self.assertEqual(len(bot.calls), 2)

        asyncio.run(scenario())

    def test_failed_refresh_falls_back_to_previous_snapshot(self):
        async def scenario():
            bot = FakeBot()
            with mock.patch.dict(os.environ, {'CS_AI_MEMBER_CACHE_TTL': '0.05'}):
                await knowledge(bot).call('group_members', {})
                await asyncio.sleep(0.1)
                stale = knowledge(FakeBot(error=RuntimeError('qq offline')))
                result = await stale.call('group_members', {})
            self.assertEqual(result['total'], 2)
            self.assertTrue(result['stale'])
            self.assertIn('快照', result['note'])
            self.assertTrue(stale._members_stale)

        asyncio.run(scenario())

    def test_failure_without_snapshot_reports_error(self):
        async def scenario():
            with self.assertRaisesRegex(ValueError, 'member lookup failed'):
                await knowledge(FakeBot(error=RuntimeError('qq offline'))).call('group_members', {})

        asyncio.run(scenario())

    def test_sender_hint_overrides_display_name_only(self):
        async def scenario():
            bot = FakeBot()
            GROUP.remember_sender_hint(GID, '1001', nickname='新昵称', card='新名片')
            result = await knowledge(bot).call('group_members', {})
            rows = {row['uid']: row for row in result['rows']}
            self.assertEqual(rows['1001']['nickname'], '新昵称')
            self.assertEqual(rows['1001']['card'], '新名片')
            self.assertEqual(rows['1002']['nickname'], '路人')
            # 只补显示名：不带角色字段，成员资格仍以 OneBot 快照为准。
            self.assertEqual(set(rows['1001']), {'uid', 'nickname', 'card', 'avatar_url'})
            # 不在群里的 hint 不会凭空造出一个成员。
            GROUP.remember_sender_hint(GID, '8888', nickname='群外人')
            result = await knowledge(bot).call('group_members', {})
            self.assertNotIn('8888', [row['uid'] for row in result['rows']])

        asyncio.run(scenario())

    def test_expired_sender_hint_is_ignored(self):
        async def scenario():
            bot = FakeBot()
            with mock.patch.dict(os.environ, {'CS_AI_MEMBER_CACHE_TTL': '0.05'}):
                GROUP.remember_sender_hint(GID, '1001', nickname='临时昵称')
                await asyncio.sleep(0.1)
                result = await knowledge(bot).call('group_members', {})
            rows = {row['uid']: row for row in result['rows']}
            self.assertEqual(rows['1001']['nickname'], '旧昵称')

        asyncio.run(scenario())

    def test_sender_hint_cache_is_bounded(self):
        with mock.patch.dict(os.environ, {'CS_AI_MEMBER_CACHE_TTL': '60'}):
            for index in range(GROUP.MAX_SENDER_HINTS + 50):
                GROUP.remember_sender_hint(GID, str(900000 + index), nickname=f'n{index}')
            self.assertLessEqual(len(GROUP._SENDER_HINTS), GROUP.MAX_SENDER_HINTS)
            self.assertIn((GID, str(900000 + GROUP.MAX_SENDER_HINTS + 49)), GROUP._SENDER_HINTS)

    def test_snapshot_is_isolated_per_group(self):
        async def scenario():
            bot = FakeBot()
            await knowledge(bot).call('group_members', {})
            other = FakeBot(rows=[{'group_id': 654321, 'user_id': 2001, 'nickname': '另一群', 'card': ''}])

            class OtherBroker:
                group_id = '654321'

            await GROUP.GroupKnowledge(OtherBroker(), bot_provider=lambda: other).call('group_members', {})
            self.assertEqual(len(bot.calls), 1)
            self.assertEqual(len(other.calls), 1)

        asyncio.run(scenario())

    def test_ttl_environment_fallbacks(self):
        with mock.patch.dict(os.environ, {'CS_AI_MEMBER_CACHE_TTL': '120'}):
            self.assertEqual(GROUP.member_cache_ttl(), 120.0)
        with mock.patch.dict(os.environ, {'CS_AI_MEMBER_CACHE_TTL': 'broken'}):
            self.assertEqual(GROUP.member_cache_ttl(), GROUP.DEFAULT_MEMBER_CACHE_TTL)
        with mock.patch.dict(os.environ, {'CS_AI_MEMBER_CACHE_TTL': '-1'}):
            self.assertEqual(GROUP.member_cache_ttl(), 0.0)
        with mock.patch.dict(os.environ, {'CS_AI_MEMBER_CACHE_TTL': '999999'}):
            self.assertEqual(GROUP.member_cache_ttl(), 21600.0)
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertEqual(GROUP.member_cache_ttl(), 1800.0)


if __name__ == '__main__':
    unittest.main()
