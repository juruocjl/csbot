"""Offline tests for the shared get_group_info cache (no bot, no network)."""
import asyncio
import importlib.util
import os
from pathlib import Path
import unittest
from unittest import mock

MODULE_PATH = Path(__file__).parents[1] / "plugins" / "allmsg" / "group_info_cache.py"
SPEC = importlib.util.spec_from_file_location("allmsg_group_info_cache", MODULE_PATH)
assert SPEC and SPEC.loader
CACHE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CACHE)

GROUP = {'group_id': 123, 'group_name': '测试群', 'member_count': 42,
         'max_member_count': 200, 'description': '简介'}


class FakeClock:
    def __init__(self, now=1_000.0):
        self.now = now

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class FakeCall:
    """Stands in for the unwrapped Bot.call_api."""

    def __init__(self, result=None, error=None, gate=None):
        self.result = dict(GROUP) if result is None else result
        self.error = error
        self.gate = gate
        self.calls = []

    async def __call__(self, bot, api, **params):
        self.calls.append((api, dict(params)))
        if self.gate is not None:
            await self.gate.wait()
        if isinstance(self.error, Exception):
            error, self.error = self.error, None
            raise error
        return dict(self.result)


class GroupInfoCacheTest(unittest.TestCase):
    def test_repeated_group_lookup_hits_the_cache(self):
        async def scenario():
            clock, call = FakeClock(), FakeCall()
            cache = CACHE.GroupInfoCache(ttl=600, clock=clock)
            for _ in range(3):
                result = await CACHE.lookup(object(), call, {'group_id': 123}, cache=cache)
                self.assertEqual(result['group_name'], '测试群')
            self.assertEqual(len(call.calls), 1)
            self.assertEqual(call.calls[0], ('get_group_info', {'group_id': 123}))
            self.assertEqual(cache.stats()['hits'], 2)

        asyncio.run(scenario())

    def test_complete_record_is_preserved_for_uninfo(self):
        async def scenario():
            call = FakeCall()
            cache = CACHE.GroupInfoCache(ttl=600, clock=FakeClock())
            result = await CACHE.lookup(object(), call, {'group_id': 123}, cache=cache)
            # uninfo 与 /uninfo 依赖 group_id / member_count 等完整字段，不能被裁剪。
            self.assertEqual(result, GROUP)
            self.assertEqual(set(result), set(GROUP))

        asyncio.run(scenario())

    def test_forced_refresh_bypasses_the_cache(self):
        async def scenario():
            call = FakeCall()
            cache = CACHE.GroupInfoCache(ttl=600, clock=FakeClock())
            data = {'group_id': 123, 'no_cache': True}
            for _ in range(2):
                await CACHE.lookup(object(), call, data, cache=cache)
            self.assertEqual(len(call.calls), 2)
            self.assertIs(call.calls[0][1]['no_cache'], True)
            self.assertEqual(cache.stats()['hits'], 0)
            self.assertEqual(cache.stats()['misses'], 0)

        asyncio.run(scenario())

    def test_cached_record_is_copied_before_callers_can_mutate_it(self):
        async def scenario():
            call = FakeCall()
            cache = CACHE.GroupInfoCache(ttl=600, clock=FakeClock())
            data = {'group_id': 123}
            first = await CACHE.lookup(object(), call, data, cache=cache)
            first['group_name'] = '被调用方改写'
            first['member_count'] = 0
            second = await CACHE.lookup(object(), call, data, cache=cache)
            self.assertEqual(second['group_name'], '测试群')
            self.assertEqual(second['member_count'], 42)
            self.assertEqual(len(call.calls), 1)

        asyncio.run(scenario())

    def test_concurrent_lookups_share_one_upstream_call(self):
        async def scenario():
            gate = asyncio.Event()
            call = FakeCall(gate=gate)
            cache = CACHE.GroupInfoCache(ttl=600, clock=FakeClock())
            data = {'group_id': 123}
            tasks = [asyncio.ensure_future(CACHE.lookup(object(), call, data, cache=cache))
                     for _ in range(5)]
            for _ in range(10):
                await asyncio.sleep(0)
            self.assertEqual(len(call.calls), 1)
            self.assertEqual(cache.stats()['coalesced'], 4)
            gate.set()
            results = await asyncio.gather(*tasks)
            self.assertTrue(all(result == results[0] for result in results))
            self.assertEqual(len(call.calls), 1)
            self.assertEqual(cache.stats()['inflight'], 0)

        asyncio.run(scenario())

    def test_failure_is_not_cached_and_is_retried(self):
        async def scenario():
            call = FakeCall(error=TimeoutError('upstream stall'))
            cache = CACHE.GroupInfoCache(ttl=600, clock=FakeClock())
            data = {'group_id': 123}
            with self.assertRaises(TimeoutError):
                await CACHE.lookup(object(), call, data, cache=cache)
            result = await CACHE.lookup(object(), call, data, cache=cache)
            self.assertEqual(result['group_name'], '测试群')
            self.assertEqual(len(call.calls), 2)
            self.assertEqual(cache.stats()['failures'], 1)
            self.assertEqual(cache.stats()['entries'], 1)

        asyncio.run(scenario())

    def test_expired_record_is_fetched_again(self):
        async def scenario():
            clock, call = FakeClock(), FakeCall()
            cache = CACHE.GroupInfoCache(ttl=600, clock=clock)
            data = {'group_id': 123}
            await CACHE.lookup(object(), call, data, cache=cache)
            clock.advance(599)
            await CACHE.lookup(object(), call, data, cache=cache)
            self.assertEqual(len(call.calls), 1)
            clock.advance(2)
            await CACHE.lookup(object(), call, data, cache=cache)
            self.assertEqual(len(call.calls), 2)

        asyncio.run(scenario())

    def test_bot_and_group_scope_do_not_collide(self):
        async def scenario():
            call = FakeCall()
            cache = CACHE.GroupInfoCache(ttl=600, clock=FakeClock())
            for bot_id, group_id in ((1, 123), (2, 123), (1, 456)):
                await CACHE.lookup(type('B', (), {'self_id': bot_id})(), call,
                                   {'group_id': group_id}, cache=cache)
            self.assertEqual(len(call.calls), 3)
            self.assertEqual(len({(str(c[1]['group_id'])) for c in call.calls}), 2)

        asyncio.run(scenario())

    def test_missing_group_id_stays_passthrough(self):
        async def scenario():
            call = FakeCall()
            cache = CACHE.GroupInfoCache(ttl=600, clock=FakeClock())
            await CACHE.lookup(object(), call, {}, cache=cache)
            self.assertEqual(call.calls[0], ('get_group_info', {}))
            self.assertEqual(cache.stats()['misses'], 0)

        asyncio.run(scenario())

    def test_lru_evicts_the_oldest_group(self):
        async def scenario():
            call = FakeCall()
            cache = CACHE.GroupInfoCache(ttl=600, clock=FakeClock(), max_entries=2)
            for group_id in (1, 2, 3):
                await CACHE.lookup(object(), call, {'group_id': group_id}, cache=cache)
            self.assertEqual(len(call.calls), 3)
            self.assertEqual(cache.stats()['entries'], 2)
            self.assertNotIn(('', '1'), cache._entries)

        asyncio.run(scenario())

    def test_zero_ttl_disables_caching(self):
        async def scenario():
            call = FakeCall()
            cache = CACHE.GroupInfoCache(ttl=0, clock=FakeClock())
            data = {'group_id': 123}
            await CACHE.lookup(object(), call, data, cache=cache)
            await CACHE.lookup(object(), call, data, cache=cache)
            self.assertEqual(len(call.calls), 2)
            self.assertEqual(cache.stats()['entries'], 0)

        asyncio.run(scenario())

    def test_ttl_environment_fallbacks(self):
        with mock.patch.dict(os.environ, {'CS_GROUP_INFO_CACHE_TTL': '120'}):
            self.assertEqual(CACHE.cache_ttl(), 120.0)
        with mock.patch.dict(os.environ, {'CS_GROUP_INFO_CACHE_TTL': 'not-a-number'}):
            self.assertEqual(CACHE.cache_ttl(), CACHE.DEFAULT_TTL)
        with mock.patch.dict(os.environ, {'CS_GROUP_INFO_CACHE_TTL': '-5'}):
            self.assertEqual(CACHE.cache_ttl(), 0.0)
        with mock.patch.dict(os.environ, {'CS_GROUP_INFO_CACHE_TTL': '999999'}):
            self.assertEqual(CACHE.cache_ttl(), 3600.0)
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertEqual(CACHE.cache_ttl(), CACHE.DEFAULT_TTL)
            self.assertEqual(CACHE.DEFAULT_TTL, 600.0)

    def test_install_wraps_call_api_once_and_routes_group_queries(self):
        async def scenario():
            from nonebot.adapters.onebot.v11 import Bot

            original = Bot.call_api
            calls = []

            async def fake_call_api(self, api, **data):
                calls.append((api, dict(data)))
                return dict(GROUP)

            Bot.call_api = fake_call_api
            try:
                CACHE.install()
                wrapped = Bot.call_api
                CACHE.install()
                self.assertIs(Bot.call_api, wrapped)
                first = await wrapped(object(), 'get_group_info', group_id=123)
                second = await wrapped(object(), 'get_group_info', group_id=123)
                self.assertEqual(first, GROUP)
                self.assertEqual(second, GROUP)
                self.assertEqual(calls, [('get_group_info', {'group_id': 123})])
                passthrough = await wrapped(object(), 'get_group_member_info', group_id=123, user_id=1)
                self.assertEqual(passthrough, GROUP)
                self.assertEqual(calls[-1][0], 'get_group_member_info')
                self.assertEqual(CACHE.stats()['misses'], 1)
            finally:
                Bot.call_api = original

        asyncio.run(scenario())
        CACHE._installed = False
        CACHE._cache = None


if __name__ == '__main__':
    unittest.main()
