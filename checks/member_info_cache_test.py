"""Offline tests for the shared get_group_member_info cache (no bot, no network)."""
import asyncio
import importlib.util
import os
from pathlib import Path
import unittest
from unittest import mock

MODULE_PATH = Path(__file__).parents[1] / "plugins" / "allmsg" / "member_info_cache.py"
SPEC = importlib.util.spec_from_file_location("allmsg_member_info_cache", MODULE_PATH)
assert SPEC and SPEC.loader
CACHE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CACHE)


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
        self.result = {'card': '名片', 'nickname': '昵称'} if result is None else result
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


class MemberInfoCacheTest(unittest.TestCase):
    def test_explicit_non_forced_query_bypasses_cache(self):
        async def scenario():
            clock, call = FakeClock(), FakeCall()
            cache = CACHE.MemberInfoCache(ttl=60, clock=clock)
            for _ in range(2):
                result = await CACHE.lookup(object(), call, {'group_id': 1, 'user_id': 2}, cache=cache)
                self.assertEqual(result['card'], '名片')
            self.assertEqual(len(call.calls), 2)
            self.assertEqual(call.calls[0][1], {'group_id': 1, 'user_id': 2})
            self.assertEqual(cache.stats()['hits'], 0)

        asyncio.run(scenario())

    def test_forced_query_is_downgraded_then_served_from_cache(self):
        async def scenario():
            clock, call = FakeClock(), FakeCall()
            cache = CACHE.MemberInfoCache(ttl=60, clock=clock)
            data = {'group_id': 1, 'user_id': 2, 'no_cache': True}
            first = await CACHE.lookup(object(), call, data, cache=cache)
            second = await CACHE.lookup(object(), call, data, cache=cache)
            self.assertEqual(first, second)
            self.assertEqual(len(call.calls), 1)
            self.assertIs(call.calls[0][1]['no_cache'], False)
            self.assertEqual(cache.stats(), {'hits': 1, 'misses': 1, 'coalesced': 0,
                                             'failures': 0, 'entries': 1, 'inflight': 0})

        asyncio.run(scenario())

    def test_cached_record_is_copied_before_callers_can_mutate_it(self):
        async def scenario():
            call = FakeCall(result={'card': '原名片'})
            cache = CACHE.MemberInfoCache(ttl=60, clock=FakeClock())
            data = {'group_id': 1, 'user_id': 2, 'no_cache': True}
            first = await CACHE.lookup(object(), call, data, cache=cache)
            first['card'] = '被调用方改写'
            second = await CACHE.lookup(object(), call, data, cache=cache)
            self.assertEqual(second['card'], '原名片')
            self.assertEqual(len(call.calls), 1)

        asyncio.run(scenario())

    def test_concurrent_lookups_share_one_upstream_call(self):
        async def scenario():
            gate = asyncio.Event()
            call = FakeCall(gate=gate)
            cache = CACHE.MemberInfoCache(ttl=60, clock=FakeClock())
            data = {'group_id': 1, 'user_id': 2, 'no_cache': True}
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
            cache = CACHE.MemberInfoCache(ttl=60, clock=FakeClock())
            data = {'group_id': 1, 'user_id': 2, 'no_cache': True}
            with self.assertRaises(TimeoutError):
                await CACHE.lookup(object(), call, data, cache=cache)
            result = await CACHE.lookup(object(), call, data, cache=cache)
            self.assertEqual(result['card'], '名片')
            self.assertEqual(len(call.calls), 2)
            self.assertEqual(cache.stats()['failures'], 1)

        asyncio.run(scenario())

    def test_expired_record_is_fetched_again(self):
        async def scenario():
            clock, call = FakeClock(), FakeCall()
            cache = CACHE.MemberInfoCache(ttl=60, clock=clock)
            data = {'group_id': 1, 'user_id': 2, 'no_cache': True}
            await CACHE.lookup(object(), call, data, cache=cache)
            clock.advance(59)
            await CACHE.lookup(object(), call, data, cache=cache)
            self.assertEqual(len(call.calls), 1)
            clock.advance(2)
            await CACHE.lookup(object(), call, data, cache=cache)
            self.assertEqual(len(call.calls), 2)

        asyncio.run(scenario())

    def test_group_and_user_scope_do_not_collide(self):
        async def scenario():
            call = FakeCall()
            cache = CACHE.MemberInfoCache(ttl=60, clock=FakeClock())
            for group_id, user_id in ((1, 2), (1, 3), (2, 2)):
                await CACHE.lookup(object(), call, {'group_id': group_id, 'user_id': user_id,
                                                    'no_cache': True}, cache=cache)
            self.assertEqual(len(call.calls), 3)
            self.assertEqual(len({str(c[1]['group_id']) + ':' + str(c[1]['user_id'])
                                  for c in call.calls}), 3)

        asyncio.run(scenario())

    def test_missing_identifiers_stay_passthrough(self):
        async def scenario():
            call = FakeCall()
            cache = CACHE.MemberInfoCache(ttl=60, clock=FakeClock())
            await CACHE.lookup(object(), call, {'user_id': 2, 'no_cache': True}, cache=cache)
            self.assertEqual(call.calls[0][1], {'user_id': 2, 'no_cache': True})
            self.assertEqual(cache.stats()['misses'], 0)

        asyncio.run(scenario())

    def test_zero_ttl_disables_caching_but_keeps_downgrade(self):
        async def scenario():
            call = FakeCall()
            cache = CACHE.MemberInfoCache(ttl=0, clock=FakeClock())
            data = {'group_id': 1, 'user_id': 2, 'no_cache': True}
            await CACHE.lookup(object(), call, data, cache=cache)
            await CACHE.lookup(object(), call, data, cache=cache)
            self.assertEqual(len(call.calls), 2)
            self.assertEqual(call.calls[1][1]['no_cache'], False)
            self.assertEqual(cache.stats()['entries'], 0)

        asyncio.run(scenario())

    def test_ttl_environment_fallbacks(self):
        with mock.patch.dict(os.environ, {'CS_MEMBER_INFO_CACHE_TTL': '30'}):
            self.assertEqual(CACHE.cache_ttl(), 30.0)
        with mock.patch.dict(os.environ, {'CS_MEMBER_INFO_CACHE_TTL': 'not-a-number'}):
            self.assertEqual(CACHE.cache_ttl(), CACHE.DEFAULT_TTL)
        with mock.patch.dict(os.environ, {'CS_MEMBER_INFO_CACHE_TTL': '-5'}):
            self.assertEqual(CACHE.cache_ttl(), 0.0)
        with mock.patch.dict(os.environ, {'CS_MEMBER_INFO_CACHE_TTL': '999999'}):
            self.assertEqual(CACHE.cache_ttl(), 3600.0)
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertEqual(CACHE.cache_ttl(), CACHE.DEFAULT_TTL)

    def test_install_wraps_call_api_once_and_routes_member_queries(self):
        async def scenario():
            from nonebot.adapters.onebot.v11 import Bot

            original = Bot.call_api
            calls = []

            async def fake_call_api(self, api, **data):
                calls.append((api, dict(data)))
                return {'card': '名片'}

            Bot.call_api = fake_call_api
            try:
                CACHE.install()
                wrapped = Bot.call_api
                CACHE.install()
                self.assertIs(Bot.call_api, wrapped)
                result = await wrapped(
                    object(), 'get_group_member_info', group_id=1, user_id=2, no_cache=True)
                self.assertEqual(result['card'], '名片')
                self.assertEqual(calls, [('get_group_member_info',
                                          {'group_id': 1, 'user_id': 2, 'no_cache': False})])
                self.assertEqual(CACHE.stats()['misses'], 1)
            finally:
                Bot.call_api = original

        asyncio.run(scenario())
        CACHE._installed = False
        CACHE._cache = None


if __name__ == '__main__':
    unittest.main()
