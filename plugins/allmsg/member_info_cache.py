"""Collapse duplicate ``get_group_member_info`` refreshes into one shared cache.

``nonebot_plugin_uninfo`` resolves a group-member record for every group
message because ``nonebot_plugin_memes`` evaluates a session-based permission
before its rule, and ``plugins/allmsg`` snapshots one display name per ``@``.
Every ``no_cache=True`` lookup asked LLBot to re-read the member and wait on a
PMHQ raw-OIDB enrichment that cannot answer on QQ 52892, so the same work was
repeated on each message and could stack up for minutes.

The shared cache keeps permission checks and display-name snapshots working
while cutting that traffic: a successful record is reused for a short TTL,
concurrent lookups of the same member share a single upstream call, failures
are never cached, and an explicit ``no_cache=False`` query still bypasses the
cache.  Only the forced-refresh flag of a ``no_cache=True`` call is dropped
upstream, because the forced path is the wasteful one on this build; role
checks keep using the event sender and are unaffected.
"""
from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import Mapping
import math
import os
import time
from typing import Any, Awaitable, Callable

API = 'get_group_member_info'
TTL_ENV = 'CS_MEMBER_INFO_CACHE_TTL'
DEFAULT_TTL = 300.0
MAX_ENTRIES = 1024

Key = tuple[str, str, str]


def cache_ttl() -> float:
    """Seconds a successful member record may be reused; 0 disables caching."""
    raw = os.getenv(TTL_ENV, '').strip()
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return DEFAULT_TTL
    if not math.isfinite(value):
        return DEFAULT_TTL
    return min(3600.0, max(0.0, value))


class MemberInfoCache:
    """TTL cache with in-flight coalescing; one entry per bot/group/user."""

    def __init__(self, ttl: float | None = None, *,
                 clock: Callable[[], float] = time.monotonic,
                 max_entries: int = MAX_ENTRIES):
        self.ttl = cache_ttl() if ttl is None else max(0.0, float(ttl))
        self._clock = clock
        self._max_entries = max(1, int(max_entries))
        self._entries: OrderedDict[Key, tuple[float, dict[str, Any]]] = OrderedDict()
        self._inflight: dict[Key, asyncio.Task] = {}
        self.hits = 0
        self.misses = 0
        self.coalesced = 0
        self.failures = 0

    def stats(self) -> dict[str, int]:
        return {'hits': self.hits, 'misses': self.misses,
                'coalesced': self.coalesced, 'failures': self.failures,
                'entries': len(self._entries), 'inflight': len(self._inflight)}

    def clear(self) -> None:
        self._entries.clear()

    async def resolve(self, key: Key,
                      fetch: Callable[[], Awaitable[Any]]) -> Any:
        """Return a fresh record from cache or run one shared upstream call."""
        if self.ttl > 0:
            cached = self._entries.get(key)
            if cached is not None:
                expires_at, value = cached
                if self._clock() < expires_at:
                    self._entries.move_to_end(key)
                    self.hits += 1
                    return dict(value)
                del self._entries[key]
        task = self._inflight.get(key)
        if task is None:
            self.misses += 1
            task = asyncio.ensure_future(fetch())
            self._inflight[key] = task

            def settle(done: asyncio.Task, key: Key = key) -> None:
                if self._inflight.get(key) is done:
                    self._inflight.pop(key, None)
                if done.cancelled():
                    return
                if done.exception() is not None:
                    self.failures += 1

            task.add_done_callback(settle)
        else:
            self.coalesced += 1
        value = await asyncio.shield(task)
        if self.ttl > 0 and isinstance(value, Mapping):
            self._remember(key, value)
        return dict(value) if isinstance(value, Mapping) else value

    def _remember(self, key: Key, value: Mapping) -> None:
        self._entries[key] = (self._clock() + self.ttl, dict(value))
        self._entries.move_to_end(key)
        while len(self._entries) > self._max_entries:
            self._entries.popitem(last=False)


def member_key(data: Mapping[str, Any], bot_id: Any = None) -> Key | None:
    """One cache entry per bot, group and user; missing ids stay passthrough."""
    group_id, user_id = data.get('group_id'), data.get('user_id')
    if group_id is None or user_id is None:
        return None
    return ('' if bot_id is None else str(bot_id), str(group_id), str(user_id))


async def lookup(bot, call, data: Mapping[str, Any], *,
                 cache: MemberInfoCache) -> Any:
    """Route one ``get_group_member_info`` call through ``cache``.

    ``call`` is the unwrapped ``Bot.call_api``; an explicit non-forced query is
    passed through untouched so membership checks still observe upstream truth.
    """
    key = member_key(data, getattr(bot, 'self_id', None))
    if not data.get('no_cache') or key is None:
        return await call(bot, API, **data)

    async def fetch() -> Any:
        return await call(bot, API, **{**data, 'no_cache': False})

    return await cache.resolve(key, fetch)


_cache: MemberInfoCache | None = None
_installed = False


def install() -> None:
    """Wrap ``Bot.call_api`` once so every caller shares the member cache."""
    global _cache, _installed
    if _installed:
        return
    from nonebot.adapters.onebot.v11 import Bot

    original = getattr(Bot, 'call_api', None)
    if original is None:
        # Isolated checks may substitute a bare Bot class without an API surface.
        return
    _cache = MemberInfoCache()

    async def cached_call(self, api: str, **data: Any) -> Any:
        if api != API:
            return await original(self, api, **data)
        return await lookup(self, original, data, cache=_cache)

    Bot.call_api = cached_call
    _installed = True


def stats() -> dict[str, int]:
    """Snapshot for operators/tests; empty until :func:`install` ran."""
    return _cache.stats() if _cache is not None else {}
