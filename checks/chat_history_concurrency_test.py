"""Offline checks for chat_history per-group serialisation and DB-free CPU work.

Uses an isolated temporary SQLite database only.  No production database, real
QQ group, network call or git command is used by this check.
"""
from __future__ import annotations

import asyncio
import json
import tempfile
import threading
import unittest
from pathlib import Path
import sys

import msgpack
import nonebot

ROOT = Path(__file__).parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

_TEMP_DIR = tempfile.TemporaryDirectory(prefix="csbot-chat-history-")
_DB_PATH = Path(_TEMP_DIR.name) / "chat_history.sqlite3"
nonebot.init(
    _env_file=None,
    driver="~fastapi",
    cs_database=f"sqlite+aiosqlite:///{_DB_PATH.as_posix()}",
    cs_mysteam_id=0,
    cs_wmtoken="unused-test-token",
)
for _plugin in ("models", "utils", "chat_history"):
    assert nonebot.load_plugin(ROOT / "plugins" / _plugin) is not None

from sqlalchemy import func, select

from plugins import chat_history as CH
from plugins import utils as UTILS
from plugins.models import (
    Base,
    ChatChunkIndex,
    ChatChunkMessage,
    ChatMessageIndex,
    ChatReplyEdge,
    ChatRetrievalSpan,
    ChatTokenLexicon,
    GroupMsg,
)


class Tracker:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.active_sessions = 0
        self.max_active_sessions = 0
        self.cpu_active = 0
        self.max_cpu_active = 0
        self.cpu_calls = 0
        self.cpu_calls_with_sessions: list[int] = []
        self.layout_rounds = 0
        self.lexicon_cpu_calls = 0
        self.lexicon_calls_with_sessions: list[int] = []
        self.cpu_started = asyncio.Event()

    def session_opened(self) -> None:
        self.active_sessions += 1
        self.max_active_sessions = max(self.max_active_sessions, self.active_sessions)

    def session_closed(self) -> None:
        self.active_sessions -= 1

    def cpu_enter(self) -> None:
        self.cpu_active += 1
        self.max_cpu_active = max(self.max_cpu_active, self.cpu_active)
        self.cpu_calls += 1
        self.cpu_calls_with_sessions.append(self.active_sessions)
        self.cpu_started.set()

    def cpu_exit(self) -> None:
        self.cpu_active -= 1

    def lexicon_cpu_enter(self) -> None:
        self.lexicon_cpu_calls += 1
        self.lexicon_calls_with_sessions.append(self.active_sessions)


class TrackedSession:
    def __init__(self, inner, tracker: Tracker) -> None:
        self._inner = inner
        self._tracker = tracker

    async def __aenter__(self):
        self._tracker.session_opened()
        try:
            return await self._inner.__aenter__()
        except BaseException:
            self._tracker.session_closed()
            raise

    async def __aexit__(self, *exc):
        try:
            return await self._inner.__aexit__(*exc)
        finally:
            self._tracker.session_closed()


class ChatHistoryConcurrencyTests(unittest.IsolatedAsyncioTestCase):
    _TABLE_MODELS = (
        ChatMessageIndex,
        ChatChunkIndex,
        ChatChunkMessage,
        ChatRetrievalSpan,
        ChatTokenLexicon,
        ChatReplyEdge,
        GroupMsg,
    )

    async def asyncSetUp(self) -> None:
        tables = [model.__table__ for model in self._TABLE_MODELS]
        async with UTILS.engine.begin() as conn:
            await conn.run_sync(
                lambda sync_conn: Base.metadata.drop_all(sync_conn, tables=tables, checkfirst=True)
            )
            await conn.run_sync(
                lambda sync_conn: Base.metadata.create_all(sync_conn, tables=tables)
            )
        CH.db._group_states.clear()
        CH.db._lexicon_cache.clear()
        self._restores = []

    async def asyncTearDown(self) -> None:
        for restore in reversed(self._restores):
            restore()
        self._restores.clear()

    def _track(self, tracker: Tracker, *, chunk_delay: float = 0.0, span_delay: float = 0.0) -> None:
        original_factory = CH.async_session_factory
        original_layout = CH._build_index_layouts
        original_chunk = CH._chunk_features_async
        original_span = CH._span_features_async
        original_stats = CH._lexicon_stats_async
        original_select = CH._select_lexicon_terms_async

        tracked_factory = lambda: TrackedSession(UTILS.async_session_factory(), tracker)
        CH.async_session_factory = tracked_factory
        self._restores.append(lambda: setattr(CH, "async_session_factory", original_factory))

        def layout(rows):
            with tracker.lock:
                tracker.layout_rounds += 1
            return original_layout(rows)

        CH._build_index_layouts = layout
        self._restores.append(lambda: setattr(CH, "_build_index_layouts", original_layout))

        async def chunk_features(text):
            tracker.cpu_enter()
            try:
                if chunk_delay:
                    await asyncio.sleep(chunk_delay)
                return await original_chunk(text)
            finally:
                tracker.cpu_exit()

        CH._chunk_features_async = chunk_features
        self._restores.append(lambda: setattr(CH, "_chunk_features_async", original_chunk))

        async def span_features(text, lexicon_terms):
            tracker.cpu_enter()
            try:
                if span_delay:
                    await asyncio.sleep(span_delay)
                return await original_span(text, lexicon_terms)
            finally:
                tracker.cpu_exit()

        CH._span_features_async = span_features
        self._restores.append(lambda: setattr(CH, "_span_features_async", original_span))

        async def lexicon_stats(*args):
            tracker.lexicon_cpu_enter()
            return await original_stats(*args)

        CH._lexicon_stats_async = lexicon_stats
        self._restores.append(lambda: setattr(CH, "_lexicon_stats_async", original_stats))

        async def select_terms(*args):
            tracker.lexicon_cpu_enter()
            return await original_select(*args)

        CH._select_lexicon_terms_async = select_terms
        self._restores.append(lambda: setattr(CH, "_select_lexicon_terms_async", original_select))

    async def _seed_index_messages(
        self,
        group_id: str,
        count: int,
        *,
        start_ts: int = 10_000,
        text: str = "alpha beta gamma",
        record_id_base: int = 1_000,
    ) -> list[int]:
        ids: list[int] = []
        async with UTILS.async_session_factory() as session:
            async with session.begin():
                for i in range(count):
                    record_id = record_id_base + i
                    ids.append(record_id)
                    session.add(ChatMessageIndex(
                        record_id=record_id,
                        mid=record_id,
                        group_id=group_id,
                        user_id="42",
                        timestamp=start_ts + i,
                        plain_text=f"{text} message {i}",
                        normalized_text=f"{text} message {i}".lower(),
                        mentioned_uids="[]",
                        reply_to_record_id=None,
                        reply_to_mid=None,
                        has_image=False,
                        image_summaries="[]",
                        segment_types='["text"]',
                        primary_chunk_id=None,
                    ))
        return ids

    async def _seed_raw_messages(
        self,
        group_id: str,
        count: int,
        *,
        start_ts: int = 20_000,
    ) -> list[int]:
        ids: list[int] = []
        async with UTILS.async_session_factory() as session:
            async with session.begin():
                for i in range(count):
                    record_id = 2_000 + i
                    ids.append(record_id)
                    message = GroupMsg(
                        mid=record_id,
                        sid=f"group_{group_id}_{100 + i}",
                        timestamp=start_ts + i,
                        data=msgpack.packb([
                            ["text", f"concurrent alpha beta message {i}"],
                        ]),
                    )
                    message.id = record_id
                    session.add(message)
        return ids

    def _record_impl_starts(self):
        recorded: list[int] = []
        original = CH.db._rebuild_group_indexes_impl

        async def wrapper(group_id, start_time=0, progress_callback=None):
            recorded.append(start_time)
            return await original(group_id, start_time, progress_callback)

        CH.db._rebuild_group_indexes_impl = wrapper
        self._restores.append(lambda: delattr(CH.db, "_rebuild_group_indexes_impl"))
        return recorded

    async def _assert_complete_index(self, group_id: str, expected_messages: int) -> None:
        async with UTILS.async_session_factory() as session:
            rows = list((await session.scalars(
                select(ChatMessageIndex).where(ChatMessageIndex.group_id == group_id)
            )).all())
            chunks = list((await session.scalars(
                select(ChatChunkIndex).where(ChatChunkIndex.group_id == group_id)
            )).all())
            links = list((await session.scalars(
                select(ChatChunkMessage).where(ChatChunkMessage.chunk_id.in_(
                    select(ChatChunkIndex.id).where(ChatChunkIndex.group_id == group_id)
                ))
            )).all())
            spans = list((await session.scalars(
                select(ChatRetrievalSpan).where(ChatRetrievalSpan.group_id == group_id)
            )).all())
        self.assertEqual(len(rows), expected_messages)
        self.assertTrue(all(row.primary_chunk_id is not None for row in rows))
        self.assertEqual(len(links), expected_messages)
        self.assertTrue(chunks)
        self.assertTrue(spans)
        chunk_ids = {chunk.id for chunk in chunks}
        for span in spans:
            self.assertTrue({int(value) for value in json.loads(span.chunk_ids)} <= chunk_ids)
            self.assertTrue(json.loads(span.message_ids))

    async def test_concurrent_rebuilds_serialise_and_coalesce(self) -> None:
        group_id = "900000001"
        await self._seed_index_messages(group_id, 30, start_ts=10_000)
        tracker = Tracker()
        self._track(tracker, chunk_delay=0.05, span_delay=0.02)
        recorded = self._record_impl_starts()

        first = asyncio.create_task(
            CH.db.rebuild_group_indexes(group_id, 10_000, coalesce=True)
        )
        await asyncio.wait_for(tracker.cpu_started.wait(), 5)
        waiting = [
            asyncio.create_task(
                CH.db.rebuild_group_indexes(group_id, start_time, coalesce=True)
            )
            for start_time in (10_002, 10_001, 10_005)
        ]
        await asyncio.gather(*waiting)
        self.assertFalse(first.done())
        await first

        self.assertEqual(tracker.layout_rounds, 2)
        self.assertEqual(recorded, [10_000, 10_001])
        self.assertEqual(tracker.max_cpu_active, 1)
        self.assertLessEqual(tracker.max_active_sessions, 1)
        self.assertTrue(all(count == 0 for count in tracker.cpu_calls_with_sessions))
        await self._assert_complete_index(group_id, 30)

    async def test_explicit_rebuild_waits_and_runs_its_own_request(self) -> None:
        group_id = "900000002"
        await self._seed_index_messages(group_id, 12, start_ts=20_000)
        tracker = Tracker()
        self._track(tracker, chunk_delay=0.15)
        recorded = self._record_impl_starts()

        first = asyncio.create_task(
            CH.db.rebuild_group_indexes(group_id, 20_000, coalesce=True)
        )
        await asyncio.wait_for(tracker.cpu_started.wait(), 5)
        progress: list[tuple[str, int, int | None]] = []
        explicit = asyncio.create_task(
            CH.db.rebuild_group_indexes(
                group_id,
                20_000,
                progress_callback=lambda *parts: progress.append(parts),
                coalesce=True,
            )
        )
        await asyncio.sleep(0.02)
        self.assertFalse(explicit.done())
        live = asyncio.create_task(
            CH.db.rebuild_group_indexes(group_id, 20_003, coalesce=True)
        )
        await live
        await first
        await explicit

        self.assertEqual(recorded, [20_000, 20_000, 20_003])
        self.assertEqual(tracker.layout_rounds, 3)
        self.assertEqual(tracker.max_cpu_active, 1)
        self.assertTrue(any(stage == "chunks" for stage, _current, _total in progress))
        await self._assert_complete_index(group_id, 12)

    async def test_concurrent_explicit_rebuilds_do_not_overlap(self) -> None:
        group_id = "900000005"
        await self._seed_index_messages(group_id, 12, start_ts=50_000)
        tracker = Tracker()
        self._track(tracker, chunk_delay=0.05)
        recorded = self._record_impl_starts()

        await asyncio.gather(
            CH.db.rebuild_group_indexes(group_id, 50_000, coalesce=False),
            CH.db.rebuild_group_indexes(group_id, 50_001, coalesce=False),
        )

        self.assertEqual(sorted(recorded), [50_000, 50_001])
        self.assertEqual(tracker.layout_rounds, 2)
        self.assertLessEqual(tracker.max_active_sessions, 1)
        self.assertEqual(tracker.max_cpu_active, 1)
        await self._assert_complete_index(group_id, 12)

    async def test_cpu_callbacks_run_without_open_sessions(self) -> None:
        group_id = "900000003"
        await self._seed_index_messages(group_id, 4, start_ts=30_000, text="alpha beta")
        tracker = Tracker()
        self._track(tracker)

        await CH.db.rebuild_group_indexes(group_id, 0, coalesce=False)

        self.assertGreater(tracker.cpu_calls, 0)
        self.assertTrue(all(count == 0 for count in tracker.cpu_calls_with_sessions))
        self.assertGreater(tracker.lexicon_cpu_calls, 0)
        self.assertTrue(all(count == 0 for count in tracker.lexicon_calls_with_sessions))

        enabled = await CH.db.update_group_lexicon(
            group_id, start_time=0, replace=True, coalesce=False
        )
        async with UTILS.async_session_factory() as session:
            enabled_rows = await session.scalar(
                select(func.count()).select_from(ChatTokenLexicon).where(
                    ChatTokenLexicon.group_id == group_id,
                    ChatTokenLexicon.enabled == True,
                )
            )
        self.assertEqual(enabled, enabled_rows)
        await self._assert_complete_index(group_id, 4)

    async def test_rebuild_all_reports_progress_and_completes(self) -> None:
        group_ids = ("900000006", "900000007")
        for offset, group_id in enumerate(group_ids):
            await self._seed_index_messages(
                group_id, 3, start_ts=60_000, record_id_base=1_000 + offset * 1_000
            )
        tracker = Tracker()
        self._track(tracker)
        progress: list[tuple[str, int, int | None]] = []

        await CH.db.rebuild_all_group_indexes(
            progress_callback=lambda *parts: progress.append(parts)
        )

        self.assertEqual(progress, [
            ("chunks_spans", 0, 2),
            ("chunks_spans", 1, 2),
            ("chunks_spans", 2, 2),
        ])
        self.assertLessEqual(tracker.max_active_sessions, 1)
        for group_id in group_ids:
            await self._assert_complete_index(group_id, 3)

    async def test_concurrent_live_messages_finish_complete_index(self) -> None:
        group_id = "900000004"
        raw_ids = await self._seed_raw_messages(group_id, 8, start_ts=40_000)
        tracker = Tracker()
        self._track(tracker, chunk_delay=0.03, span_delay=0.02)

        await asyncio.gather(
            *(CH.db.index_group_message(record_id) for record_id in raw_ids)
        )

        self.assertEqual(tracker.max_cpu_active, 1)
        self.assertTrue(all(count == 0 for count in tracker.cpu_calls_with_sessions))
        await self._assert_complete_index(group_id, len(raw_ids))


def tearDownModule() -> None:
    try:
        asyncio.run(UTILS.engine.dispose())
    finally:
        _TEMP_DIR.cleanup()


if __name__ == "__main__":
    unittest.main()
