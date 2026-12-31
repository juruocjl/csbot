#!/usr/bin/env python3
"""Offline checks for `[reply:record_id]` outbound replies and peer-bot calls.

Uses only a temporary local SQLite database and in-process stubs; it never
connects to the production database, the network or a real QQ group.
"""
from __future__ import annotations

import ast
import contextlib
import re
import sys
import tempfile
import types
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

import nonebot

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

_TEMP_DIR = tempfile.TemporaryDirectory(prefix="csbot-reply-outbound-")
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

from nonebot.adapters.onebot.v11 import Message, MessageSegment
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ai_runtime.reply_outbound import (
    INT32_MAX,
    INT32_MIN,
    OutboundReplyPlan,
    ParsedOutboundReply,
    extract_leading_reply,
    is_valid_int32,
    resolve_outbound_reply,
)
from plugins import chat_history as CH
from plugins.models import GroupMsg
from plugins.utils.forward import (
    DEFAULT_DIRECT_TEXT_CHUNK_CHARS,
    ForwardDeliveryUnknown,
    should_forward_text,
)

PLUGIN_PATH = ROOT / "plugins" / "cs_ai" / "__init__.py"
CHAT_HISTORY_PATH = ROOT / "plugins" / "chat_history" / "__init__.py"


class ExtractLeadingReplyTest(unittest.TestCase):
    def test_standard_marker_strips_marker_and_space(self) -> None:
        parsed = extract_leading_reply("[reply:643100] 传话 xxx")
        self.assertIsInstance(parsed, ParsedOutboundReply)
        self.assertEqual(parsed.target_ids, (643100,))
        self.assertEqual(parsed.body, "传话 xxx")
        self.assertEqual(parsed.raw_text, "[reply:643100] 传话 xxx")

    def test_fullwidth_colon_uppercase_and_leading_spaces(self) -> None:
        for text, body in (
            ("[reply：643100]传话", "传话"),
            ("[REPLY:643100]传话", "传话"),
            ("  [reply:643100]   传话", "传话"),
        ):
            with self.subTest(text=text):
                parsed = extract_leading_reply(text)
                self.assertEqual(parsed.target_ids, (643100,))
                self.assertEqual(parsed.body, body)

    def test_newline_separator_and_internal_layout_are_preserved(self) -> None:
        parsed = extract_leading_reply("[reply:643100]\n传话\n\n第二段")
        self.assertEqual(parsed.target_ids, (643100,))
        self.assertEqual(parsed.body, "传话\n\n第二段")
        parsed = extract_leading_reply("[reply:643100] \n 传话")
        self.assertEqual(parsed.body, "传话")

    def test_negative_mid_is_parsed(self) -> None:
        parsed = extract_leading_reply("[reply:-512482735]传话")
        self.assertEqual(parsed.target_ids, (-512482735,))
        self.assertEqual(parsed.body, "传话")

    def test_marker_only_counts_at_the_very_beginning(self) -> None:
        after_at = extract_leading_reply("[at:123][reply:643100]传话")
        self.assertEqual(after_at.target_ids, ())
        self.assertEqual(after_at.body, "[at:123][reply:643100]传话")
        combined = extract_leading_reply("[reply:643100][at:123]传话")
        self.assertEqual(combined.target_ids, (643100,))
        self.assertEqual(combined.body, "[at:123]传话")

    def test_consecutive_leading_markers_keep_their_order(self) -> None:
        parsed = extract_leading_reply("[reply:1][reply:2]\n传话")
        self.assertEqual(parsed.target_ids, (1, 2))
        self.assertEqual(parsed.body, "传话")

    def test_marker_inside_body_is_untouched(self) -> None:
        parsed = extract_leading_reply("传话 [reply:123]")
        self.assertEqual(parsed.target_ids, ())
        self.assertEqual(parsed.body, "传话 [reply:123]")

    def test_pure_marker_has_empty_body(self) -> None:
        parsed = extract_leading_reply("[reply:643100]")
        self.assertEqual(parsed.target_ids, (643100,))
        self.assertEqual(parsed.body, "")


class Int32Test(unittest.TestCase):
    def test_signed_32_bit_bounds(self) -> None:
        for value in (INT32_MIN, -1, 0, 1, INT32_MAX):
            with self.subTest(value=value):
                self.assertTrue(is_valid_int32(value))
        for value in (INT32_MIN - 1, INT32_MAX + 1, True, False, 1.0, "1", None):
            with self.subTest(value=value):
                self.assertFalse(is_valid_int32(value))


class ResolveOutboundReplyTest(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def _lookup(mapping):
        calls: list[tuple[str, int]] = []

        async def lookup(group_id: str, target_id: int):
            calls.append((group_id, target_id))
            return mapping.get((group_id, target_id))

        return lookup, calls

    async def test_no_marker_keeps_default_plan(self) -> None:
        lookup, calls = self._lookup({})
        plan = await resolve_outbound_reply(
            "普通回复",
            group_id="123",
            default_reply_mid=777,
            has_images=False,
            has_image_notes=False,
            lookup_mid=lookup,
        )
        self.assertIsInstance(plan, OutboundReplyPlan)
        self.assertFalse(plan.explicit_reply)
        self.assertEqual(plan.reply_mid, 777)
        self.assertTrue(plan.include_requester_at)
        self.assertTrue(plan.allow_forward)
        self.assertEqual(plan.body, "普通回复")
        self.assertEqual(plan.invalid_targets, ())
        self.assertEqual(calls, [])

    async def test_valid_target_drops_requester_at_and_forward(self) -> None:
        lookup, calls = self._lookup({("123", 643100): -512482735})
        plan = await resolve_outbound_reply(
            "[reply:643100] 传话 抱歉",
            group_id="123",
            default_reply_mid=777,
            has_images=False,
            has_image_notes=False,
            lookup_mid=lookup,
        )
        self.assertTrue(plan.explicit_reply)
        self.assertEqual(plan.reply_mid, -512482735)
        self.assertFalse(plan.include_requester_at)
        self.assertFalse(plan.allow_forward)
        self.assertEqual(plan.body, "传话 抱歉")
        self.assertEqual(plan.invalid_targets, ())
        self.assertEqual(calls, [("123", 643100)])

    async def test_pure_marker_with_image_or_notes_is_explicit(self) -> None:
        for flags in ({"has_images": True, "has_image_notes": False},
                      {"has_images": False, "has_image_notes": True}):
            with self.subTest(flags=flags):
                lookup, _ = self._lookup({("123", 643100): 444})
                plan = await resolve_outbound_reply(
                    "[reply:643100]",
                    group_id="123",
                    default_reply_mid=777,
                    lookup_mid=lookup,
                    **flags,
                )
                self.assertTrue(plan.explicit_reply)
                self.assertEqual(plan.reply_mid, 444)
                self.assertEqual(plan.body, "")
                self.assertFalse(plan.include_requester_at)
                self.assertFalse(plan.allow_forward)

    async def test_pure_marker_without_content_falls_back(self) -> None:
        lookup, calls = self._lookup({("123", 643100): 444})
        plan = await resolve_outbound_reply(
            "[reply:643100]",
            group_id="123",
            default_reply_mid=777,
            has_images=False,
            has_image_notes=False,
            lookup_mid=lookup,
        )
        self.assertFalse(plan.explicit_reply)
        self.assertEqual(plan.reply_mid, 777)
        self.assertTrue(plan.include_requester_at)
        self.assertTrue(plan.allow_forward)
        self.assertEqual(plan.body, "[reply:643100]")
        self.assertEqual(plan.invalid_targets, ())
        self.assertEqual(calls, [])

    async def test_cross_group_target_is_stripped_and_falls_back(self) -> None:
        lookup, calls = self._lookup({})
        plan = await resolve_outbound_reply(
            "[reply:999999]传话 抱歉",
            group_id="123",
            default_reply_mid=777,
            has_images=False,
            has_image_notes=False,
            lookup_mid=lookup,
        )
        self.assertFalse(plan.explicit_reply)
        self.assertEqual(plan.reply_mid, 777)
        self.assertTrue(plan.include_requester_at)
        self.assertTrue(plan.allow_forward)
        self.assertEqual(plan.body, "传话 抱歉")
        self.assertEqual(plan.invalid_targets, (999999,))
        self.assertEqual(calls, [("123", 999999)])

    async def test_int32_overflow_is_skipped_without_lookup(self) -> None:
        lookup, calls = self._lookup({})
        plan = await resolve_outbound_reply(
            "[reply:2147483648]传话",
            group_id="123",
            default_reply_mid=777,
            has_images=False,
            has_image_notes=False,
            lookup_mid=lookup,
        )
        self.assertFalse(plan.explicit_reply)
        self.assertEqual(plan.body, "传话")
        self.assertEqual(plan.invalid_targets, (2147483648,))
        self.assertEqual(calls, [])

    async def test_multiple_targets_use_first_valid_hit(self) -> None:
        lookup, calls = self._lookup({("123", 222): 333})
        plan = await resolve_outbound_reply(
            "[reply:2147483648][reply:111][reply:222]传话",
            group_id="123",
            default_reply_mid=777,
            has_images=False,
            has_image_notes=False,
            lookup_mid=lookup,
        )
        self.assertTrue(plan.explicit_reply)
        self.assertEqual(plan.reply_mid, 333)
        self.assertEqual(plan.body, "传话")
        self.assertEqual(calls, [("123", 111), ("123", 222)])

    async def test_negative_mid_candidate_is_looked_up(self) -> None:
        lookup, calls = self._lookup({("123", -512482735): 888})
        plan = await resolve_outbound_reply(
            "[reply:-512482735]传话",
            group_id="123",
            default_reply_mid=None,
            has_images=False,
            has_image_notes=False,
            lookup_mid=lookup,
        )
        self.assertTrue(plan.explicit_reply)
        self.assertEqual(plan.reply_mid, 888)
        self.assertEqual(calls, [("123", -512482735)])


class ChatHistoryResolveReplyMidTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        async with self.engine.begin() as connection:
            await connection.run_sync(GroupMsg.__table__.create)
        self.patch = patch.object(CH, "async_session_factory", self.sessions)
        self.patch.start()
        self.db = CH.db

    async def asyncTearDown(self) -> None:
        self.patch.stop()
        await self.engine.dispose()

    async def _add(self, *, record_id: int, group_id: str, mid: int,
                   timestamp: int = 100, uid: str = "456") -> None:
        async with self.sessions() as session:
            message = GroupMsg(
                mid=mid,
                sid=f"group_{group_id}_{uid}",
                timestamp=timestamp,
                data=b"",
            )
            message.id = record_id
            session.add(message)
            await session.commit()

    async def test_record_id_primary_hit_returns_qq_mid(self) -> None:
        await self._add(record_id=643100, group_id="123", mid=-512482735)
        self.assertEqual(await self.db.resolve_reply_mid("123", 643100), -512482735)

    async def test_record_id_from_other_group_returns_none(self) -> None:
        await self._add(record_id=643101, group_id="999", mid=111)
        self.assertIsNone(await self.db.resolve_reply_mid("123", 643101))

    async def test_similar_group_prefixes_never_cross(self) -> None:
        await self._add(record_id=643102, group_id="1234", mid=222)
        await self._add(record_id=643103, group_id="123", mid=333)
        self.assertIsNone(await self.db.resolve_reply_mid("123", 643102))
        self.assertIsNone(await self.db.resolve_reply_mid("1234", 643103))
        self.assertEqual(await self.db.resolve_reply_mid("1234", 643102), 222)

    async def test_mid_fallback_in_group_returns_latest_target_mid(self) -> None:
        await self._add(record_id=7001, group_id="123", mid=-777, timestamp=100)
        await self._add(record_id=7002, group_id="123", mid=-777, timestamp=200)
        await self._add(record_id=7003, group_id="999", mid=-777, timestamp=300)
        self.assertEqual(await self.db.resolve_reply_mid("123", -777), -777)

    async def test_cross_group_mid_returns_none(self) -> None:
        await self._add(record_id=7010, group_id="999", mid=-888)
        self.assertIsNone(await self.db.resolve_reply_mid("123", -888))

    async def test_primary_record_id_wins_over_mid_fallback(self) -> None:
        await self._add(record_id=555, group_id="123", mid=888)
        await self._add(record_id=556, group_id="123", mid=555)
        self.assertEqual(await self.db.resolve_reply_mid("123", 555), 888)

    async def test_out_of_int32_and_empty_group_return_none(self) -> None:
        await self._add(record_id=7020, group_id="123", mid=999)
        self.assertIsNone(await self.db.resolve_reply_mid("123", 2147483648))
        self.assertIsNone(await self.db.resolve_reply_mid("123", -2147483649))
        self.assertIsNone(await self.db.resolve_reply_mid("", 7020))

    def test_source_wiring_and_newest_ordering(self) -> None:
        source = CHAT_HISTORY_PATH.read_text(encoding="utf-8")
        self.assertIn("async def resolve_reply_mid(", source)
        self.assertIn("is_valid_int32(target_id)", source)
        self.assertIn(
            "order_by(GroupMsg.timestamp.desc(), GroupMsg.id.desc())",
            source,
        )
        tree = ast.parse(source, filename=str(CHAT_HISTORY_PATH))
        manager = next(
            node for node in tree.body
            if isinstance(node, ast.ClassDef) and node.name == "DataManager"
        )
        self.assertTrue(
            any(
                isinstance(node, ast.AsyncFunctionDef)
                and node.name == "resolve_reply_mid"
                for node in manager.body
            )
        )


class _FakeStore:
    def __init__(self, rows):
        self._rows = list(rows)

    def rows(self, *args, **kwargs):
        return list(self._rows)

    def execute(self, *args, **kwargs):
        return False


class _FakeMediaCache:
    def __init__(self, data: bytes):
        self._data = data

    @contextlib.contextmanager
    def lease(self, digest):
        yield types.SimpleNamespace(read_bytes=lambda: self._data)


class _FakeChatHistoryDB:
    def __init__(self, mapping=None, *, reference=None, error=None):
        self.mapping = dict(mapping or {})
        self.reference = reference
        self.error = error
        self.lookup_calls: list[tuple[str, int]] = []

    async def resolve_reply_mid(self, group_id: str, target_id: int):
        self.lookup_calls.append((group_id, target_id))
        if self.error is not None:
            raise self.error
        return self.mapping.get((group_id, target_id))

    async def get_message_reference_by_mid(self, group_id: str, mid: int):
        return self.reference


def _load_reply_outbound_namespace():
    source = PLUGIN_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(PLUGIN_PATH))
    wanted = ("ai_ask2", "_render_at_segments")
    nodes = [
        node for node in tree.body
        if isinstance(node, (ast.AsyncFunctionDef, ast.FunctionDef))
        and node.name in wanted
    ]
    assert {node.name for node in nodes} == set(wanted)
    return source, nodes


class AiAsk2ReplyOutboundTest(unittest.IsolatedAsyncioTestCase):
    async def _run(self, ai_output: str, *, db=None, store_rows=(),
                   image_bytes: bytes = b"", orimsg=None, forward_ok=True):
        source, nodes = _load_reply_outbound_namespace()
        db = db if db is not None else _FakeChatHistoryDB()
        forward_calls: list[dict] = []
        direct_calls: list[dict] = []
        warnings: list[str] = []

        async def fake_forward(bot, group_id, text, *, prompt=None, prompt_user_id=None):
            forward_calls.append({
                "group_id": group_id,
                "text": text,
                "prompt": prompt,
                "prompt_user_id": prompt_user_id,
            })
            return forward_ok

        async def fake_send_group_image_reply(
            bot, group_id, text, *, images, prefix=None,
            render_segment=None, notes=(),
        ):
            direct_calls.append({
                "group_id": group_id,
                "text": text,
                "images": list(images),
                "prefix": prefix,
                "render_segment": render_segment,
                "notes": list(notes),
            })
            return None

        async def fake_ai_ask_main(uid, sid, persona, text, chat_id=None):
            return ai_output

        def warn(message, *args, **kwargs):
            warnings.append(str(message))

        namespace = {
            "uuid": uuid,
            "re": re,
            "Message": Message,
            "MessageSegment": MessageSegment,
            "Bot": object,
            "image_segment": lambda data: MessageSegment.image(data),
            "media_cache": lambda: _FakeMediaCache(image_bytes),
            "group_id_from_sid": lambda sid: str(sid).split("_")[1],
            "_format_ai_message": lambda msg, ids, names, rid=None: str(msg),
            "config": types.SimpleNamespace(cs_ai_engine="subprocess"),
            "logger": types.SimpleNamespace(
                info=lambda *a, **k: None,
                warning=warn,
                error=warn,
            ),
            "ai_ask_main": fake_ai_ask_main,
            "_should_forward_ai_result": lambda text: should_forward_text(
                text, min_chars=350, min_lines=6
            ),
            "_send_ai_forward_result": fake_forward,
            "send_group_image_reply": fake_send_group_image_reply,
            "ForwardDeliveryUnknown": ForwardDeliveryUnknown,
            "resolve_outbound_reply": resolve_outbound_reply,
            "DEFAULT_DIRECT_TEXT_CHUNK_CHARS": DEFAULT_DIRECT_TEXT_CHUNK_CHARS,
            "chat_history_db": db,
            "__package__": "plugins.cs_ai",
        }
        exec(
            compile(ast.Module(body=nodes, type_ignores=[]), str(PLUGIN_PATH), "exec"),
            namespace,
        )
        fake_store_module = types.ModuleType("ai_runtime.store")
        fake_store_module.state_store = lambda: _FakeStore(store_rows)
        with patch.dict(sys.modules, {"ai_runtime.store": fake_store_module}):
            response = await namespace["ai_ask2"](
                types.SimpleNamespace(),
                "456",
                "group_123_456",
                None,
                Message("提问"),
                orimsg if orimsg is not None else Message("提问"),
                chat_id="run-1",
            )
        return types.SimpleNamespace(
            response=response,
            db=db,
            forward_calls=forward_calls,
            direct_calls=direct_calls,
            warnings=warnings,
            source=source,
        )

    @staticmethod
    def _reference():
        return {"message_id": 9001, "text": "引用内容", "mentioned_names": {}}

    @staticmethod
    def _reply_orimsg(mid: int = 555):
        return MessageSegment.reply(mid) + Message("引用消息")

    @staticmethod
    def _segment_types(message: Message) -> list[str]:
        return [segment.type for segment in message]

    async def test_explicit_reply_short_text_has_quote_and_no_at(self) -> None:
        db = _FakeChatHistoryDB({("123", 643100): -512482735})
        result = await self._run("[reply:643100]传话 抱歉", db=db)
        message = result.response
        self.assertIsNotNone(message)
        self.assertEqual(self._segment_types(message), ["reply", "text"])
        self.assertEqual(str(message[0].data["id"]), "-512482735")
        self.assertEqual(message[1].data["text"], "传话 抱歉")
        self.assertNotIn("at", self._segment_types(message))
        self.assertEqual(result.forward_calls, [])
        self.assertEqual(result.direct_calls, [])
        self.assertEqual(db.lookup_calls, [("123", 643100)])

    async def test_explicit_reply_long_text_skips_forward(self) -> None:
        body = "长" * 500
        db = _FakeChatHistoryDB({("123", 643100): -512482735})
        result = await self._run(f"[reply:643100]{body}", db=db)
        message = result.response
        self.assertIsNotNone(message)
        self.assertEqual(self._segment_types(message), ["reply", "text"])
        self.assertEqual(str(message[0].data["id"]), "-512482735")
        self.assertEqual(message[1].data["text"], body)
        self.assertNotIn("at", self._segment_types(message))
        self.assertEqual(result.forward_calls, [])
        self.assertEqual(result.direct_calls, [])

    async def test_explicit_reply_very_long_text_uses_direct_chunks(self) -> None:
        body = "超" * 1600
        self.assertGreater(len(body), DEFAULT_DIRECT_TEXT_CHUNK_CHARS)
        db = _FakeChatHistoryDB({("123", 643100): -512482735})
        result = await self._run(f"[reply:643100]{body}", db=db)
        self.assertIsNone(result.response)
        self.assertEqual(result.forward_calls, [])
        self.assertEqual(len(result.direct_calls), 1)
        call = result.direct_calls[0]
        self.assertEqual(call["text"], body)
        self.assertEqual(call["images"], [])
        self.assertEqual(call["notes"], [])
        prefix = call["prefix"]
        self.assertIsInstance(prefix, MessageSegment)
        self.assertEqual(prefix.type, "reply")
        self.assertEqual(str(prefix.data["id"]), "-512482735")

    async def test_explicit_reply_with_image_prefix_is_reply_only(self) -> None:
        db = _FakeChatHistoryDB({("123", 643100): -512482735})
        result = await self._run(
            "[reply:643100]看图",
            db=db,
            store_rows=[{"digest": "d1", "caption": "看图"}],
            image_bytes=b"png-bytes",
        )
        self.assertIsNone(result.response)
        self.assertEqual(result.forward_calls, [])
        self.assertEqual(len(result.direct_calls), 1)
        call = result.direct_calls[0]
        self.assertEqual(call["text"], "看图")
        self.assertEqual(len(call["images"]), 1)
        self.assertEqual(call["images"][0][1], "")
        prefix = call["prefix"]
        self.assertEqual([segment.type for segment in prefix], ["reply"])
        self.assertEqual(str(prefix[0].data["id"]), "-512482735")
        self.assertFalse(any(segment.type == "at" for segment in prefix))

    async def test_invalid_target_is_stripped_and_default_reply_restored(self) -> None:
        db = _FakeChatHistoryDB({}, reference=self._reference())
        result = await self._run(
            "[reply:999999]传话 抱歉",
            db=db,
            orimsg=self._reply_orimsg(),
        )
        message = result.response
        self.assertIsNotNone(message)
        self.assertEqual(self._segment_types(message), ["reply", "at", "text", "text"])
        self.assertEqual(str(message[0].data["id"]), "555")
        self.assertEqual(str(message[1].data["qq"]), "456")
        self.assertEqual(message[2].data["text"], " ")
        self.assertEqual(message[3].data["text"], "传话 抱歉")
        self.assertNotIn("[reply:999999]", str(message))
        self.assertEqual(db.lookup_calls, [("123", 999999)])
        self.assertEqual(result.forward_calls, [])
        self.assertTrue(any("invalid reply targets" in item for item in result.warnings))

    async def test_no_marker_short_text_keeps_original_reply_and_at(self) -> None:
        db = _FakeChatHistoryDB({}, reference=self._reference())
        result = await self._run("普通回复", db=db, orimsg=self._reply_orimsg())
        message = result.response
        self.assertIsNotNone(message)
        self.assertEqual(self._segment_types(message), ["reply", "at", "text", "text"])
        self.assertEqual(str(message[0].data["id"]), "555")
        self.assertEqual(str(message[1].data["qq"]), "456")
        self.assertEqual(message[2].data["text"], " ")
        self.assertEqual(message[3].data["text"], "普通回复")
        self.assertEqual(db.lookup_calls, [])
        self.assertEqual(result.forward_calls, [])

    async def test_no_marker_long_text_still_uses_forward(self) -> None:
        body = "长" * 500
        db = _FakeChatHistoryDB({}, reference=self._reference())
        result = await self._run(body, db=db, orimsg=self._reply_orimsg())
        self.assertIsNone(result.response)
        self.assertEqual(len(result.forward_calls), 1)
        self.assertEqual(result.forward_calls[0]["text"], body)
        self.assertEqual(result.forward_calls[0]["prompt_user_id"], "456")
        self.assertEqual(result.direct_calls, [])

    async def test_lookup_failure_degrades_to_default_send(self) -> None:
        db = _FakeChatHistoryDB(error=RuntimeError("database down"))
        result = await self._run("[reply:643100]传话 抱歉", db=db)
        message = result.response
        self.assertIsNotNone(message)
        self.assertIsInstance(message, Message)
        self.assertIn("at", self._segment_types(message))
        self.assertIn("传话 抱歉", str(message))
        self.assertTrue(any("resolve reply target failed" in item for item in result.warnings))


if __name__ == "__main__":
    unittest.main()
