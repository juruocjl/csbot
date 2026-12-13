"""离线单测：统一长文合并转发、归档/索引兼容、群文件下载与合并转发阅读。

全部使用 Mock OneBot / Mock DB / 临时目录，不发真实 QQ 消息、不连生产库、
不启动 Docker。需要 Linux 才能验证的部分（真实沙箱挂载、symlink 检查）
由规划实例在线上复测。
"""
import ast
import asyncio
import base64
import importlib.util
import ipaddress
import json
import os
from io import BytesIO
from pathlib import Path
import re
import stat
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import msgpack

ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(ROOT))

from nonebot.adapters.onebot.v11 import Message, MessageSegment
from nonebot.adapters.onebot.v11.exception import NetworkError
from PIL import Image
from sqlalchemy.sql.elements import TextClause

from ai_runtime.media import MediaCache
import ai_runtime.group_media as MEDIA
from ai_runtime.group import GroupKnowledge
from ai_runtime.runner import (
    authorize_download_group_file,
    authorize_forward_media,
    image_suffix,
)


def load_module(name, relative_path):
    spec = importlib.util.spec_from_file_location(name, ROOT / relative_path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def load_inbound_media():
    """加载真实入站暂存模块，注册成 plugins.allmsg 子模块供延迟导入命中。"""
    name = "plugins.allmsg.inbound_media"
    module = sys.modules.get(name)
    if module is not None:
        return module
    spec = importlib.util.spec_from_file_location(
        name, ROOT / "plugins/allmsg/inbound_media.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def extract_function(relative_path, name, namespace):
    path = ROOT / relative_path
    tree = ast.parse(path.read_text(encoding="utf-8"))
    node = next(item for item in tree.body
                if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)) and item.name == name)
    module = ast.Module(body=[node], type_ignores=[])
    exec(compile(module, str(path), "exec"), namespace)
    return namespace[name]


FORWARD = load_module("csbot_forward_under_test", "plugins/utils/forward.py")
GUARD = load_module("csbot_output_guard_under_test", "plugins/cs_ai/output_guard.py")


class ParsedMessage:
    def __init__(self, **values):
        self.__dict__.update(values)


def load_parse_message_segments():
    from typing import Any, Iterable

    from ai_runtime.mentions import at_display_name, render_at

    def image_id_from_hash(value):
        text = str(value or "")
        return text[:16] if text else None

    namespace = {
        "at_display_name": at_display_name,
        "render_at": render_at,
        "image_id_from_hash": image_id_from_hash,
        "normalize_text": lambda text: str(text).lower(),
        "SPACE_RE": re.compile(r"\s+"),
        "ParsedMessage": ParsedMessage,
        "Iterable": Iterable,
        "Any": Any,
    }
    return extract_function("plugins/chat_history/__init__.py", "parse_message_segments", namespace)


def load_searchable_message():
    namespace = {"Message": Message, "MessageSegment": MessageSegment}
    function = extract_function("plugins/allmsg/outgoing.py", "searchable_message", namespace)
    return function


def load_insert_message(db):
    class FakeChatHistory:
        async def index_group_message(self, record_id):
            return None

    async def fake_at_names(bot, group_id, uids):
        return {}

    namespace = {
        "db": db,
        "chat_history_db": FakeChatHistory(),
        "get_image": lambda *a, **kw: None,
        "media_cache": lambda: None,
        "logger": None,
        "msgpack": msgpack,
        "random": __import__("random"),
        "hashlib": __import__("hashlib"),
        "at_display_name": lambda value: value,
        "_at_names": fake_at_names,
        "Bot": object,
        "Message": Message,
    }
    return extract_function("plugins/allmsg/__init__.py", "insert_message", namespace)


class FakeDB:
    def __init__(self):
        self.inserted = None

    async def get_id_by_mid(self, *args, **kwargs):
        return -1

    async def insert_groupmsg(self, mid, sid, timestamp, data):
        self.inserted = (mid, sid, timestamp, data)
        return 77

    async def touch_img_cache(self, hashval):
        return None


class ForwardPureLogicTest(unittest.TestCase):
    def test_should_forward_thresholds(self):
        should = FORWARD.should_forward_text
        self.assertFalse(should(""))
        self.assertFalse(should("   \n \n "))
        self.assertFalse(should("字" * 349))
        self.assertTrue(should("字" * 350))
        self.assertFalse(should("一行\n二行\n三行\n四行\n五行"))
        self.assertTrue(should("一行\n二行\n三行\n四行\n五行\n六行"))
        self.assertTrue(should("a" * 10, min_chars=10))
        self.assertFalse(should("a" * 10, min_lines=100))

    def test_split_keeps_headers_and_blank_line_groups(self):
        section = "= 高手榜 =" + "".join(f"\n第{i}名 玩家{i} 1.23" for i in range(20))
        other = "= 菜逼榜 =" + "".join(f"\n第{i}名 玩家{i} 0.45" for i in range(20))
        nodes = FORWARD.split_text_for_forward("\n\n".join([section, other]))
        self.assertGreaterEqual(len(nodes), 2)
        self.assertTrue(all(node.startswith("= ") for node in nodes))
        self.assertTrue(all(node.strip() for node in nodes))

    def test_split_long_line_prefers_sentence_end_and_keeps_text(self):
        text = "这是一个句子。" * 200
        nodes = FORWARD.split_text_for_forward(text, target_chars=100, max_chars=120)
        self.assertGreater(len(nodes), 1)
        self.assertTrue(all(len(node) <= 120 for node in nodes))
        self.assertTrue(all(node.endswith("。") for node in nodes))
        self.assertEqual("".join(nodes), text)

    def test_split_hard_cut_and_no_loss(self):
        text = "x" * 1300
        nodes = FORWARD.split_text_for_forward(text, max_chars=600)
        self.assertTrue(all(len(node) <= 600 for node in nodes))
        self.assertEqual("".join(nodes), text)

    def test_split_compresses_to_max_nodes_without_loss(self):
        blocks = [f"段落{i:02d}" + "字" * 96 for i in range(60)]
        text = "\n\n".join(blocks)
        nodes = FORWARD.split_text_for_forward(text, target_chars=100, max_chars=100, max_nodes=5)
        self.assertLessEqual(len(nodes), 5)
        self.assertEqual(
            "".join(nodes).replace("\n", ""),
            text.replace("\n", ""),
        )

    def test_split_empty_and_crlf(self):
        self.assertEqual(FORWARD.split_text_for_forward("   \n\n  "), [])
        self.assertEqual(FORWARD.split_text_for_forward("a\r\nb\rc"), ["a\nb\nc"])

    def test_build_forward_meta_truncates(self):
        meta = FORWARD.build_forward_meta("标题" * 40, ["短内容", "  ", "x" * 120], summary="摘要" * 60)
        self.assertLessEqual(len(meta["source"]), 40)
        self.assertLessEqual(len(meta["prompt"]), 60)
        self.assertLessEqual(len(meta["summary"]), 60)
        self.assertTrue(meta["prompt"].startswith("[聊天记录]"))
        self.assertEqual(len(meta["news"]), 2)
        self.assertTrue(all(len(item["text"]) <= 50 for item in meta["news"]))
        self.assertEqual(FORWARD.build_forward_meta("", ["a"])["source"], "聊天记录")
        self.assertIn("共 1 条内容", FORWARD.build_forward_meta("t", ["a"])["summary"])


class SendBot:
    self_id = "999"

    def __init__(self):
        self.forward_calls = []
        self.direct_calls = []
        self.fail_forward = False

    async def call_api(self, api, **kwargs):
        if api != "send_group_forward_msg":
            raise AssertionError(f"unexpected api {api}")
        if self.fail_forward:
            raise RuntimeError("qq unavailable")
        self.forward_calls.append(kwargs)
        return {"message_id": 4242}

    async def send_group_msg(self, *, group_id, message):
        self.direct_calls.append((group_id, message))
        return {"message_id": 4343}


class TimeoutBot(SendBot):
    """模拟 OneBot 反向 WS 30s 超时：请求可能已被上游处理。"""

    async def call_api(self, api, **kwargs):
        if api != "send_group_forward_msg":
            raise AssertionError(f"unexpected api {api}")
        raise NetworkError("WebSocket call api send_group_forward_msg timeout")


class ForwardSendTest(unittest.IsolatedAsyncioTestCase):
    async def test_long_text_uses_forward_with_card_meta(self):
        bot = SendBot()
        text = "\n".join(f"第{i}行 " + "内容" * 40 for i in range(8))
        result = await FORWARD.send_or_forward_group_text(bot, "123", text, title="CSBot 日报")
        self.assertEqual(result["message_id"], 4242)
        self.assertFalse(bot.direct_calls)
        call = bot.forward_calls[0]
        self.assertEqual(call["group_id"], 123)
        self.assertEqual(call["source"], "CSBot 日报")
        self.assertTrue(call["prompt"])
        self.assertTrue(call["summary"])
        self.assertTrue(1 <= len(call["news"]) <= 3)
        nodes = list(call["messages"])
        self.assertGreaterEqual(len(nodes), 2)
        self.assertTrue(all(node.type == "node" for node in nodes))
        self.assertIn("1/", nodes[0].data["nickname"])

    async def test_short_text_is_sent_directly(self):
        bot = SendBot()
        result = await FORWARD.send_or_forward_group_text(bot, "123", "短回复")
        self.assertEqual(result["message_id"], 4343)
        self.assertFalse(bot.forward_calls)
        self.assertEqual(str(bot.direct_calls[0][1]), "短回复")

    async def test_forward_failure_falls_back_without_losing_text(self):
        bot = SendBot()
        bot.fail_forward = True
        text = "\n".join(f"行{i} " + "很长的内容" * 40 for i in range(8))
        result = await FORWARD.send_or_forward_group_text(bot, "123", text, title="CSBot 周报")
        self.assertEqual(result["message_id"], 4343)
        self.assertEqual(len(bot.forward_calls), 0)
        self.assertEqual(len(bot.direct_calls), 1)
        self.assertEqual(str(bot.direct_calls[0][1]).strip(), text.strip())

    async def test_images_are_never_put_into_forward_nodes(self):
        bot = SendBot()
        buffer = BytesIO()
        Image.new("RGB", (8, 8), "red").save(buffer, format="PNG")
        segment = MessageSegment.image(buffer.getvalue())
        text = "正文" * 250
        ok, result = await FORWARD.send_long_group_text(
            bot, "123", text, title="CSBot AI 回复", node_nickname="CSBot AI",
            prompt_text="用户提问", prompt_user_id="456", always_forward=True,
            extra_image_segments=[segment])
        # 含图不再进合并转发，交给直发兜底；这里不产生任何转发调用。
        self.assertFalse(ok)
        self.assertIsNone(result)
        self.assertFalse(bot.forward_calls)

    async def test_image_fallback_still_sends_captioned_image_directly(self):
        bot = SendBot()
        buffer = BytesIO()
        Image.new("RGB", (8, 8), "red").save(buffer, format="PNG")
        segment = MessageSegment.image(buffer.getvalue())
        result = await FORWARD.send_or_forward_group_text(
            bot, "123", "正文" * 250, title="CSBot AI 回复",
            prompt_text="用户提问", extra_image_segments=[segment])
        self.assertEqual(result["message_id"], 4343)
        self.assertFalse(bot.forward_calls)
        self.assertIn("image", str(bot.direct_calls[0][1]))

    async def test_short_text_returns_false_when_forced_off(self):
        bot = SendBot()
        ok, result = await FORWARD.send_long_group_text(bot, "123", "短文")
        self.assertFalse(ok)
        self.assertIsNone(result)
        self.assertFalse(bot.forward_calls)
        self.assertFalse(bot.direct_calls)

    async def test_render_segment_fallback_keeps_at_mentions(self):
        bot = SendBot()
        bot.fail_forward = True

        def render(text):
            message = Message()
            last = 0
            for match in re.finditer(r"\[at:(\d+)\]", text):
                if match.start() > last:
                    message += text[last:match.start()]
                message += MessageSegment.at(match.group(1))
                last = match.end()
            if last < len(text):
                message += text[last:]
            return message

        text = "[at:456] " + "\n".join(f"行{i} " + "内容" * 40 for i in range(8))
        result = await FORWARD.send_or_forward_group_text(
            bot, "123", text, title="CSBot 日报锐评", render_segment=render)
        self.assertEqual(result["message_id"], 4343)
        direct = bot.direct_calls[0][1]
        self.assertIn("at", str(direct))
        self.assertEqual(direct[0].data["qq"], "456")
        self.assertIn("行7", str(direct))

    async def test_forward_timeout_never_falls_back_to_double_send(self):
        bot = TimeoutBot()
        text = "\n".join(f"行{i} " + "很长的内容" * 40 for i in range(8))
        with self.assertRaises(FORWARD.ForwardDeliveryUnknown):
            await FORWARD.send_long_group_text(bot, "123", text, title="CSBot 日报")
        # 直接返回 unknown，不能再直发一份。
        result = await FORWARD.send_or_forward_group_text(bot, "123", text, title="CSBot 日报")
        self.assertEqual(result, {"message_id": None, "delivery": "unknown"})
        self.assertFalse(bot.direct_calls)


class DirectImageReplyTest(unittest.IsolatedAsyncioTestCase):
    """含图回复走直发：保序、保原图字节、GIF 不拆帧、不刷屏。"""

    def _segment(self, fmt: str = "PNG") -> MessageSegment:
        buffer = BytesIO()
        Image.new("RGB", (8, 8), "blue").save(buffer, format=fmt)
        return MessageSegment.image(buffer.getvalue())

    async def test_images_are_sent_directly_in_order_with_captions(self):
        bot = SendBot()
        gif = MessageSegment.image(b"GIF89a" + b"\x00" * 64)
        png = self._segment()
        prefix = MessageSegment.at("456") + " "
        result = await FORWARD.send_group_image_reply(
            bot, "123", "按榜单顺序发十张", images=[(gif, "第 1 名"), (png, "第 2 名")],
            prefix=prefix)
        self.assertEqual(result["message_id"], 4343)
        self.assertFalse(bot.forward_calls)
        self.assertEqual(len(bot.direct_calls), 1)
        message = bot.direct_calls[0][1]
        rendered = str(message)
        self.assertLess(rendered.index("第 1 名"), rendered.index("第 2 名"))
        self.assertIn("按榜单顺序发十张", rendered)
        # 原始 GIF 字节没有重编码（base64 原样透传），帧序列不会丢。
        self.assertIn(gif.data["file"], rendered)

    async def test_long_text_is_split_but_images_stay_in_last_message(self):
        bot = SendBot()
        text = "\n".join("第%d段 " % i + "内容" * 400 for i in range(4))
        await FORWARD.send_group_image_reply(
            bot, "123", text, images=[(self._segment(), "配图")], chunk_chars=1500)
        self.assertGreaterEqual(len(bot.direct_calls), 2)
        rendered = [str(message) for _, message in bot.direct_calls]
        self.assertIn("第0段", rendered[0])
        self.assertIn("第3段", rendered[-1])
        self.assertIn("配图", rendered[-1])
        self.assertIn("image", rendered[-1])
        # 每段都不超过上限（分段函数保证不丢字）。
        for chunk in FORWARD.split_text_for_direct(text, max_chars=1500):
            self.assertLessEqual(len(chunk), 1500)

    async def test_notes_are_kept_and_no_forward_api_is_used(self):
        bot = SendBot()
        await FORWARD.send_group_image_reply(
            bot, "123", "说明", images=[(self._segment(), "")],
            notes=["待发送的原图已淘汰，未发送低清替代图。"])
        message = str(bot.direct_calls[0][1])
        self.assertIn("待发送的原图已淘汰", message)
        self.assertIn("image", message)


class EmphasisAndArchiveTest(unittest.TestCase):
    def test_normalize_strips_emphasis_but_keeps_identifiers(self):
        normalized = GUARD.normalize_qq_plain_text(
            "**粗体** 与 __斜体__ 以及 ~~删除~~，变量 __init__ 和 snake_case 保留")
        self.assertEqual(
            normalized,
            "粗体 与 斜体 以及 删除，变量 __init__ 和 snake_case 保留",
        )

    def test_normalize_keeps_at_markers_and_star_math(self):
        self.assertEqual(GUARD.normalize_qq_plain_text("结果 [at:123] 正确"), "结果 [at:123] 正确")
        self.assertEqual(GUARD.normalize_qq_plain_text("2 * 3 * 4 = 24"), "2 * 3 * 4 = 24")

    def test_searchable_message_prefers_nickname(self):
        searchable = load_searchable_message()
        payload = [{"type": "node", "data": {"nickname": "CSBot AI 1/2", "content": [
            {"type": "text", "data": {"text": "hello"}}]}}]
        text = str(searchable(payload))
        self.assertIn("CSBot AI 1/2", text)
        self.assertIn("hello", text)
        legacy = [{"type": "node", "data": {"name": "旧展示名", "content": [
            {"type": "text", "data": {"text": "old"}}]}}]
        self.assertIn("旧展示名", str(searchable(legacy)))

    def test_parse_message_segments_forward_and_file(self):
        parse = load_parse_message_segments()
        forward_v2 = parse([["forwardv2", "fwd-123"]])
        self.assertEqual(forward_v2.plain_text, "[forward]")
        self.assertIn("forwardv2", forward_v2.segment_types)
        self.assertEqual(parse([["forward"]]).plain_text, "[forward]")

        file_v2 = parse([["filev2", {"file_id": "f1", "file_name": "简历.pdf",
                                     "file_size": 12600, "busid": 102}]])
        self.assertEqual(file_v2.plain_text, "[file:简历.pdf (12.3 KB)]")
        self.assertIn("简历", file_v2.normalized_text)
        self.assertEqual(parse([["filev2", {"file_name": ""}]]).plain_text, "[file]")
        self.assertEqual(parse([["file"]]).plain_text, "[file]")
        mixed = parse([["text", "看下"], ["filev2", {"file_name": "表格.xlsx", "file_size": 4718592}]])
        self.assertIn("[file:表格.xlsx (4.5 MB)]", mixed.plain_text)

    def test_insert_message_archives_forward_and_file(self):
        db = FakeDB()
        insert = load_insert_message(db)

        async def run(segments):
            message = Message(segments)
            return await insert(object(), 1, "group_123_456", 1700000000, message)

        import asyncio
        mhs = asyncio.run(run([MessageSegment(type="forward", data={"id": "fwd-abc"})]))
        segments = msgpack.unpackb(db.inserted[3], raw=False)
        self.assertEqual(segments, [["forwardv2", "fwd-abc"]])
        self.assertIsNotNone(mhs)

        mhs = asyncio.run(run([MessageSegment(type="forward", data={"res_id": "res-1"})]))
        self.assertEqual(msgpack.unpackb(db.inserted[3], raw=False), [["forwardv2", "res-1"]])
        self.assertIsNotNone(mhs)

        mhs = asyncio.run(run([MessageSegment(type="file", data={
            "file_id": "f1", "file": "简历.pdf", "file_size": "12600", "busid": 102,
            "url": "https://multimedia.nt.qq.com.cn/secret-signature"})]))
        segments = msgpack.unpackb(db.inserted[3], raw=False)
        self.assertEqual(len(segments), 1)
        self.assertEqual(segments[0][0], "filev2")
        meta = segments[0][1]
        self.assertEqual(meta["file_id"], "f1")
        self.assertEqual(meta["file_name"], "简历.pdf")
        self.assertEqual(meta["file_size"], 12600)
        self.assertEqual(meta["busid"], 102)
        self.assertNotIn("url", meta)
        self.assertNotIn("secret-signature", str(segments))
        self.assertIsNotNone(mhs)

        mhs = asyncio.run(run([MessageSegment(type="file", data={"file": "x.bin", "size": "oops"})]))
        meta = msgpack.unpackb(db.inserted[3], raw=False)[0][1]
        self.assertEqual(meta["file_size"], 0)
        self.assertIsNotNone(mhs)


class FakeResult:
    def __init__(self, row):
        self._row = row

    def first(self):
        return self._row


class FakeRow:
    def __init__(self, mapping):
        self._mapping = mapping


class FakeSession:
    def __init__(self, rows):
        self.rows = rows

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def execute(self, sql, params):
        # 防回归：裸字符串会被 SQLAlchemy 2.0 直接拒绝，必须显式 text(...)。
        if not isinstance(sql, TextClause):
            raise AssertionError(f"expected TextClause, got {type(sql)!r}")
        return FakeResult(self.rows.get(params["rid"]))


class FakeFactory:
    def __init__(self, rows=None):
        self.rows = dict(rows or {})

    def __call__(self):
        return FakeSession(self.rows)


def record_row(record_id, gid, segments, *, mid=111, uid="456", ts=1700000000, plain_text=""):
    return FakeRow({
        "record_id": record_id,
        "mid": mid,
        "sid": f"group_{gid}_{uid}",
        "ts": ts,
        "data": msgpack.dumps(segments),
        "plain_text": plain_text,
    })


class FakeBot:
    self_id = "999"

    def __init__(self, *, files=None, folder_files=None, urls=None, forward=None, folders=None,
                 get_image=None):
        self.files = files or []
        self.folder_files = folder_files or []
        self.folders = folders or []
        self.urls = urls or {}
        self.forward = forward or {}
        self.get_image = get_image
        self.calls = []
        self.get_image_calls = []

    async def call_api(self, api, **kwargs):
        self.calls.append((api, kwargs))
        if api == "get_group_root_files":
            return {"files": self.files, "folders": self.folders}
        if api == "get_group_files_by_folder":
            return {"files": self.folder_files, "folders": []}
        if api == "get_group_file_url":
            file_id = kwargs["file_id"]
            if file_id not in self.urls:
                raise RuntimeError("fileUuid not supported")
            return {"url": self.urls[file_id]}
        if api == "get_forward_msg":
            message_id = kwargs["message_id"]
            if message_id not in self.forward:
                raise RuntimeError("forward unavailable")
            return self.forward[message_id]
        if api == "get_image":
            self.get_image_calls.append(dict(kwargs))
            if self.get_image is None:
                raise AssertionError("unexpected api get_image")
            if callable(self.get_image):
                return self.get_image(**kwargs)
            if isinstance(self.get_image, Exception):
                raise self.get_image
            return self.get_image
        raise AssertionError(f"unexpected api {api}")


class FakeHost:
    gid = "123"

    def __init__(self, tmp, bot, factory=None, pin_image=None):
        self.files_dir = Path(tmp)
        self.cache = MediaCache(Path(tmp) / "cache")
        self.factory = factory
        self._bot = bot
        self.pin_image = pin_image

    async def bot(self):
        return self._bot

    def close(self):
        self.cache.db.close()


def png_bytes():
    buffer = BytesIO()
    Image.new("RGB", (16, 16), "green").save(buffer, format="PNG")
    return buffer.getvalue()


class DownloadStub:
    """替身 download_bounded_url：按 URL 返回固定字节并检查配额。"""

    def __init__(self, payloads):
        self.payloads = payloads
        self.calls = []

    async def __call__(self, url, *, max_bytes):
        self.calls.append((url, max_bytes))
        value = self.payloads[url]
        if isinstance(value, Exception):
            raise value
        if len(value) > max_bytes:
            raise ValueError("media file exceeds size limit")
        return value, url


class GroupMediaBase(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        # 所有下载相关用例都不做真实 DNS：默认解析到公网地址。
        resolver = patch.object(
            MEDIA, "_resolve_host", lambda host: [ipaddress.ip_address("104.16.1.1")])
        resolver.start()
        self.addCleanup(resolver.stop)

    def make_media(self, bot, *, factory=None, pin_image=None):
        host = FakeHost(self.tmp.name, bot, factory=factory, pin_image=pin_image)
        self.addCleanup(host.close)
        return MEDIA.GroupMedia(host), host


class ValidateUrlTest(GroupMediaBase):
    PUBLIC = "104.16.1.1"

    def validate(self, url, address=PUBLIC):
        with patch.object(MEDIA, "_resolve_host", lambda host: [ipaddress.ip_address(address)]):
            return MEDIA.validate_qq_media_url(url)

    def test_accepts_qq_media_domains(self):
        for url in (
            "https://multimedia.nt.qq.com.cn/download?appid=1&fileid=2",
            "https://gchat.qpic.cn/gchatpic_new/1/2-3/0?term=255",
            "http://q1.qlogo.cn/g?b=qq&nk=1&s=640",
            "https://example.myqcloud.com/a.png",
        ):
            self.assertEqual(self.validate(url), url)

    def test_rejects_unsafe_urls(self):
        for url in (
            "file:///etc/passwd",
            "ftp://multimedia.nt.qq.com.cn/x",
            "https://evil.example.com/x",
            "https://evilqq.com/x",
            "https://user:pass@multimedia.nt.qq.com.cn/x",
            "not-a-url",
        ):
            with self.subTest(url=url), self.assertRaises(ValueError):
                self.validate(url)

    def test_rejects_non_public_addresses(self):
        for address in ("127.0.0.1", "10.1.2.3", "192.168.1.1", "172.16.5.5",
                        "100.64.0.7", "169.254.169.254", "::1", "fd00::1", "0.0.0.0"):
            with self.subTest(address=address), self.assertRaises(ValueError):
                self.validate("https://multimedia.nt.qq.com.cn/x", address)


class FakeResponse:
    def __init__(self, status, headers=None, body=b""):
        self.status = status
        self.headers = headers or {}
        self.body = body
        self.content = self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def iter_chunked(self, size):
        for start in range(0, len(self.body), size):
            yield self.body[start:start + size]


class FakeClientSession:
    responses = {}
    kwargs = None

    def __init__(self, **kwargs):
        FakeClientSession.kwargs = kwargs

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    def get(self, url, allow_redirects=True):
        assert allow_redirects is False
        return FakeClientSession.responses[url]


class DownloadBoundedTest(GroupMediaBase):
    async def run_download(self, responses, url, max_bytes=1024):
        FakeClientSession.responses = responses
        fake_aiohttp = SimpleNamespace(ClientSession=FakeClientSession,
                                       ClientTimeout=lambda **kwargs: kwargs)
        with patch.object(MEDIA, "aiohttp", fake_aiohttp):
            return await MEDIA.download_bounded_url(url, max_bytes=max_bytes)

    async def test_download_success_and_limits(self):
        url = "https://multimedia.nt.qq.com.cn/a.bin"
        content, final = await self.run_download({url: FakeResponse(200, {}, b"hello")}, url)
        self.assertEqual(content, b"hello")
        self.assertEqual(final, url)
        self.assertFalse(FakeClientSession.kwargs["trust_env"])
        with self.assertRaises(ValueError):
            await self.run_download({url: FakeResponse(200, {}, b"x" * 64)}, url, max_bytes=8)
        with self.assertRaises(ValueError):
            await self.run_download({url: FakeResponse(200, {"Content-Length": "999"}, b"")},
                                    url, max_bytes=8)

    async def test_redirect_chain_is_revalidated(self):
        first = "https://multimedia.nt.qq.com.cn/a"
        second = "https://gchat.qpic.cn/b"
        content, final = await self.run_download({
            first: FakeResponse(302, {"Location": second}),
            second: FakeResponse(200, {}, b"data"),
        }, first)
        self.assertEqual(content, b"data")
        self.assertEqual(final, second)

        with self.assertRaisesRegex(ValueError, "approved QQ media domain"):
            await self.run_download({
                first: FakeResponse(302, {"Location": "https://evil.example.com/x"}),
            }, first)


class GroupFilesTest(GroupMediaBase):
    async def test_root_listing_search_and_whitelist(self):
        bot = FakeBot(
            files=[
                {"file_id": "f1", "file_name": "简历.pdf", "file_size": 12600,
                 "busid": 102, "uploader": 456, "uploader_name": "群友A", "upload_time": 1700000000,
                 "download_times": 3, "dead_time": 0},
                {"file_id": "f2", "file_name": "表格.xlsx", "file_size": 4718592,
                 "busid": 102, "uploader": 789, "uploader_name": "群友B"},
            ],
            folders=[{"folder_id": "dir-1", "folder_name": "2026 赛季", "total_file_count": 5}])
        media, host = self.make_media(bot)
        result = await media.group_files(search="简历")
        self.assertEqual(result["total_files"], 1)
        self.assertEqual(result["files"][0]["file_id"], "f1")
        self.assertEqual(set(result["files"][0]), {
            "file_id", "file_name", "file_size", "busid",
            "uploader_uid", "uploader_name", "upload_time"})
        self.assertEqual(result["source"], "OneBot group files")
        self.assertIn("fetched_at", result)
        # 白名单按整份返回登记，搜索过滤不影响 file_id 授权。
        self.assertIn("f1", media._known_files)
        self.assertIn("f2", media._known_files)

        paged = await media.group_files(limit=1)
        self.assertEqual(len(paged["files"]), 1)
        self.assertTrue(paged["truncated"])
        self.assertEqual(paged["total_files"], 2)
        self.assertEqual(len(paged["folders"]), 1)

        with_search_folders = await media.group_files(search="简历")
        self.assertEqual(with_search_folders["folders"], [])

    async def test_folder_listing_and_param_validation(self):
        bot = FakeBot(folder_files=[{"file_id": "sub-1", "file_name": "a.txt", "file_size": 3}])
        media, _ = self.make_media(bot)
        result = await media.group_files(folder_id="dir-1")
        self.assertEqual(result["folder_id"], "dir-1")
        self.assertEqual(result["files"][0]["file_id"], "sub-1")
        self.assertEqual(bot.calls[0][0], "get_group_files_by_folder")
        for kwargs in ({"limit": 0}, {"limit": 101}, {"limit": True},
                       {"folder_id": 5}, {"search": "x" * 200}, {"folder_id": "a\x00b"}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                await media.group_files(**kwargs)


class DownloadGroupFileTest(GroupMediaBase):
    def setup_media(self, *, segments, files, urls, payloads, pin_image=None):
        factory = FakeFactory({7: record_row(7, "123", segments)})
        bot = FakeBot(files=files, urls=urls)
        media, host = self.make_media(bot, factory=factory, pin_image=pin_image)
        stub = DownloadStub(payloads)
        patcher = patch.object(MEDIA, "download_bounded_url", stub)
        patcher.start()
        self.addCleanup(patcher.stop)
        return media, host, bot, stub

    async def test_download_by_record_id_and_save(self):
        media, host, bot, stub = self.setup_media(
            segments=[["filev2", {"file_id": "f1", "file_name": "简历.txt",
                                  "file_size": 11, "busid": 102}]],
            files=[], urls={"f1": "https://multimedia.nt.qq.com.cn/f1"},
            payloads={"https://multimedia.nt.qq.com.cn/f1": b"hello world"})
        result = await media.download_group_file(record_id=7)
        self.assertEqual(result["file_name"], "简历.txt")
        self.assertEqual(result["size_bytes"], 11)
        self.assertTrue(result["is_text"])
        self.assertFalse(result["is_image"])
        self.assertEqual(result["text_preview"], "hello world")
        self.assertTrue(result["container_path"].startswith("/files/"))
        path = Path(result["host_path"])
        self.assertTrue(path.is_file())
        self.assertEqual(path.read_bytes(), b"hello world")
        self.assertTrue(path.is_relative_to(Path(host.files_dir).resolve()))
        self.assertEqual(path.stat().st_mode & stat.S_IWUSR, 0)
        self.assertEqual(stub.calls[0][1], MEDIA.MAX_FILE_BYTES)

    async def test_bare_file_uuid_falls_back_to_root_listing(self):
        media, host, bot, _ = self.setup_media(
            segments=[["filev2", {"file_id": "raw-uuid", "file_name": "a.bin", "file_size": 3}]],
            files=[{"file_id": "encoded-model-raw-uuid-2026", "file_name": "a.bin", "file_size": 3}],
            urls={"encoded-model-raw-uuid-2026": "https://multimedia.nt.qq.com.cn/enc"},
            payloads={"https://multimedia.nt.qq.com.cn/enc": b"abc"})
        result = await media.download_group_file(record_id=7)
        self.assertEqual(result["size_bytes"], 3)
        apis = [call[0] for call in bot.calls]
        self.assertEqual(apis.count("get_group_file_url"), 2)
        self.assertIn("get_group_root_files", apis)

    async def test_download_by_file_id_requires_group_whitelist(self):
        bot = FakeBot(files=[{"file_id": "f9", "file_name": "b.txt", "file_size": 2}],
                      urls={"f9": "https://multimedia.nt.qq.com.cn/f9"})
        media, _ = self.make_media(bot)
        with patch.object(MEDIA, "download_bounded_url", DownloadStub(
                {"https://multimedia.nt.qq.com.cn/f9": b"ok"})):
            result = await media.download_group_file(file_id="f9")
        self.assertEqual(result["size_bytes"], 2)

        with patch.object(MEDIA, "download_bounded_url", DownloadStub({})):
            with self.assertRaisesRegex(ValueError, "not a file of this group"):
                await media.download_group_file(file_id="unknown-id")

    async def test_quota_and_single_file_limits(self):
        segments = [["filev2", {"file_id": "f1", "file_name": "a.txt", "file_size": 3}]]
        media, host, bot, _ = self.setup_media(
            segments=segments, files=[], urls={"f1": "https://multimedia.nt.qq.com.cn/f1"},
            payloads={"https://multimedia.nt.qq.com.cn/f1": b"ok"})
        for _ in range(MEDIA.MAX_FILES_PER_TURN):
            await media.download_group_file(record_id=7)
        with self.assertRaisesRegex(ValueError, "4 个群文件"):
            await media.download_group_file(record_id=7)

        big = 15 * 1024**2
        media, host, bot, _ = self.setup_media(
            segments=segments, files=[], urls={"f1": "https://multimedia.nt.qq.com.cn/f1"},
            payloads={"https://multimedia.nt.qq.com.cn/f1": b"x" * big})
        await media.download_group_file(record_id=7)
        await media.download_group_file(record_id=7)
        with self.assertRaisesRegex(ValueError, "32 MiB"):
            await media.download_group_file(record_id=7)

        oversized = MEDIA.MAX_FILE_BYTES + 1
        media, host, bot, _ = self.setup_media(
            segments=segments, files=[], urls={"f1": "https://multimedia.nt.qq.com.cn/f1"},
            payloads={"https://multimedia.nt.qq.com.cn/f1": b"x" * oversized})
        with self.assertRaisesRegex(ValueError, "size limit"):
            await media.download_group_file(record_id=7)

    async def test_path_traversal_name_sanitised(self):
        media, host, bot, _ = self.setup_media(
            segments=[["filev2", {"file_id": "f1", "file_name": "../../etc/passwd",
                                  "file_size": 3}]],
            files=[], urls={"f1": "https://multimedia.nt.qq.com.cn/f1"},
            payloads={"https://multimedia.nt.qq.com.cn/f1": b"abc"})
        result = await media.download_group_file(record_id=7)
        self.assertNotIn("..", result["saved_name"])
        self.assertNotIn("/", result["saved_name"])
        self.assertNotIn("\\", result["saved_name"])
        self.assertTrue(result["saved_name"].endswith(".bin"))
        self.assertEqual(Path(result["host_path"]).parent.resolve(), Path(host.files_dir).resolve())

    async def test_image_detection_and_binary_payload(self):
        media, host, bot, _ = self.setup_media(
            segments=[["filev2", {"file_id": "f1", "file_name": "shot.png", "file_size": 10}]],
            files=[], urls={"f1": "https://multimedia.nt.qq.com.cn/f1"},
            payloads={"https://multimedia.nt.qq.com.cn/f1": png_bytes()})
        result = await media.download_group_file(record_id=7)
        self.assertTrue(result["is_image"])
        self.assertFalse(result["is_text"])
        self.assertTrue(result["saved_name"].endswith(".png"))
        self.assertNotIn("text_preview", result)

    async def test_rejects_cross_group_and_non_file_records(self):
        factory = FakeFactory({
            7: record_row(7, "999", [["filev2", {"file_id": "f1"}]]),
            8: record_row(8, "123", [["text", "普通消息"]]),
        })
        bot = FakeBot(urls={"f1": "https://multimedia.nt.qq.com.cn/f1"})
        media, _ = self.make_media(bot, factory=factory)
        with self.assertRaisesRegex(ValueError, "does not belong to this group"):
            await media.download_group_file(record_id=7)
        with self.assertRaisesRegex(ValueError, "not a file message"):
            await media.download_group_file(record_id=8)

    async def test_argument_validation(self):
        media, _ = self.make_media(FakeBot())
        for kwargs in ({}, {"record_id": 1, "file_id": "a"}, {"record_id": 0},
                       {"record_id": True}, {"file_id": 5}, {"forward_ref": "unknown"}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                await media.download_group_file(**kwargs)

    async def test_legacy_file_without_metadata_uses_uploader_window(self):
        factory = FakeFactory({7: record_row(
            7, "123", [["file"]], uid="456", ts=1700000000)})
        bot = FakeBot(files=[{"file_id": "f1", "file_name": "old.txt", "file_size": 2,
                              "uploader": 456, "upload_time": 1700000060}],
                      urls={"f1": "https://multimedia.nt.qq.com.cn/f1"})
        media, _ = self.make_media(bot, factory=factory)
        with patch.object(MEDIA, "download_bounded_url",
                          DownloadStub({"https://multimedia.nt.qq.com.cn/f1": b"hi"})):
            result = await media.download_group_file(record_id=7)
        self.assertEqual(result["file_name"], "old.txt")

        factory = FakeFactory({7: record_row(
            7, "123", [["file"]], uid="456", ts=1700000000)})
        bot = FakeBot(files=[{"file_id": "f1", "file_name": "old.txt", "file_size": 2,
                              "uploader": 999, "upload_time": 1700000001}])
        media, _ = self.make_media(bot, factory=factory)
        with self.assertRaisesRegex(ValueError, "group_files"):
            await media.download_group_file(record_id=7)


def text_node(uid, name, text, moment=1700000000):
    return {
        "sender": {"user_id": uid, "nickname": name},
        "time": moment,
        "message": [{"type": "text", "data": {"text": text}}],
    }


class ReadForwardTest(GroupMediaBase):
    def make_forward_media(self, segments, forward_map, *, pin_image=None, payloads=None,
                           get_image=None):
        factory = FakeFactory({21: record_row(21, "123", segments)})
        bot = FakeBot(forward=forward_map, get_image=get_image)
        media, host = self.make_media(bot, factory=factory, pin_image=pin_image)
        stub = DownloadStub(payloads or {})
        patcher = patch.object(MEDIA, "download_bounded_url", stub)
        patcher.start()
        self.addCleanup(patcher.stop)
        return media, host, bot, stub

    async def test_reads_nested_forward_with_media_refs(self):
        image_seg = {"type": "image", "data": {
            "url": "https://multimedia.nt.qq.com.cn/img", "summary": "[图片]"}}
        file_seg = {"type": "file", "data": {
            "file_id": "f1", "file_name": "附件.pdf", "file_size": 2048,
            "url": "https://multimedia.nt.qq.com.cn/file"}}
        forward_map = {
            "fwd-1": {"messages": [
                text_node(1, "群友A", "第一条"),
                {"sender": {"user_id": 2, "card": "群友B"}, "time": "2026-12-01T10:00:00",
                 "message": [image_seg, {"type": "at", "data": {"qq": 3}},
                             {"type": "face", "data": {"id": 14}}]},
                {"sender": {"user_id": 3, "nickname": "群友C"},
                 "message": [file_seg]},
            ]},
        }
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map,
            payloads={"https://multimedia.nt.qq.com.cn/img": png_bytes(),
                      "https://multimedia.nt.qq.com.cn/file": b"%PDF-1.4"})
        result = await media.read_forward(21)
        self.assertEqual(result["node_count"], 3)
        self.assertFalse(result["truncated"])
        self.assertEqual(result["record_id"], 21)
        self.assertEqual(result["source"], "OneBot get_forward_msg")
        first, second, third = result["nodes"]
        self.assertEqual(first["sender_uid"], "1")
        self.assertEqual(first["text"], "第一条")
        self.assertEqual(second["sender_name"], "群友B")
        self.assertIn("[at:3]", second["text"])
        self.assertIn("[face:14]", second["text"])
        image_ref = second["images"][0]["forward_ref"]
        self.assertTrue(image_ref.startswith("fwdimg_"))
        self.assertEqual(third["files"][0]["file_name"], "附件.pdf")
        self.assertTrue(third["files"][0]["forward_ref"].startswith("fwdfile_"))
        self.assertEqual(bot.calls[0][0], "get_forward_msg")
        self.assertEqual(bot.calls[0][1]["message_id"], "fwd-1")
        self.assertFalse(stub.calls)

        downloaded = await media.download_group_file(forward_ref=image_ref)
        self.assertEqual(downloaded["full_status"], "available")
        self.assertTrue(Path(downloaded["full_path"]).is_file())
        forward_file = third["files"][0]["forward_ref"]
        saved = await media.download_group_file(forward_ref=forward_file)
        self.assertEqual(saved["size_bytes"], 8)
        self.assertEqual(saved["file_name"], "附件.pdf")

    async def test_fetch_images_downloads_and_pins(self):
        pinned = []

        def pin_image(image):
            pinned.append(image["image_id"])
            return image

        forward_map = {"fwd-1": {"messages": [
            {"sender": {"user_id": 1, "nickname": "A"},
             "message": [{"type": "image", "data": {
                 "url": "https://multimedia.nt.qq.com.cn/img", "summary": "图"}}]},
        ]}}
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map, pin_image=pin_image,
            payloads={"https://multimedia.nt.qq.com.cn/img": png_bytes()})
        result = await media.read_forward(21, fetch_images=True)
        image = result["nodes"][0]["images"][0]
        self.assertEqual(image["full_status"], "available")
        self.assertTrue(Path(image["full_path"]).is_file())
        self.assertEqual(len(pinned), 1)

        forward_map["fwd-1"]["messages"][0]["message"][0]["data"]["url"] = \
            "https://multimedia.nt.qq.com.cn/broken"
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map, pin_image=pin_image,
            payloads={"https://multimedia.nt.qq.com.cn/broken": ValueError("boom")})
        result = await media.read_forward(21, fetch_images=True)
        self.assertIn("image_error", result["nodes"][0]["images"][0])
        self.assertEqual(result["node_count"], 1)

    async def test_forward_image_without_rkey_uses_inline_base64(self):
        encoded = base64.b64encode(png_bytes()).decode("ascii")
        broken_url = "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=abc&spec=0"
        forward_map = {"fwd-1": {"messages": [
            {"sender": {"user_id": 1, "nickname": "A"}, "message": [{"type": "image", "data": {
                "url": broken_url, "file": "866A.jpg", "base64": encoded}}]},
        ]}}
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map)
        result = await media.read_forward(21, fetch_images=True)
        image = result["nodes"][0]["images"][0]
        self.assertEqual(image["full_status"], "available")
        self.assertTrue(Path(image["full_path"]).is_file())
        # 缺 rkey 时不应再白跑一次必败的公网下载。
        self.assertFalse(stub.calls)
        # 默认只读文字，绝不向 llbot 索取跨洋内联 base64。
        self.assertIs(bot.calls[0][1]["image_base64"], False)
        self.assertFalse(bot.get_image_calls)

    async def test_forward_image_base64_is_kept_for_later_download(self):
        encoded = base64.b64encode(png_bytes()).decode("ascii")
        broken_url = "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=abc&spec=0"
        forward_map = {"fwd-1": {"messages": [
            {"sender": {"user_id": 1, "nickname": "A"}, "message": [{"type": "image", "data": {
                "url": broken_url, "file": "866A.jpg", "base64": encoded}}]},
        ]}}
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map)
        result = await media.read_forward(21)
        # base64 只留在 _forward_media 里，不进入返回体撑大上下文。
        self.assertNotIn(base64.b64encode(png_bytes()).decode("ascii")[:48], json.dumps(result))
        ref = result["nodes"][0]["images"][0]["forward_ref"]
        downloaded = await media.download_group_file(forward_ref=ref)
        self.assertEqual(downloaded["full_status"], "available")
        self.assertTrue(Path(downloaded["full_path"]).is_file())
        self.assertFalse(stub.calls)
        self.assertFalse(bot.get_image_calls)

    async def test_forward_inline_base64_precedes_stale_url(self):
        encoded = base64.b64encode(png_bytes()).decode("ascii")
        stale_url = "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=abc&rkey=stale"
        forward_map = {"fwd-1": {"messages": [
            {"sender": {"user_id": 1, "nickname": "A"}, "message": [{"type": "image", "data": {
                "url": stale_url, "file": "EBA0.jpg", "base64": encoded}}]},
        ]}}
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map,
            payloads={stale_url: ValueError("HTTP 400")})
        result = await media.read_forward(21, fetch_images=True)
        image = result["nodes"][0]["images"][0]
        self.assertEqual(image["full_status"], "available")
        # 已有合法内联 base64 时直接解码，不再为过期签名 URL 打一次必败请求。
        self.assertFalse(stub.calls)
        self.assertFalse(bot.get_image_calls)

    async def test_fetch_forward_text_only_and_dedupes_candidates(self):
        forward_map = {"fwd-1": {"messages": [text_node(1, "A", "秒读文字")]}}
        media, host, bot, _ = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map)
        result = await media.read_forward(21)
        self.assertEqual(result["nodes"][0]["text"], "秒读文字")
        self.assertEqual(bot.calls[0][0], "get_forward_msg")
        self.assertEqual(bot.calls[0][1]["message_id"], "fwd-1")
        self.assertIs(bot.calls[0][1]["image_base64"], False)

        # forward_id 与 raw_mid 相同：失败时也只打一次 API，不重复白卡。
        media, host, bot, _ = self.make_forward_media([["forwardv2", "111"]], {})
        with self.assertLogs("ai_runtime.group_media", level="WARNING"):
            with self.assertRaisesRegex(ValueError, "无法打开该合并转发记录"):
                await media.read_forward(21)
        self.assertEqual([call[1]["message_id"] for call in bot.calls], ["111"])
        self.assertIs(bot.calls[0][1]["image_base64"], False)

        with patch.object(bot, "call_api", side_effect=asyncio.TimeoutError()):
            with self.assertLogs("ai_runtime.group_media", level="WARNING") as logs:
                self.assertIsNone(await media._fetch_forward("111"))
        self.assertIn("超时", "\n".join(logs.output))

    async def test_fetch_images_false_returns_text_without_any_image_fetch(self):
        image_url = "https://multimedia.nt.qq.com.cn/img"
        forward_map = {"fwd-1": {"messages": [
            {"sender": {"user_id": 1, "nickname": "A"}, "message": [
                {"type": "text", "data": {"text": "只看文字"}},
                {"type": "image", "data": {
                    "url": image_url, "file": "866A.jpg", "file_id": "img-1",
                    "summary": "图"}},
                {"type": "image", "data": {"file": "no-url.jpg", "summary": "无直链图"}},
            ]},
        ]}}
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map,
            payloads={image_url: png_bytes()})
        result = await media.read_forward(21)
        node = result["nodes"][0]
        self.assertEqual(node["text"], "只看文字")
        ref = node["images"][0]["forward_ref"]
        meta = media._forward_media[ref]
        self.assertEqual(meta["url"], image_url)
        self.assertEqual(meta["file"], "866A.jpg")
        self.assertEqual(meta["file_id"], "img-1")
        self.assertEqual(meta["base64"], "")
        no_url_ref = node["images"][1]["forward_ref"]
        self.assertEqual(media._forward_media[no_url_ref]["file"], "no-url.jpg")
        self.assertFalse(stub.calls)
        self.assertFalse(bot.get_image_calls)
        self.assertIs(bot.calls[0][1]["image_base64"], False)

    async def test_on_demand_image_prefers_node_public_url(self):
        image_url = "https://multimedia.nt.qq.com.cn/img"
        forward_map = {"fwd-1": {"messages": [
            {"sender": {"user_id": 1, "nickname": "A"}, "message": [
                {"type": "image", "data": {
                    "url": image_url, "file": "866A.jpg", "file_id": "img-1"}}]},
        ]}}
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map,
            payloads={image_url: png_bytes()})
        result = await media.read_forward(21)
        ref = result["nodes"][0]["images"][0]["forward_ref"]

        downloaded = await media.read_forward_image(ref)
        self.assertEqual(downloaded["full_status"], "available")
        self.assertEqual([call[0] for call in stub.calls], [image_url])
        self.assertFalse(bot.get_image_calls)

        again = await media.download_group_file(forward_ref=ref)
        self.assertEqual(again["full_status"], "available")
        self.assertEqual([call[0] for call in stub.calls], [image_url, image_url])
        self.assertFalse(bot.get_image_calls)

    async def test_get_image_url_fallback_downloads_public_url(self):
        target = "https://gchat.qpic.cn/gchatpic_new/1/2-3/0"
        forward_map = {"fwd-1": {"messages": [
            {"sender": {"user_id": 1, "nickname": "A"}, "message": [
                {"type": "image", "data": {"file": "866A.jpg", "file_id": "img-1"}}]},
        ]}}
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map,
            payloads={target: png_bytes()}, get_image={"url": target})
        result = await media.read_forward(21, fetch_images=True)
        image = result["nodes"][0]["images"][0]
        self.assertEqual(image["full_status"], "available")
        self.assertTrue(Path(image["full_path"]).is_file())
        self.assertEqual(bot.get_image_calls, [{"file": "866A.jpg"}])
        self.assertEqual([call[0] for call in stub.calls], [target])

    async def test_get_image_base64_fallback_is_stored(self):
        encoded = base64.b64encode(png_bytes()).decode("ascii")
        forward_map = {"fwd-1": {"messages": [
            {"sender": {"user_id": 1, "nickname": "A"}, "message": [
                {"type": "image", "data": {"file_id": "img-9"}}]},
        ]}}
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map,
            get_image={"base64": encoded})
        result = await media.read_forward(21, fetch_images=True)
        image = result["nodes"][0]["images"][0]
        self.assertEqual(image["full_status"], "available")
        self.assertTrue(Path(image["full_path"]).is_file())
        self.assertEqual(bot.get_image_calls, [{"file": "img-9"}])
        self.assertFalse(stub.calls)

    async def test_get_image_url_failure_falls_back_to_base64(self):
        encoded = base64.b64encode(png_bytes()).decode("ascii")
        target = "https://gchat.qpic.cn/gchatpic_new/1/2-3/0"
        forward_map = {"fwd-1": {"messages": [
            {"sender": {"user_id": 1, "nickname": "A"}, "message": [
                {"type": "image", "data": {"file": "866A.jpg"}}]},
        ]}}
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map,
            payloads={target: ValueError("HTTP 403")},
            get_image={"url": target, "base64": encoded})
        result = await media.read_forward(21, fetch_images=True)
        image = result["nodes"][0]["images"][0]
        self.assertEqual(image["full_status"], "available")
        self.assertEqual([call[0] for call in stub.calls], [target])

    async def test_get_image_urls_still_pass_ssrf_validation(self):
        cases = (
            ("https://evil.example.com/x", "104.16.1.1", "approved QQ media domain"),
            ("https://multimedia.nt.qq.com.cn/x", "10.9.8.7", "non-public address"),
        )
        for url, address, expected in cases:
            with self.subTest(url=url, address=address):
                forward_map = {"fwd-1": {"messages": [
                    {"sender": {"user_id": 1, "nickname": "A"}, "message": [
                        {"type": "image", "data": {"file": "866A.jpg"}}]},
                ]}}
                media, host, bot, _ = self.make_forward_media(
                    [["forwardv2", "fwd-1"]], forward_map,
                    get_image={"url": url})

                async def guarded_download(target, *, max_bytes):
                    MEDIA.validate_qq_media_url(target)
                    raise AssertionError("unsafe url must not reach the network")

                with patch.object(MEDIA, "download_bounded_url", guarded_download):
                    with patch.object(
                            MEDIA, "_resolve_host",
                            lambda host: [ipaddress.ip_address(address)]):
                        result = await media.read_forward(21, fetch_images=True)
                image = result["nodes"][0]["images"][0]
                self.assertIn(expected, image["image_error"])
                self.assertNotIn("full_path", image)

    async def test_single_image_failure_keeps_text_and_other_images(self):
        good_url = "https://multimedia.nt.qq.com.cn/good"

        def get_image(**kwargs):
            if kwargs.get("file") == "bad.jpg":
                raise RuntimeError("llbot boom")
            raise AssertionError("other images must not call get_image")

        forward_map = {"fwd-1": {"messages": [
            {"sender": {"user_id": 1, "nickname": "A"}, "message": [
                {"type": "text", "data": {"text": "重要文字"}},
                {"type": "image", "data": {"file": "bad.jpg"}},
                {"type": "image", "data": {"url": good_url, "file": "good.jpg"}},
            ]},
        ]}}
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map,
            payloads={good_url: png_bytes()}, get_image=get_image)
        result = await media.read_forward(21, fetch_images=True)
        node = result["nodes"][0]
        self.assertEqual(node["text"], "重要文字")
        self.assertEqual(result["node_count"], 1)
        bad, good = node["images"]
        self.assertIn("image_error", bad)
        self.assertNotIn("full_path", bad)
        self.assertEqual(good["full_status"], "available")
        self.assertEqual(bot.get_image_calls, [{"file": "bad.jpg"}])
        self.assertEqual([call[0] for call in stub.calls], [good_url])

    async def test_get_image_local_file_path_is_not_read(self):
        forward_map = {"fwd-1": {"messages": [
            {"sender": {"user_id": 1, "nickname": "A"}, "message": [
                {"type": "image", "data": {"file": "866A.jpg"}}]},
        ]}}
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map,
            get_image={"file": "C:\\Users\\cjlqwq\\secret.png"})
        result = await media.read_forward(21, fetch_images=True)
        image = result["nodes"][0]["images"][0]
        self.assertIn("未返回可用的 url 或 base64", image["image_error"])
        self.assertNotIn("full_path", image)
        self.assertFalse(stub.calls)

    def _inbound_media_id(self, raw: bytes) -> str:
        inbound = load_inbound_media()
        inbound.media_store().clear()
        self.addCleanup(inbound.media_store().clear)
        media_id = inbound.media_store().put(
            raw,
            "png",
            "image/png",
            ttl=180.0,
            max_items=8,
            max_total_bytes=128 * 1024**2,
            max_single_bytes=64 * 1024**2,
        )
        self.assertIsNotNone(media_id)
        return media_id

    async def test_get_image_media_id_is_read_from_process_memory(self):
        media_id = self._inbound_media_id(png_bytes())
        forward_map = {"fwd-1": {"messages": [
            {"sender": {"user_id": 1, "nickname": "A"}, "message": [
                {"type": "image", "data": {"file": "img-1"}}]},
        ]}}
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map,
            get_image={"media_id": media_id})
        result = await media.read_forward(21, fetch_images=True)
        image = result["nodes"][0]["images"][0]
        self.assertEqual(image["full_status"], "available")
        self.assertTrue(Path(image["full_path"]).is_file())
        self.assertEqual(bot.get_image_calls, [{"file": "img-1"}])
        # 进程内存直读，零公网请求。
        self.assertFalse(stub.calls)

    async def test_get_image_media_id_miss_falls_back_to_url_and_base64(self):
        target = "https://gchat.qpic.cn/gchatpic_new/1/2-3/0"
        forward_map = {"fwd-1": {"messages": [
            {"sender": {"user_id": 1, "nickname": "A"}, "message": [
                {"type": "image", "data": {"file": "img-1"}}]},
        ]}}
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map,
            payloads={target: png_bytes()},
            get_image={"media_id": "a" * 32 + ".png", "url": target})
        result = await media.read_forward(21, fetch_images=True)
        image = result["nodes"][0]["images"][0]
        self.assertEqual(image["full_status"], "available")
        self.assertEqual([call[0] for call in stub.calls], [target])

        encoded = base64.b64encode(png_bytes()).decode("ascii")
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map,
            get_image={"media_id": "b" * 32 + ".png", "base64": encoded})
        result = await media.read_forward(21, fetch_images=True)
        image = result["nodes"][0]["images"][0]
        self.assertEqual(image["full_status"], "available")
        self.assertFalse(stub.calls)

    async def test_get_image_media_id_over_limit_is_reported(self):
        oversized = png_bytes() + b"\x00" * (MEDIA.MAX_FORWARD_IMAGE_BYTES + 1)
        media_id = self._inbound_media_id(oversized)
        forward_map = {"fwd-1": {"messages": [
            {"sender": {"user_id": 1, "nickname": "A"}, "message": [
                {"type": "image", "data": {"file": "img-1"}}]},
        ]}}
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map,
            get_image={"media_id": media_id})
        result = await media.read_forward(21, fetch_images=True)
        image = result["nodes"][0]["images"][0]
        self.assertIn("超过大小上限", image.get("image_error", ""))
        self.assertNotIn("full_path", image)
        self.assertFalse(stub.calls)

    async def test_forward_image_invalid_base64_is_reported(self):
        broken_url = "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=abc&spec=0"
        forward_map = {"fwd-1": {"messages": [
            {"sender": {"user_id": 1, "nickname": "A"}, "message": [{"type": "image", "data": {
                "url": broken_url, "file": "bad.jpg", "base64": "!!!not-base64!!!"}}]},
        ]}}
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map)
        result = await media.read_forward(21, fetch_images=True)
        self.assertIn("image_error", result["nodes"][0]["images"][0])
        self.assertEqual(result["node_count"], 1)
        self.assertFalse(stub.calls)

    def test_forward_image_base64_validation(self):
        media, host, bot, stub = self.make_forward_media([["forward"]], {})
        with self.assertRaisesRegex(ValueError, "数据无效"):
            media._store_forward_image_base64("!!!not-base64!!!")
        with self.assertRaisesRegex(ValueError, "数据为空"):
            media._store_forward_image_base64("   ")
        with self.assertRaisesRegex(ValueError, "格式不受支持"):
            media._store_forward_image_base64(
                base64.b64encode(b"<html><body>not an image</body></html>").decode("ascii"))
        with patch.object(MEDIA, "MAX_FORWARD_IMAGE_BYTES", 8):
            with self.assertRaisesRegex(ValueError, "大小上限"):
                media._store_forward_image_base64(
                    base64.b64encode(png_bytes()).decode("ascii"))
        with patch.object(MEDIA, "MAX_FORWARD_IMAGE_B64_CHARS", 8):
            with self.assertRaisesRegex(ValueError, "base64 数据超限"):
                media._store_forward_image_base64(
                    base64.b64encode(png_bytes()).decode("ascii"))
        data_url = "data:image/png;base64," + base64.b64encode(png_bytes()).decode("ascii")
        self.assertEqual(media._store_forward_image_base64(data_url)["full_status"], "available")

    def test_forward_url_lacks_rkey(self):
        self.assertTrue(MEDIA._forward_url_lacks_rkey(""))
        self.assertTrue(MEDIA._forward_url_lacks_rkey(
            "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=x&spec=0"))
        self.assertTrue(MEDIA._forward_url_lacks_rkey(
            "https://multimedia.nt.qq.com.cn/download?appid=1406&fileid=x"))
        self.assertFalse(MEDIA._forward_url_lacks_rkey(
            "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=x&rkey=abc"))
        self.assertFalse(MEDIA._forward_url_lacks_rkey(
            "https://gchat.qpic.cn/gchatpic_new/0/0-0-ABC/0"))

    async def test_onebot_content_nodes_are_parsed(self):
        encoded = base64.b64encode(png_bytes()).decode("ascii")
        forward_map = {"fwd-1": {"messages": [
            {"sender": {"nickname": "群友", "user_id": 7}, "time": 1700000001,
             "content": [
                 {"type": "text", "data": {"text": "真实形态"}},
                 {"type": "image", "data": {
                     "url": "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=abc&spec=0",
                     "file": "866A.jpg", "base64": encoded}},
             ], "message_format": "array", "message_type": "group"},
        ]}}
        media, host, bot, stub = self.make_forward_media(
            [["forwardv2", "fwd-1"]], forward_map)
        result = await media.read_forward(21, fetch_images=True)
        node = result["nodes"][0]
        self.assertEqual(node["text"], "真实形态")
        self.assertEqual(node["sender_name"], "群友")
        self.assertEqual(node["time"], 1700000001)
        self.assertEqual(node["images"][0]["full_status"], "available")
        self.assertFalse(stub.calls)

    async def test_legacy_forward_without_id_uses_record_mid(self):
        forward_map = {"111": {"messages": [text_node(1, "A", "旧转发")]}}
        media, host, bot, _ = self.make_forward_media([["forward"]], forward_map)
        result = await media.read_forward(21)
        self.assertEqual(result["nodes"][0]["text"], "旧转发")
        self.assertEqual(bot.calls[0][1]["message_id"], "111")

    async def test_forward_id_failure_falls_back_to_mid(self):
        forward_map = {"111": {"data": {"messages": [
            {"sender": {"user_id": 1, "nickname": "A"}, "message": [
                {"type": "text", "data": {"text": "回退成功"}}]}]}}}
        media, host, bot, _ = self.make_forward_media([["forwardv2", "missing"]], forward_map)
        result = await media.read_forward(21)
        self.assertEqual(result["nodes"][0]["text"], "回退成功")
        self.assertEqual([call[1]["message_id"] for call in bot.calls], ["missing", "111"])

    async def test_depth_and_node_budget_truncation(self):
        deep = {"messages": [{"sender": {"user_id": 1, "nickname": "A"}, "message": [
            {"type": "forward", "data": {"id": "d2"}}]}]}
        forward_map = {
            "d1": deep,
            "d2": {"messages": [{"sender": {"user_id": 1, "nickname": "A"}, "message": [
                {"type": "forward", "data": {"id": "d3"}}]}]},
            "d3": {"messages": [{"sender": {"user_id": 1, "nickname": "A"}, "message": [
                {"type": "forward", "data": {"id": "d4"}}]}]},
            "d4": {"messages": [text_node(1, "A", "太深了")]},
        }
        media, host, bot, _ = self.make_forward_media([["forwardv2", "d1"]], forward_map)
        result = await media.read_forward(21, max_depth=3)
        self.assertEqual(result["nodes"][0]["nested"][0]["nested"][0]["nested_truncated"], True)

        many = {"messages": [text_node(i, f"U{i}", f"第{i}条") for i in range(150)]}
        media, host, bot, _ = self.make_forward_media([["forwardv2", "many"]], {"many": many})
        result = await media.read_forward(21, max_nodes=100)
        self.assertEqual(result["node_count"], 100)
        self.assertTrue(result["truncated"])
        self.assertEqual(result["omitted_nodes"], 50)
        with self.assertRaises(ValueError):
            await media.read_forward(21, max_nodes=101)
        with self.assertRaises(ValueError):
            await media.read_forward(21, max_depth=4)

    async def test_embedded_nested_content_is_expanded(self):
        inner_nodes = [{"sender": {"user_id": 9, "nickname": "内层"},
                        "message": [{"type": "text", "data": {"text": "内嵌内容"}}]}]
        forward_map = {"outer": {"messages": [
            {"sender": {"user_id": 1, "nickname": "A"},
             "message": [{"type": "forward", "data": {"content": inner_nodes}}]},
            {"sender": {"user_id": 2, "nickname": "B"},
             "message": [{"type": "node", "data": {"user_id": 3, "nickname": "C",
                                                   "content": inner_nodes}}]},
        ]}}
        media, host, bot, _ = self.make_forward_media([["forwardv2", "outer"]], forward_map)
        result = await media.read_forward(21)
        self.assertEqual(len(result["nodes"]), 2)
        first = result["nodes"][0]
        self.assertEqual(first["nested"][0]["text"], "内嵌内容")
        self.assertEqual(first["nested"][0]["sender_name"], "内层")
        second = result["nodes"][1]
        self.assertEqual(second["nested"][0]["text"], "内嵌内容")
        # 内嵌内容已足够，不应再为嵌套节点发起额外 get_forward_msg。
        self.assertEqual([call[0] for call in bot.calls], ["get_forward_msg"])

    async def test_embedded_nested_depth_limit_marks_truncated(self):
        inner = [{"sender": {"user_id": 9, "nickname": "内层"},
                  "message": [{"type": "forward", "data": {"content": []}}]}]
        forward_map = {"outer": {"messages": [
            {"sender": {"user_id": 1, "nickname": "A"},
             "message": [{"type": "forward", "data": {"content": inner}}]},
        ]}}
        media, host, bot, _ = self.make_forward_media([["forwardv2", "outer"]], forward_map)
        result = await media.read_forward(21, max_depth=1)
        self.assertTrue(result["nodes"][0]["nested_truncated"])

    async def test_payload_byte_budget_truncates(self):
        huge = {"messages": [text_node(i, f"U{i}", "字" * 1900) for i in range(100)]}

        media, host, bot, _ = self.make_forward_media([["forwardv2", "huge"]], {"huge": huge})
        result = await media.read_forward(21, max_nodes=100)
        self.assertTrue(result["truncated"])
        self.assertLess(result["node_count"], 100)
        self.assertGreater(result["omitted_nodes"], 0)
        self.assertLessEqual(
            len(json.dumps(result["nodes"], ensure_ascii=False).encode()),
            MEDIA.MAX_FORWARD_PAYLOAD_BYTES,
        )

    async def test_rejects_non_forward_and_other_group(self):
        factory = FakeFactory({
            21: record_row(21, "123", [["text", "普通消息"]]),
            22: record_row(22, "999", [["forwardv2", "x"]]),
        })
        bot = FakeBot()
        media, _ = self.make_media(bot, factory=factory)
        with self.assertRaisesRegex(ValueError, "not a forward message"):
            await media.read_forward(21)
        with self.assertRaisesRegex(ValueError, "does not belong to this group"):
            await media.read_forward(22)
        with self.assertRaises(ValueError):
            await media.read_forward(True)

    async def test_unreadable_forward_reports_clear_error(self):
        media, host, bot, _ = self.make_forward_media([["forwardv2", "gone"]], {})
        with self.assertRaisesRegex(ValueError, "无法打开该合并转发记录"):
            await media.read_forward(21)


class RunnerMediaAuthorizationTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.artifacts = Path(self.tmp.name) / "artifacts"
        self.paths = set()
        self.images = set()
        self.views = []

        def register_image_path(raw):
            if raw is None:
                return
            text = str(raw).strip()
            if not text:
                return
            candidate = Path(text)
            if candidate.is_symlink() or not candidate.is_file():
                return
            if image_suffix(candidate) is None:
                return
            self.images.add(str(candidate.resolve()))

        self.register = register_image_path

    def test_downloaded_image_with_wrong_suffix_gets_readable_view(self):
        path = Path(self.tmp.name) / "a1b2c3d4-shot.bin"
        path.write_bytes(png_bytes())
        result = authorize_download_group_file(
            {"is_image": True, "host_path": str(path), "container_path": "/files/a1b2c3d4-shot.bin"},
            self.artifacts, self.paths, self.views, self.register)
        self.assertTrue(result["host_path"].endswith(".png"))
        self.assertEqual(result["host_path_original"], str(path))
        self.assertEqual(result["container_path"], "/files/a1b2c3d4-shot.bin")
        self.assertIn(str(path), self.paths)
        self.assertIn(result["host_path"], self.paths)
        self.assertEqual(Path(result["host_path"]).read_bytes(), path.read_bytes())
        self.assertIn(str(Path(result["host_path"]).resolve()), self.images)
        self.assertEqual(len(self.views), 1)

    def test_downloaded_image_with_matching_suffix_is_unchanged(self):
        path = Path(self.tmp.name) / "a1b2c3d4-shot.png"
        path.write_bytes(png_bytes())
        result = authorize_download_group_file(
            {"is_image": True, "host_path": str(path)}, self.artifacts, self.paths,
            self.views, self.register)
        self.assertEqual(result["host_path"], str(path))
        self.assertNotIn("host_path_original", result)
        self.assertEqual(self.views, [])
        self.assertIn(str(path.resolve()), self.images)

    def test_forward_image_full_path_is_registered(self):
        path = Path(self.tmp.name) / "cached.png"
        path.write_bytes(b"\xff\xd8\xff" + b"\x00" * 32)
        result = authorize_download_group_file(
            {"full_status": "available", "full_path": str(path), "thumbnail_path": None},
            self.artifacts, self.paths, self.views, self.register)
        self.assertTrue(result["full_path"].endswith(".jpg"))
        self.assertIn(result["full_path"], self.paths)
        self.assertIn(str(Path(result["full_path"]).resolve()), self.images)

    def test_plain_text_file_is_only_readable(self):
        path = Path(self.tmp.name) / "doc.txt"
        path.write_text("hello", encoding="utf-8")
        result = authorize_download_group_file(
            {"is_text": True, "is_image": False, "host_path": str(path)},
            self.artifacts, self.paths, self.views, self.register)
        self.assertEqual(result["host_path"], str(path))
        self.assertIn(str(path), self.paths)
        self.assertEqual(self.images, set())

    def test_forward_media_scan_walks_nested_nodes(self):
        path = Path(self.tmp.name) / "fwd.png"
        path.write_bytes(png_bytes())
        authorize_forward_media(
            {"nodes": [{"images": [{"full_path": str(path), "thumbnail_path": None}],
                        "nested": [{"images": [{"full_path": str(path)}]}]}]},
            self.paths, self.register)
        self.assertIn(str(path), self.paths)
        self.assertIn(str(path.resolve()), self.images)


class AiMessageFormatTest(unittest.TestCase):
    def setUp(self):
        self.format = extract_function(
            "plugins/cs_ai/__init__.py", "_format_ai_message",
            {"Message": Message, "MessageSegment": MessageSegment})

    def test_file_and_forward_segments_carry_record_id(self):
        file_message = Message([MessageSegment(type="file", data={
            "file": "简历.pdf", "file_size": 12600})])
        self.assertEqual(self.format(file_message, record_id=77),
                         "[file:简历.pdf (12.3 KB), record_id=77]")
        self.assertEqual(self.format(file_message), "[file:简历.pdf (12.3 KB)]")
        nameless = Message([MessageSegment(type="file", data={})])
        self.assertEqual(self.format(nameless, record_id=77), "[file, record_id=77]")
        self.assertEqual(self.format(nameless), "[file]")
        forward = Message([MessageSegment(type="forward", data={"id": "x"})])
        self.assertEqual(self.format(forward, record_id=77), "[forward, record_id=77]")
        self.assertEqual(self.format(forward), "[forward]")


class Broker:
    group_id = "123"


class GroupKnowledgeIntegrationTest(GroupMediaBase):
    async def test_new_calls_dispatch_and_validate_params(self):
        bot = FakeBot(files=[{"file_id": "f1", "file_name": "a.txt", "file_size": 1}],
                      urls={"f1": "https://multimedia.nt.qq.com.cn/f1"})
        host = FakeHost(self.tmp.name, bot, factory=FakeFactory())
        self.addCleanup(host.close)
        group = GroupKnowledge(Broker(), bot_provider=lambda: bot,
                               cache=host.cache, files_dir=host.files_dir,
                               factory=FakeFactory())
        result = await group.call("group_files", {"search": "a"})
        self.assertEqual(result["total_files"], 1)
        with self.assertRaises(ValueError):
            await group.call("group_files", {"limit": 0})
        with self.assertRaises(ValueError):
            await group.call("group_files", {"gid": "456"})
        self.assertIn("download_group_file", __import__("ai_runtime.group", fromlist=["CALLS"]).CALLS)
        self.assertIn("read_forward", __import__("ai_runtime.group", fromlist=["CALLS"]).CALLS)

    async def test_missing_factory_and_bot_fail_closed(self):
        group = GroupKnowledge(Broker(), bot_provider=lambda: FakeBot())
        with self.assertRaisesRegex(ValueError, "unavailable"):
            await group.call("read_forward", {"record_id": 1})
        with self.assertRaisesRegex(ValueError, "unavailable"):
            await group.call("download_group_file", {"record_id": 1})

        def broken():
            raise RuntimeError("no qq")

        group = GroupKnowledge(Broker(), bot_provider=broken, factory=FakeFactory())
        with self.assertRaisesRegex(ValueError, "QQ connection unavailable"):
            await group.call("group_files", {})


class SandboxMountTest(unittest.TestCase):
    def test_files_mount_is_read_only_and_optional(self):
        source = (ROOT / "ai_runtime/sandbox.py").read_text(encoding="utf-8")
        self.assertIn('"--mount", f"type=bind,src={self.files_root},dst=/files,readonly"', source)
        for flag in ('"--network","none"', '"--read-only"', '"--cap-drop","ALL"',
                     '"--pids-limit","32"', '"--memory","192m"', '"--cpus","0.5"',
                     '"--security-opt","no-new-privileges"'):
            self.assertIn(flag, source)

    def test_dockerfile_has_document_parsers(self):
        dockerfile = (ROOT / "ai_runtime/sandbox.Dockerfile").read_text(encoding="utf-8")
        for pin in ("pypdf==5.4.0", "openpyxl==3.1.5", "et-xmlfile==2.0.0",
                    "python-docx==1.1.2", "lxml==5.3.1", "typing-extensions==4.12.2"):
            self.assertIn(pin, dockerfile)
        self.assertIn("USER 65534:65534", dockerfile)
        self.assertNotIn("curl", dockerfile)
        self.assertNotIn("wget", dockerfile)


if __name__ == "__main__":
    unittest.main()
