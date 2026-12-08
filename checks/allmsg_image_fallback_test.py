"""离线单测：普通群图缺 rkey 时的 OneBot 原图回传与引用历史图修复。

不连接真实 QQ/生产库；nonebot 与插件依赖全部用内存桩替代。
"""
import asyncio
import base64
import importlib.util
import logging
import sys
import tempfile
import types
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import msgpack

ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(ROOT))

PNG = (b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
       b"\x08\x06\x00\x00\x00\x1f\x15\xc4\x89\x00\x00\x00\nIDATx\x9cc\x00\x01"
       b"\x00\x00\x05\x00\x01\r\n-\xb4\x00\x00\x00\x00IEND\xaeB`\x82")


def _stub_nonebot():
    class Matcher:
        def handle(self):
            return lambda f: f

    nb = types.ModuleType("nonebot")
    nb.logger = logging.getLogger("allmsg-test")
    nb.get_plugin_config = lambda cls: SimpleNamespace()
    nb.on_message = lambda *a, **k: Matcher()
    nb.on_command = lambda *a, **k: Matcher()
    nb.require = lambda name: None
    nb.get_driver = lambda: SimpleNamespace(on_startup=lambda f: f)
    sys.modules["nonebot"] = nb

    plugin = types.ModuleType("nonebot.plugin")
    plugin.PluginMetadata = lambda **k: None
    sys.modules["nonebot.plugin"] = plugin

    params = types.ModuleType("nonebot.params")
    params.CommandArg = object
    sys.modules["nonebot.params"] = params

    for name in ("nonebot.adapters", "nonebot.adapters.onebot"):
        sys.modules[name] = types.ModuleType(name)
    ob11 = types.ModuleType("nonebot.adapters.onebot.v11")

    class Message(list):
        pass

    class MessageSegment:
        def __init__(self, type, data):
            self.type = type
            self.data = data

        @classmethod
        def image(cls, file):
            return cls("image", {"file": file, "url": ""})

    class Bot:
        pass

    class GroupMessageEvent:
        pass

    ob11.Message = Message
    ob11.MessageSegment = MessageSegment
    ob11.Bot = Bot
    ob11.GroupMessageEvent = GroupMessageEvent
    sys.modules["nonebot.adapters.onebot.v11"] = ob11

    exception = types.ModuleType("nonebot.adapters.onebot.v11.exception")

    class ActionFailed(Exception):
        pass

    exception.ActionFailed = ActionFailed
    sys.modules["nonebot.adapters.onebot.v11.exception"] = exception


def _stub_plugins():
    plugins = types.ModuleType("plugins")
    plugins.__path__ = [str(ROOT / "plugins")]
    sys.modules["plugins"] = plugins

    utils = types.ModuleType("plugins.utils")
    utils.getcard = lambda *a, **k: ""
    utils.async_session_factory = None
    utils.get_session = lambda: None
    utils.get_today_start_timestamp = lambda: 0
    utils.local_storage = SimpleNamespace()
    sys.modules["plugins.utils"] = utils

    forward = types.ModuleType("plugins.utils.forward")

    async def send_or_forward_group_text(*a, **k):
        return None

    forward.send_or_forward_group_text = send_or_forward_group_text
    sys.modules["plugins.utils.forward"] = forward

    models = types.ModuleType("plugins.models")
    for name in ("GroupMsg", "ImgCacheInfo", "GroupMember"):
        setattr(models, name, type(name, (), {"id": None}))
    sys.modules["plugins.models"] = models

    chat_history = types.ModuleType("plugins.chat_history")
    chat_history.db = SimpleNamespace(index_group_message=AsyncMock())
    sys.modules["plugins.chat_history"] = chat_history

    # outgoing.py 依赖 Linux fcntl；本测试只覆盖图片兜底，不加载真实发送归档。
    outgoing = types.ModuleType("plugins.allmsg.outgoing")

    async def drain(bot):
        return None

    outgoing.drain = drain
    outgoing.install = lambda: None
    sys.modules["plugins.allmsg.outgoing"] = outgoing


def load_inbound_media():
    """把真实入站暂存模块注册成 allmsg 的子模块，供相对导入命中。"""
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


def load_allmsg():
    _stub_nonebot()
    _stub_plugins()
    load_inbound_media()
    spec = importlib.util.spec_from_file_location("plugins.allmsg", ROOT / "plugins/allmsg/__init__.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules["plugins.allmsg"] = module
    spec.loader.exec_module(module)
    return module


class FakeBot:
    def __init__(self, result=None, message=None):
        self.result = result
        self.message = message
        self.calls = []

    async def call_api(self, api, **kwargs):
        self.calls.append((api, kwargs))
        return self.result

    async def get_msg(self, **kwargs):
        self.calls.append(("get_msg", kwargs))
        return self.message


def test_rkey_detection(module):
    assert module._url_needs_rkey(
        "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=x&spec=0")
    assert module._url_needs_rkey(
        "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=x&rkey=&spec=0")
    assert not module._url_needs_rkey(
        "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=x&spec=0&rkey=abc")
    assert not module._url_needs_rkey("https://gchat.qpic.cn/gchatpic_new/0/0-0-ABC/0")


def test_get_image_without_rkey_uses_onebot(module):
    bot = FakeBot({"base64": base64.b64encode(PNG).decode("ascii")})
    data = asyncio.run(module.get_image(
        "A.png",
        "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=x&spec=0",
        bot=bot,
    ))
    assert data == PNG
    assert bot.calls == [("get_image", {"file": "A.png"})]


def test_get_image_with_rkey_uses_public_url(module):
    class Content:
        async def iter_chunked(self, size):
            yield PNG

    class Response:
        content = Content()

        def raise_for_status(self):
            return None

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    bot = FakeBot({"base64": base64.b64encode(b"wrong").decode("ascii")})
    with patch.object(module, "get_session", lambda: SimpleNamespace(get=lambda url: Response())):
        data = asyncio.run(module.get_image(
            "A.png",
            "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=x&spec=0&rkey=abc",
            bot=bot,
        ))
    assert data == PNG
    assert bot.calls == []


def _run_repair(module, quoted):
    stored = [["text", "看图"], ["imagev2", "error" + "0" * 32, "", ""]]
    bot = FakeBot(message=quoted)
    updates = []

    async def update(record_id, data):
        updates.append(msgpack.loads(data))
        return True

    index_mock = AsyncMock()
    get_image_mock = AsyncMock(return_value=PNG)
    with patch.object(module.db, "get_id_by_mid", AsyncMock(return_value=7)), \
         patch.object(module.db, "get_groupmsg_data", AsyncMock(return_value=msgpack.dumps(stored))), \
         patch.object(module.db, "update_groupmsg_data", update), \
         patch.object(module.db, "touch_img_cache", AsyncMock()), \
         patch.object(module, "get_image", get_image_mock), \
         patch.object(module, "media_cache", lambda: SimpleNamespace(put=lambda content: "a" * 64)), \
         patch.object(module.chat_history_db, "index_group_message", index_mock):
        asyncio.run(module.repair_reply_image(bot, "832126798", 1572535274))
    return updates, get_image_mock, index_mock


def test_repair_reply_image_backfills_error_segment(module):
    updates, _, index_mock = _run_repair(
        module, [SimpleNamespace(type="image", data={"file": "A.png", "url": ""})])
    assert updates, "error 图片段应被回填"
    assert updates[0][1][0] == "imagev2"
    assert not str(updates[0][1][1]).startswith("error")
    assert index_mock.await_count == 1


def test_repair_unpacks_real_dict_message(module):
    quoted = {"message": [{
        "type": "image",
        "data": {"file": "A.png", "url": "", "subType": 1, "summary": "sticker"},
    }]}
    updates, get_image_mock, index_mock = _run_repair(module, quoted)
    assert updates and updates[0][1][2] == 1
    assert updates[0][1][3] == "sticker"
    get_image_mock.assert_awaited_once()
    assert get_image_mock.await_args.args[:2] == ("A.png", "")
    assert index_mock.await_count == 1


def test_repair_unpacks_nested_dict_and_cq_string(module):
    cq = ("[CQ:image,file=B.png,url=https://multimedia.nt.qq.com.cn/download"
          "?appid=1407&amp;fileid=x&amp;spec=0,sub_type=0,summary=hi]")
    quoted = {"data": {"message": [{"type": "text", "data": {"text": "x"}}, cq]}}
    updates, get_image_mock, index_mock = _run_repair(module, quoted)
    assert updates and updates[0][1][2] == "0"
    assert updates[0][1][3] == "hi"
    get_image_mock.assert_awaited_once()
    assert get_image_mock.await_args.args[0] == "B.png"
    assert "fileid=x&spec=0" in get_image_mock.await_args.args[1]
    assert index_mock.await_count == 1


def _store_inbound(module, raw=PNG, *, ttl=60.0, max_single=64 * 1024**2):
    inbound = load_inbound_media()
    inbound.media_store().clear()
    return inbound, inbound.media_store().put(
        raw,
        "png",
        "image/png",
        ttl=ttl,
        max_items=8,
        max_total_bytes=128 * 1024**2,
        max_single_bytes=max_single,
    )


def test_get_image_with_media_id_reads_memory(module):
    inbound, media_id = _store_inbound(module)
    bot = FakeBot({"media_id": media_id})  # 没有 base64，也不该再去要
    data = asyncio.run(module.get_image(
        "A.png",
        "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=x&spec=0",
        bot=bot,
    ))
    assert data == PNG
    assert bot.calls == [("get_image", {"file": "A.png"})]


def test_get_image_media_id_miss_or_expired_falls_back_to_base64(module):
    inbound, media_id = _store_inbound(module, ttl=10.0)
    inbound.media_store()._entries[media_id].expires_at = 0.0  # 模拟短 TTL 过期
    encoded = base64.b64encode(PNG).decode("ascii")
    bot = FakeBot({"media_id": media_id, "base64": encoded})
    data = asyncio.run(module.get_image(
        "A.png",
        "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=x&spec=0",
        bot=bot,
    ))
    assert data == PNG

    bot = FakeBot({"media_id": "a" * 32 + ".png", "base64": encoded})
    data = asyncio.run(module._get_image_via_onebot(bot, "A.png"))
    assert data == PNG


def test_get_image_media_id_over_limit_raises(module):
    oversized = PNG + b"\x00" * (32 * 1024**2)
    _inbound, media_id = _store_inbound(
        module, oversized, max_single=40 * 1024**2)
    bot = FakeBot({"media_id": media_id})
    try:
        asyncio.run(module._get_image_via_onebot(bot, "A.png"))
    except ValueError as exc:
        assert "exceeds download limit" in str(exc)
    else:
        raise AssertionError("oversized inbound image must be rejected")


def main():
    with tempfile.TemporaryDirectory(prefix="csbot-allmsg-test-") as tmp:
        cwd = Path.cwd()
        try:
            import os
            os.chdir(tmp)
            module = load_allmsg()
            test_rkey_detection(module)
            test_get_image_without_rkey_uses_onebot(module)
            test_get_image_with_rkey_uses_public_url(module)
            test_repair_reply_image_backfills_error_segment(module)
            test_repair_unpacks_real_dict_message(module)
            test_repair_unpacks_nested_dict_and_cq_string(module)
            test_get_image_with_media_id_reads_memory(module)
            test_get_image_media_id_miss_or_expired_falls_back_to_base64(module)
            test_get_image_media_id_over_limit_raises(module)
            print("PASS: allmsg image fallback and quoted-image repair")
        finally:
            os.chdir(cwd)


if __name__ == "__main__":
    main()
