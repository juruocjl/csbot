"""离线单测：复读入站图片时用本地原图缓存字节重建图片段。

现场 11:55:44 群友连发同一张 164 KB GIF，``plugins/fudu`` 复读时把
``{'type': 'image', 'data': {'file': '1A38...png', 'url': ''}}`` 原样回发，
``llbot`` 的 ``uri2local`` 拒收并抛 ``ActionFailed``。本测试覆盖：

* 缺 URL / 纯哈希 file 的入站图改为本地原图字节（GIF 原字节）重发；
* 已有可用 URL、base64、真实本地绝对路径的图片段不受影响；
* 本地缓存未命中时回退 OneBot 原图回传；
* 两条路都拿不到原图时跳过该图，不抛未捕获异常。

不连接真实 QQ/生产库；nonebot 与插件依赖全部用内存桩替代。
"""
import asyncio
import base64
import os
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "checks"))

from allmsg_image_fallback_test import PNG, load_allmsg  # noqa: E402

GIF = b"GIF89a\x01\x00\x01\x00\x80\x00\x00\x00\x00\x00\xff\xff\xff!" \
      b"\xf9\x04\x01\x00\x00\x00\x00,\x00\x00\x00\x00\x01\x00\x01\x00\x00\x02\x02D\x01\x00;"
HASH = "a" * 64


class Segment:
    """与 OneBot MessageSegment 同形的最小桩（bytes 按真实现转 base64://）。"""

    def __init__(self, type, data):
        self.type = type
        self.data = data

    @classmethod
    def image(cls, file):
        if isinstance(file, bytes):
            file = "base64://" + base64.b64encode(file).decode("ascii")
        return cls("image", {"file": file, "url": ""})


def image_seg(file="1A383C3D45070B0C7752A29E09C4ADC9.png", url=""):
    return Segment("image", {"file": file, "url": url, "subType": 1,
                             "summary": "[动画表情]"})


def text_seg(text="哈哈"):
    return Segment("text", {"text": text})


def _decode(seg):
    assert seg.type == "image"
    assert str(seg.data["file"]).startswith("base64://"), seg.data
    return base64.b64decode(str(seg.data["file"])[9:])


class LeaseCache:
    """按 hash 返回真实文件路径；未注册的 hash 抛 FileNotFoundError。"""

    def __init__(self, root, blobs):
        self.root = Path(root)
        self.blobs = blobs
        (self.root / "full").mkdir(parents=True, exist_ok=True)

    def lease(self, digest):
        cache = self

        class _Lease:
            def __enter__(self):
                if digest not in cache.blobs:
                    raise FileNotFoundError(digest)
                path = cache.root / "full" / f"{digest}.png"
                path.write_bytes(cache.blobs[digest])
                return path

            def __exit__(self, *exc):
                return False

        return _Lease()


def run_build(module, msg, *, record=7, stored=None, blobs=None,
              get_image_result=None, get_image_error=None):
    """跑一遍 build_repeat_message，返回 (payload, dropped, get_image_mock, bot)。"""
    bot = SimpleNamespace()
    tmp = tempfile.mkdtemp(prefix="csbot-repeat-")
    cache = LeaseCache(tmp, blobs or {})
    get_image_mock = AsyncMock(return_value=get_image_result)
    if get_image_error is not None:
        get_image_mock = AsyncMock(side_effect=get_image_error)
    with patch.object(module, "MessageSegment", Segment), \
         patch.object(module.db, "get_id_by_mid", AsyncMock(return_value=record)), \
         patch.object(module.db, "get_groupmsg_data", AsyncMock(return_value=stored)), \
         patch.object(module, "media_cache", lambda: cache), \
         patch.object(module, "get_image", get_image_mock):
        payload, dropped = asyncio.run(module.build_repeat_message(
            bot, "832126798", 1572535274, msg, timestamp=1572535274))
    return payload, dropped, get_image_mock, bot


def test_rebuild_decision(module):
    need = module._needs_repeat_image_rebuild
    # 现场形态：url 为空，file 只剩纯哈希/文件名
    assert need({"file": "1A383C3D45070B0C7752A29E09C4ADC9.png", "url": ""})
    # NT 直链缺 rkey 也回发不了
    assert need({"file": "x.png", "url": "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=x"})
    # 已有可用 URL / base64 / 真实本地绝对路径：保持原样
    assert not need({"file": "x.png", "url": "https://gchat.qpic.cn/gchatpic_new/0/0-0-ABC/0"})
    assert not need({"file": "x.png", "url": "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=x&rkey=abc"})
    assert not need({"file": "base64://QUJD", "url": ""})
    with tempfile.NamedTemporaryFile(suffix=".png", delete=False) as handle:
        path = handle.name
    try:
        assert not need({"file": path, "url": ""})
    finally:
        os.unlink(path)
    # 没有 file 也没有 url：必然需要重建（拿不到就跳过）
    assert need({"file": "", "url": ""})


def test_cached_gif_bytes_are_used(module):
    stored = [["text", "哈哈"], ["imagev2", HASH, "", "[动画表情]"]]
    msg = [text_seg(), image_seg()]
    payload, dropped, get_image_mock, _bot = run_build(
        module, msg, stored=msgpack_dumps(stored), blobs={HASH: GIF})
    assert dropped == 0
    assert len(payload) == 2
    assert payload[1].type == "image"
    assert _decode(payload[1]) == GIF  # 动图原字节，未被转成静态缩略图
    get_image_mock.assert_not_awaited()


def test_cache_miss_falls_back_to_onebot(module):
    stored = [["imagev2", "error" + "0" * 32, "", ""]]
    msg = [image_seg()]
    payload, dropped, get_image_mock, bot = run_build(
        module, msg, stored=msgpack_dumps(stored), get_image_result=GIF)
    assert dropped == 0
    assert _decode(payload[0]) == GIF
    get_image_mock.assert_awaited_once()
    assert get_image_mock.await_args.args[:2] == ("1A383C3D45070B0C7752A29E09C4ADC9.png", "")
    assert get_image_mock.await_args.kwargs["bot"] is bot


def test_unrecoverable_image_is_skipped(module):
    stored = [["text", "哈哈"], ["imagev2", "error" + "0" * 32, "", ""]]
    msg = [text_seg(), image_seg()]
    payload, dropped, _get_image_mock, _bot = run_build(
        module, msg, stored=msgpack_dumps(stored),
        get_image_error=ValueError("image has no accessible bytes or URL"))
    assert dropped == 1
    assert len(payload) == 1 and payload[0].type == "text"


def test_usable_url_segment_is_untouched(module):
    seg = image_seg(url="https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=x&rkey=abc")
    payload, dropped, get_image_mock, _bot = run_build(module, [seg], stored=None)
    assert dropped == 0
    assert payload[0] is seg
    get_image_mock.assert_not_awaited()


def test_two_images_keep_order_and_mixed_sources(module):
    stored = [["imagev2", HASH, "", ""], ["imagev2", "error" + "0" * 32, "", ""]]
    msg = [image_seg("A.png"), image_seg("B.png")]
    payload, dropped, get_image_mock, _bot = run_build(
        module, msg, stored=msgpack_dumps(stored),
        blobs={HASH: GIF}, get_image_result=PNG)
    assert dropped == 0
    assert _decode(payload[0]) == GIF
    assert _decode(payload[1]) == PNG
    get_image_mock.assert_awaited_once()
    assert get_image_mock.await_args.args[0] == "B.png"


def test_text_repeat_skips_db(module):
    """纯文本复读不查归档，避免把高频复读变成额外数据库负载。"""
    msg = [text_seg()]
    with patch.object(module.db, "get_id_by_mid",
                      AsyncMock(side_effect=AssertionError("纯文本不应查库"))):
        payload, dropped = asyncio.run(module.build_repeat_message(
            SimpleNamespace(), "1", 1, msg))
    assert payload is msg
    assert dropped == 0


def test_insert_then_repeat_end_to_end(module):
    """入站归档 -> 复读重建的完整链路：图片顺序与 GIF 原字节都对齐。"""
    from ai_runtime.media import MediaCache

    tmp = tempfile.mkdtemp(prefix="csbot-repeat-e2e-")
    cache = MediaCache(Path(tmp) / "history", budget=4 * 1024**2)
    captured = {}

    async def insert_groupmsg(mid, sid, timestamp, data_bytes):
        captured["data"] = data_bytes
        return 11

    bot = SimpleNamespace()
    msg = [text_seg(), image_seg()]
    try:
        with patch.object(module, "MessageSegment", Segment), \
             patch.object(module, "media_cache", lambda: cache), \
             patch.object(module, "get_image", AsyncMock(return_value=GIF)), \
             patch.object(module.db, "get_id_by_mid", AsyncMock(return_value=-1)), \
             patch.object(module.db, "insert_groupmsg", insert_groupmsg), \
             patch.object(module.db, "touch_img_cache", AsyncMock()), \
             patch.object(module.chat_history_db, "index_group_message", AsyncMock()):
            asyncio.run(module.insert_message(bot, 100, "group_1_2", 1700000000, msg))
        assert captured.get("data")
        with patch.object(module, "MessageSegment", Segment), \
             patch.object(module, "media_cache", lambda: cache), \
             patch.object(module.db, "get_id_by_mid", AsyncMock(return_value=11)), \
             patch.object(module.db, "get_groupmsg_data",
                          AsyncMock(return_value=captured["data"])), \
             patch.object(module, "get_image",
                          AsyncMock(side_effect=AssertionError("应优先命中本地原图缓存"))):
            payload, dropped = asyncio.run(module.build_repeat_message(
                bot, "1", 100, msg, timestamp=1700000000))
        assert dropped == 0
        assert len(payload) == 2
        assert _decode(payload[1]) == GIF
    finally:
        cache.db.close()


def test_media_cache_keeps_gif_original_bytes():
    """真实 MediaCache 的 full/<hash>.png 必须是入站原字节，缩略图不会覆盖动图。"""
    from ai_runtime.media import MediaCache

    with tempfile.TemporaryDirectory(prefix="csbot-media-cache-") as tmp:
        cache = MediaCache(Path(tmp) / "history", budget=4 * 1024**2)
        try:
            digest = cache.put(GIF)
            with cache.lease(digest) as path:
                assert path.read_bytes() == GIF
            info = cache.info(digest)
            assert info["mime"] == "image/gif"
            assert info["width"] == 1
        finally:
            cache.db.close()  # Windows 下不关连接会锁住临时目录删除


def test_fudu_send_point_uses_rebuilt_payload():
    """复读发送点必须走重建后的 payload，不能再回发原始入站图片段。"""
    source = (ROOT / "plugins/fudu/__init__.py").read_text(encoding="utf-8")
    assert "from ..allmsg import build_repeat_message" in source
    assert "build_repeat_message(" in source
    assert "message=repeat_msg" in source
    assert "message=msg)" not in source


def msgpack_dumps(value):
    import msgpack  # 延迟导入，避免离线环境顶层缺依赖时整个测试文件不可用
    return msgpack.dumps(value)


def main():
    with tempfile.TemporaryDirectory(prefix="csbot-allmsg-repeat-test-") as tmp:
        cwd = Path.cwd()
        try:
            os.chdir(tmp)
            module = load_allmsg()
            test_rebuild_decision(module)
            test_cached_gif_bytes_are_used(module)
            test_cache_miss_falls_back_to_onebot(module)
            test_unrecoverable_image_is_skipped(module)
            test_usable_url_segment_is_untouched(module)
            test_two_images_keep_order_and_mixed_sources(module)
            test_text_repeat_skips_db(module)
            test_insert_then_repeat_end_to_end(module)
            test_media_cache_keeps_gif_original_bytes()
            test_fudu_send_point_uses_rebuilt_payload()
            print("PASS: allmsg repeat image rebuild (10 cases)")
        finally:
            os.chdir(cwd)


if __name__ == "__main__":
    main()
