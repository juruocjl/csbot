"""离线单测：入站图片 URL 统一补全与仅回环读取端点。

覆盖现场根因（``/对称`` 把纯哈希 ``file`` 拼成 ``https://<hash>.png``）：

* 空/缺 rkey 的 ``url`` + 纯哈希 ``file`` 补全（直接发图、``original_message``、
  ``reply.message`` 三处同步）；
* 回环端点读取 PNG/GIF 原字节，非回环来源与带 ``X-Forwarded-For`` 的请求拒绝；
* 纯文本零 API、已有合法 URL 不改写、``get_image`` 失败 fail-open；
* 模拟 ``uniseg`` builder / ``image_fetch`` 与 ``allmsg.get_image`` 缓存命中。

不连接真实 QQ/生产库；nonebot、插件与 FastAPI 全部用内存桩或 Starlette
``TestClient``（本地 ASGI，不发真实网络请求）。
"""
from __future__ import annotations

import asyncio
import base64
import importlib.util
import os
import sys
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from urllib.parse import urlsplit

ROOT = Path(__file__).parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "checks") not in sys.path:
    sys.path.insert(0, str(ROOT / "checks"))

from allmsg_image_fallback_test import PNG, load_allmsg  # noqa: E402

try:  # 可选依赖：没有 FastAPI 时路由用例跳过，纯逻辑用例仍然全跑
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
except Exception:  # pragma: no cover - bare Python without service deps
    FastAPI = None
    TestClient = None

GIF = (
    b"GIF89a\x01\x00\x01\x00\x80\x00\x00\x00\x00\x00\xff\xff\xff!"
    b"\xf9\x04\x01\x00\x00\x00\x00,\x00\x00\x00\x00\x01\x00\x01\x00\x00\x02\x02D\x01\x00;"
)
HASH = "0783726A43C8E61F172F37B732838015.png"
HASH64 = "a" * 64
BASE_URL = "http://127.0.0.1:18888"

ALLMSG = None
REPAIR = None
INBOUND = None
_TMP = None
_CWD = None


@contextmanager
def env(**values):
    previous = {key: os.environ.get(key) for key in values}
    try:
        for key, value in values.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def setUpModule():
    global ALLMSG, REPAIR, INBOUND, _TMP, _CWD
    _CWD = Path.cwd()
    _TMP = tempfile.TemporaryDirectory(prefix="csbot-imgurl-repair-")
    os.chdir(_TMP.name)
    ALLMSG = load_allmsg()
    REPAIR = sys.modules["plugins.allmsg.inbound_image_repair"]
    INBOUND = sys.modules["plugins.allmsg.inbound_media"]


def tearDownModule():
    global _TMP, _CWD
    if _CWD is not None:
        os.chdir(_CWD)
    if _TMP is not None:
        _TMP.cleanup()
        _TMP = None


class FakeBot:
    def __init__(self, result=None, error=None):
        self.result = result
        self.error = error
        self.calls = []

    async def call_api(self, api, **kwargs):
        self.calls.append((api, kwargs))
        if self.error is not None:
            raise self.error
        if callable(self.result):
            return self.result(kwargs.get("file"))
        return self.result

    async def get_msg(self, **kwargs):  # pragma: no cover - 仅接口对齐
        self.calls.append(("get_msg", kwargs))
        return None


class Segment:
    def __init__(self, type, data):
        self.type = type
        self.data = data


def image_data(file=HASH, url=""):
    return {"file": file, "url": url, "subType": 1, "summary": "[动画表情]"}


def image_seg(file=HASH, url=""):
    return Segment("image", image_data(file, url))


def text_seg(text="哈哈"):
    return Segment("text", {"text": text})


def event_with(message=(), original=None, reply=None):
    return SimpleNamespace(
        post_type="message",
        group_id=832126798,
        message=list(message),
        original_message=list(original if original is not None else message),
        reply=SimpleNamespace(message=list(reply)) if reply is not None else None,
    )


def reset_state():
    INBOUND.media_store().clear()
    REPAIR._FILE_MEDIA.clear()


class RepairDecisionTests(unittest.TestCase):
    def test_hash_and_empty_url_needs_repair(self):
        self.assertTrue(REPAIR.needs_repair(image_data()))
        self.assertTrue(REPAIR.needs_repair({"file": HASH64, "url": ""}))
        self.assertTrue(REPAIR.needs_repair({"file": HASH.lower(), "url": None}))

    def test_missing_rkey_url_needs_repair(self):
        self.assertTrue(REPAIR.needs_repair({
            "file": HASH,
            "url": "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=x&spec=0",
        }))
        self.assertTrue(REPAIR.needs_repair({
            "file": HASH,
            "url": "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=x&rkey=&spec=0",
        }))

    def test_base64_file_needs_repair_without_api(self):
        encoded = "base64://" + base64.b64encode(PNG).decode("ascii")
        self.assertTrue(REPAIR.needs_repair({"file": encoded, "url": ""}))

    def test_valid_url_is_not_rewritten(self):
        self.assertFalse(REPAIR.needs_repair({
            "file": HASH,
            "url": "https://gchat.qpic.cn/gchatpic_new/0/0-0-ABC/0",
        }))
        self.assertFalse(REPAIR.needs_repair({
            "file": HASH,
            "url": "https://multimedia.nt.qq.com.cn/download?appid=1407&fileid=x&rkey=abc",
        }))

    def test_unknown_local_paths_are_left_alone(self):
        for file in ("C:\\tmp\\a.png", "/tmp/a.png", "image.png", "", "file:///tmp/a.png"):
            with self.subTest(file=file):
                self.assertFalse(REPAIR.needs_repair({"file": file, "url": ""}))

    def test_hash_file_pattern_variants(self):
        for good in (HASH, HASH.lower(), HASH64, "a" * 16 + ".gif", "A" * 32 + ".WEBP"):
            with self.subTest(good=good):
                self.assertTrue(REPAIR.is_hash_file(good), good)
        for bad in ("image.png", "a.png", "a" * 15, "a" * 65,
                    "http://x/" + HASH, "base64://" + HASH):
            with self.subTest(bad=bad):
                self.assertFalse(REPAIR.is_hash_file(bad), bad)

    def test_local_repair_url_detection(self):
        self.assertTrue(REPAIR.is_local_repair_url(f"{BASE_URL}/api/inbound-media/{HASH}"))
        self.assertTrue(REPAIR.is_local_repair_url(f"http://localhost:8888/api/inbound-media/{HASH}"))
        self.assertFalse(REPAIR.is_local_repair_url(f"https://cs.ave-mujica.top/api/inbound-media/{HASH}"))
        self.assertFalse(REPAIR.is_local_repair_url(f"{BASE_URL}/api/other/{HASH}"))
        self.assertFalse(REPAIR.is_local_repair_url("https://" + HASH))

    def test_public_override_is_rejected(self):
        with env(CS_INBOUND_IMAGE_REPAIR_BASE_URL="https://evil.example"):
            base = REPAIR.local_base_url()
        self.assertIn(urlsplit(base).hostname, {"127.0.0.1", "::1", "localhost"})
        with env(CS_INBOUND_IMAGE_REPAIR_BASE_URL=BASE_URL + "/"):
            self.assertEqual(REPAIR.local_base_url(), BASE_URL)


class RepairEventTests(unittest.TestCase):
    def setUp(self):
        reset_state()
        self._env = env(
            CS_INBOUND_IMAGE_REPAIR_ENABLE=None,
            CS_INBOUND_IMAGE_REPAIR_BASE_URL=BASE_URL,
            CS_INBOUND_MEDIA_ENABLE=None,
            CS_INBOUND_MEDIA_TTL_SECONDS="60",
            CS_INBOUND_MEDIA_MAX_ITEMS="16",
            CS_INBOUND_MEDIA_MAX_TOTAL_BYTES=str(8 * 1024 * 1024),
            CS_INBOUND_MEDIA_MAX_SINGLE_BYTES=str(8 * 1024 * 1024),
        )
        self._env.__enter__()

    def tearDown(self):
        reset_state()
        self._env.__exit__(None, None, None)

    def test_direct_original_and_reply_are_all_patched_once(self):
        direct = image_seg()
        original = image_seg()
        reply = image_seg()
        bot = FakeBot({"base64": base64.b64encode(PNG).decode("ascii")})
        event = event_with([direct], [original], [reply])
        patched = asyncio.run(REPAIR.repair_event_images(bot, event))
        self.assertEqual(patched, 3)
        self.assertEqual(len(bot.calls), 1)
        self.assertEqual(bot.calls[0], ("get_image", {"file": HASH}))
        urls = {direct.data["url"], original.data["url"], reply.data["url"]}
        self.assertEqual(len(urls), 1)
        self.assertTrue(next(iter(urls)).startswith(f"{BASE_URL}/api/inbound-media/"))
        self.assertNotIn("https://" + HASH, urls)
        self.assertEqual(REPAIR.cached_bytes_for_file(HASH), PNG)

    def test_pure_text_event_makes_zero_api_calls(self):
        bot = FakeBot({"base64": base64.b64encode(PNG).decode("ascii")})
        patched = asyncio.run(REPAIR.repair_event_images(
            bot, event_with([text_seg(), text_seg()])))
        self.assertEqual(patched, 0)
        self.assertEqual(bot.calls, [])

    def test_bot_self_echo_is_skipped(self):
        bot = FakeBot({"base64": base64.b64encode(PNG).decode("ascii")})
        bot.self_id = "669299191"
        event = event_with([image_seg()])
        event.user_id = 669299191
        patched = asyncio.run(REPAIR.repair_event_images(bot, event))
        self.assertEqual(patched, 0)
        self.assertEqual(bot.calls, [])

    def test_valid_url_is_untouched_and_no_api_call(self):
        url = "https://gchat.qpic.cn/gchatpic_new/0/0-0-ABC/0"
        seg = image_seg(url=url)
        bot = FakeBot({"base64": base64.b64encode(PNG).decode("ascii")})
        patched = asyncio.run(REPAIR.repair_event_images(bot, event_with([seg])))
        self.assertEqual(patched, 0)
        self.assertEqual(seg.data["url"], url)
        self.assertEqual(bot.calls, [])

    def test_get_image_failure_fails_open(self):
        seg = image_seg()
        bot = FakeBot(error=RuntimeError("network down"))
        patched = asyncio.run(REPAIR.repair_event_images(bot, event_with([seg])))
        self.assertEqual(patched, 0)
        self.assertEqual(seg.data["url"], "")
        self.assertEqual(len(bot.calls), 1)

    def test_repair_disabled_switch(self):
        seg = image_seg()
        bot = FakeBot({"base64": base64.b64encode(PNG).decode("ascii")})
        with env(CS_INBOUND_IMAGE_REPAIR_ENABLE="0"):
            patched = asyncio.run(REPAIR.repair_event_images(bot, event_with([seg])))
        self.assertEqual(patched, 0)
        self.assertEqual(bot.calls, [])
        self.assertEqual(seg.data["url"], "")

    def test_media_id_result_uses_inbound_store(self):
        media_id = INBOUND.remember_image(PNG)
        self.assertTrue(media_id)
        bot = FakeBot({"media_id": media_id})
        seg = image_seg()
        patched = asyncio.run(REPAIR.repair_event_images(bot, event_with([seg])))
        self.assertEqual(patched, 1)
        self.assertTrue(seg.data["url"].endswith("/api/inbound-media/" + media_id))
        self.assertEqual(INBOUND.lookup(media_id), (PNG, "image/png"))

    def test_base64_file_is_local_and_zero_api(self):
        encoded = "base64://" + base64.b64encode(GIF).decode("ascii")
        seg = image_seg(file=encoded)
        bot = FakeBot(error=AssertionError("base64 不应调用 get_image"))
        patched = asyncio.run(REPAIR.repair_event_images(bot, event_with([seg])))
        self.assertEqual(patched, 1)
        self.assertEqual(bot.calls, [])
        path = urlsplit(seg.data["url"]).path
        media_id = path.rsplit("/", 1)[-1]
        self.assertEqual(INBOUND.lookup(media_id), (GIF, "image/gif"))

    def test_two_images_use_two_api_calls_and_distinct_urls(self):
        second = "b" * 32 + ".gif"
        bot = FakeBot(lambda file: {
            "base64": base64.b64encode(PNG if file == HASH else GIF).decode("ascii")
        })
        first_seg = image_seg()
        second_seg = image_seg(file=second)
        patched = asyncio.run(REPAIR.repair_event_images(
            bot, event_with([first_seg, second_seg])))
        self.assertEqual(patched, 2)
        self.assertEqual([call[1]["file"] for call in bot.calls], [HASH, second])
        self.assertNotEqual(first_seg.data["url"], second_seg.data["url"])

    def test_repeated_file_reuses_cached_url_without_second_api(self):
        bot = FakeBot({"base64": base64.b64encode(PNG).decode("ascii")})
        first = image_seg()
        asyncio.run(REPAIR.repair_event_images(bot, event_with([first])))
        second = image_seg()
        patched = asyncio.run(REPAIR.repair_event_images(bot, event_with([second])))
        self.assertEqual(patched, 1)
        self.assertEqual(len(bot.calls), 1)
        self.assertEqual(second.data["url"], first.data["url"])

    def test_get_image_cache_hit_avoids_second_download(self):
        bot = FakeBot({"base64": base64.b64encode(PNG).decode("ascii")})
        seg = image_seg()
        asyncio.run(REPAIR.repair_event_images(bot, event_with([seg])))
        calls_before = len(bot.calls)
        data = asyncio.run(ALLMSG.get_image(HASH, seg.data["url"], bot=bot))
        self.assertEqual(data, PNG)
        self.assertEqual(len(bot.calls), calls_before)

    def test_repeat_rebuild_treats_repair_url_as_local(self):
        self.assertTrue(ALLMSG._needs_repeat_image_rebuild({
            "file": HASH,
            "url": f"{BASE_URL}/api/inbound-media/abc.png",
        }))
        self.assertFalse(ALLMSG._needs_repeat_image_rebuild({
            "file": HASH,
            "url": "https://gchat.qpic.cn/gchatpic_new/0/0-0-ABC/0",
        }))

    def test_preprocessor_function_is_async(self):
        self.assertTrue(asyncio.iscoroutinefunction(REPAIR._repair_preprocessor))


@unittest.skipUnless(TestClient is not None, "FastAPI is not installed")
class LoopbackRouteTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app = FastAPI()
        INBOUND.register_routes(cls.app)
        cls.loopback = TestClient(cls.app, client=("127.0.0.1", 50000))
        cls.remote = TestClient(cls.app, client=("203.0.113.7", 50000))

    @classmethod
    def tearDownClass(cls):
        cls.loopback.close()
        cls.remote.close()

    def setUp(self):
        INBOUND.media_store().clear()

    def tearDown(self):
        INBOUND.media_store().clear()

    def _store(self, data=PNG):
        media_id = INBOUND.remember_image(data)
        self.assertTrue(media_id)
        return media_id

    def test_loopback_get_serves_exact_png_bytes(self):
        media_id = self._store(PNG)
        response = self.loopback.get(f"/api/inbound-media/{media_id}")
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.content, PNG)
        self.assertEqual(response.headers["content-type"], "image/png")
        self.assertEqual(response.headers["cache-control"], "private, no-store")
        self.assertEqual(response.headers["x-content-type-options"], "nosniff")
        self.assertEqual(response.headers["content-length"], str(len(PNG)))

    def test_loopback_get_preserves_gif_original_bytes(self):
        media_id = self._store(GIF)
        response = self.loopback.get(f"/api/inbound-media/{media_id}")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.content, GIF)
        self.assertEqual(response.headers["content-type"], "image/gif")

    def test_loopback_head_has_headers_but_no_body(self):
        media_id = self._store(PNG)
        response = self.loopback.head(f"/api/inbound-media/{media_id}")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.content, b"")
        self.assertEqual(response.headers["content-length"], str(len(PNG)))
        self.assertEqual(response.headers["content-type"], "image/png")

    def test_non_loopback_source_is_rejected(self):
        media_id = self._store(PNG)
        for method in ("get", "head"):
            with self.subTest(method=method):
                response = getattr(self.remote, method)(f"/api/inbound-media/{media_id}")
                self.assertEqual(response.status_code, 404)
                self.assertEqual(response.content, b"")

    def test_forwarded_headers_are_rejected_even_from_loopback(self):
        media_id = self._store(PNG)
        for headers in (
            {"X-Forwarded-For": "203.0.113.7"},
            {"X-Real-IP": "203.0.113.7"},
            {"Forwarded": "for=203.0.113.7"},
            {"CF-Connecting-IP": "203.0.113.7"},
        ):
            with self.subTest(headers=headers):
                response = self.loopback.get(
                    f"/api/inbound-media/{media_id}", headers=headers)
                self.assertEqual(response.status_code, 404)

    def test_unknown_expired_and_invalid_ids_are_404(self):
        response = self.loopback.get("/api/inbound-media/" + "a" * 32 + ".png")
        self.assertEqual(response.status_code, 404)
        media_id = self._store(PNG)
        INBOUND.media_store()._entries[media_id].expires_at = 0.0
        self.assertEqual(
            self.loopback.get(f"/api/inbound-media/{media_id}").status_code, 404)
        for bad in ("not-a-token", "a" * 32 + ".exe", "../" + "a" * 32 + ".png"):
            with self.subTest(bad=bad):
                self.assertEqual(
                    self.loopback.get(f"/api/inbound-media/{bad}").status_code, 404)

    def test_simulated_uniseg_image_fetch_reads_repaired_url(self):
        """模拟 OneBot V11 builder + memes 的 image_fetch 读取路径。"""
        media_id = self._store(GIF)
        data = {"file": HASH, "url": f"{BASE_URL}/api/inbound-media/{media_id}"}
        # uniseg: Image(url=seg.data.get("url") or seg.data.get("file"), id=...)
        image_url = data.get("url") or data.get("file")
        image_id = data["file"]
        self.assertEqual(image_id, HASH)
        self.assertEqual(image_url, data["url"])
        self.assertNotEqual(image_url, "https://" + HASH)
        # image_fetch: Request("GET", img.url) -> resp.content
        response = self.loopback.get(urlsplit(image_url).path)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.content, GIF)

    def test_broken_builder_would_have_used_hash_as_url(self):
        """反证：未补全时 builder 会把纯哈希 file 当 URL（现场根因）。"""
        data = {"file": HASH, "url": ""}
        self.assertEqual(data.get("url") or data.get("file"), HASH)
        self.assertEqual("https://" + (data.get("url") or data.get("file")),
                         "https://" + HASH)


class SourceWiringTests(unittest.TestCase):
    def test_allmsg_registers_the_preprocessor(self):
        source = (ROOT / "plugins/allmsg/__init__.py").read_text(encoding="utf-8")
        self.assertIn("from .inbound_image_repair import install", source)
        self.assertIn("install_inbound_image_repair()", source)

    def test_inbound_media_exposes_loopback_and_remember(self):
        source = (ROOT / "plugins/allmsg/inbound_media.py").read_text(encoding="utf-8")
        self.assertIn("def remember_image", source)
        self.assertIn("def is_loopback_request", source)
        self.assertIn("app.get(download_path", source)

    def test_backups_exist_for_modified_files(self):
        for name in ("__init__.py", "inbound_media.py"):
            path = ROOT / "plugins/allmsg" / (name + ".bak-20261212-imgurl")
            self.assertTrue(path.is_file(), str(path))

    def test_new_and_modified_sources_stay_lf(self):
        for name in (
            "plugins/allmsg/inbound_image_repair.py",
            "plugins/allmsg/inbound_media.py",
            "plugins/allmsg/__init__.py",
            "checks/inbound_image_url_repair_test.py",
        ):
            self.assertNotIn(b"\r\n", (ROOT / name).read_bytes(), name)


if __name__ == "__main__":
    unittest.main(verbosity=2)
