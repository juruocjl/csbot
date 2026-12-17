#!/usr/bin/env python3
"""Offline checks for the outgoing large-image temporary HTTP links.

No network, no database, no QQ message and no service restart. The store and the
payload rewriter are standard library only, so most cases run on a bare Windows
Python; the FastAPI route is exercised with Starlette's ``TestClient`` when
FastAPI is installed and skipped otherwise.

Covered here:
  * magic sniffing (PNG/JPEG/GIF/WebP) and unknown binaries
  * size threshold, ``min_bytes=0`` and the disable/empty-base switches
  * ``GET``/``HEAD`` headers, expired tokens and invalid paths returning 404
  * item-count, total-byte, single-image limits and LRU eviction
  * fail-open on corrupt base64 and on a store failure
  * ordinary messages plus merged-forward node recursion
  * archive compatibility: ``plugins/allmsg/outgoing.py`` stages the original
    base64 pixels before the wire payload is rewritten to a URL
"""
from __future__ import annotations

import asyncio
import base64
import importlib.util
import json
import os
import sys
import types
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

try:  # 可选依赖：没有 FastAPI 时路由用例跳过，纯逻辑用例仍然全跑
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
except Exception:  # pragma: no cover - bare Python without service deps
    FastAPI = None
    TestClient = None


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


# --------------------------------------------------------------------- stubs
WIRE: list[dict] = []


class _MessageSegment:
    def __init__(self, seg_type="text", data=None):
        self.type = seg_type
        self.data = dict(data or {})


class _Message(list):
    def __init__(self, value=None):
        if value is None:
            super().__init__()
        elif isinstance(value, str):
            super().__init__([_MessageSegment("text", {"text": value})])
        elif isinstance(value, _MessageSegment):
            super().__init__([value])
        else:
            super().__init__(value)


class _Bot:
    self_id = "999000111"

    async def call_api(self, api, **data):
        WIRE.append({"api": api, "data": data})
        return {}


class _ActionFailed(Exception):
    pass


class FakeStateStore:
    def __init__(self):
        self.staged: list[dict] = []
        self.updates: list[tuple] = []
        self.results: list[tuple] = []

    def stage(self, bot_id, group_id, api, payload, run):
        self.staged.append({"bot_id": bot_id, "group_id": group_id, "api": api,
                            "payload": payload, "run": run})
        return len(self.staged)

    def outbound_result(self, key, mid):
        self.results.append((key, mid))

    def execute(self, sql, params=None):
        self.updates.append((sql, params))


STORE = FakeStateStore()


def _noop(*_args, **_kwargs):
    return None


async def _async_noop(*_args, **_kwargs):
    return None


def _build_stubs() -> None:
    """Install minimal stand-ins so ``outgoing.py`` loads without NoneBot/DB."""
    nonebot = types.ModuleType("nonebot")
    nonebot.get_driver = lambda: types.SimpleNamespace(on_bot_connect=lambda fn: fn)
    nonebot.logger = types.SimpleNamespace(
        warning=_noop, debug=_noop, info=_noop, error=_noop, exception=_noop
    )
    adapters = types.ModuleType("nonebot.adapters")
    onebot = types.ModuleType("nonebot.adapters.onebot")
    v11 = types.ModuleType("nonebot.adapters.onebot.v11")
    exception = types.ModuleType("nonebot.adapters.onebot.v11.exception")
    v11.Bot = _Bot
    v11.Message = _Message
    v11.MessageSegment = _MessageSegment
    exception.ActionFailed = _ActionFailed
    nonebot.adapters = adapters
    adapters.onebot = onebot
    onebot.v11 = v11
    v11.exception = exception

    ai_runtime = types.ModuleType("ai_runtime")
    store_mod = types.ModuleType("ai_runtime.store")
    store_mod.state_store = lambda: STORE
    archive = types.ModuleType("ai_runtime.image_archive")
    archive.MARKER = "__csbot_image_marker__"
    archive.validate_metadata = lambda value: value

    apscheduler = types.ModuleType("nonebot_plugin_apscheduler")
    apscheduler.scheduler = types.SimpleNamespace(
        scheduled_job=lambda *_a, **_k: (lambda fn: fn)
    )

    plugins_pkg = types.ModuleType("plugins")
    plugins_pkg.__path__ = [str(REPO / "plugins")]
    allmsg_pkg = types.ModuleType("plugins.allmsg")
    allmsg_pkg.__path__ = [str(REPO / "plugins" / "allmsg")]
    allmsg_pkg.snapshot_outgoing_ats = _async_noop
    allmsg_pkg.insert_message = _async_noop
    allmsg_pkg.db = types.SimpleNamespace(get_id_by_mid=_async_noop)

    sys.modules.update({
        "nonebot": nonebot,
        "nonebot.adapters": adapters,
        "nonebot.adapters.onebot": onebot,
        "nonebot.adapters.onebot.v11": v11,
        "nonebot.adapters.onebot.v11.exception": exception,
        "nonebot_plugin_apscheduler": apscheduler,
        "ai_runtime": ai_runtime,
        "ai_runtime.store": store_mod,
        "ai_runtime.image_archive": archive,
        "plugins": plugins_pkg,
        "plugins.allmsg": allmsg_pkg,
    })


MEDIA_NAME = "plugins.allmsg.outbound_media"


def load_media():
    module = sys.modules.get(MEDIA_NAME)
    if module is not None:
        return module
    _build_stubs()
    spec = importlib.util.spec_from_file_location(
        MEDIA_NAME, REPO / "plugins/allmsg/outbound_media.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[MEDIA_NAME] = module
    spec.loader.exec_module(module)
    return module


def load_outgoing():
    module = sys.modules.get("plugins.allmsg.outgoing")
    if module is not None:
        return module
    load_media()
    spec = importlib.util.spec_from_file_location(
        "plugins.allmsg.outgoing", REPO / "plugins/allmsg/outgoing.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules["plugins.allmsg.outgoing"] = module
    spec.loader.exec_module(module)
    module.install()
    return module


# ------------------------------------------------------------------ fixtures
def png(size: int) -> bytes:
    return b"\x89PNG\r\n\x1a\n" + b"\x00" * max(0, size - 8)


def jpeg(size: int) -> bytes:
    return b"\xff\xd8\xff\xe0" + b"\x00" * max(0, size - 4)


def gif(size: int) -> bytes:
    return b"GIF89a" + b"\x00" * max(0, size - 6)


def webp(size: int) -> bytes:
    body = max(0, size - 12)
    return b"RIFF" + body.to_bytes(4, "little") + b"WEBP" + b"\x00" * body


def b64(data: bytes) -> str:
    return "base64://" + base64.b64encode(data).decode("ascii")


def image_segment(data: bytes) -> dict:
    return {"type": "image", "data": {"file": b64(data)}}


def settings_for(media, **overrides):
    values = {
        "enabled": True,
        "base_url": "https://cs.example.test",
        "min_bytes": 1024,
        "ttl_seconds": 180.0,
        "max_items": 8,
        "max_total_bytes": 1 << 20,
    }
    values.update(overrides)
    return media.Settings(**values)


def filename_of(url: str) -> str:
    return url.rsplit("/", 1)[-1]


# ------------------------------------------------------------------- rewrites
class RewriteTests(unittest.TestCase):
    def setUp(self):
        self.media = load_media()
        self.media.media_store().clear()

    def tearDown(self):
        self.media.media_store().clear()

    def test_small_image_and_inline_sources_stay_inline(self):
        settings = settings_for(self.media, min_bytes=4096)
        original = b64(png(2048))
        payload = [
            {"type": "text", "data": {"text": "hi"}},
            {"type": "image", "data": {"file": original}},
        ]
        result = self.media.rewrite_outbound_message(payload, settings=settings)
        self.assertEqual(result[1]["data"]["file"], original)
        self.assertEqual(self.media.media_store().stats()["items"], 0)

        # 已经可寻址的图源与远端容器路径一律原样放行（尤其是 /app/imgs）。
        untouched = [
            {"type": "image", "data": {"file": "https://example/a.png"}},
            {"type": "image", "data": {"file": "http://example/a.png"}},
            {"type": "image", "data": {"file": "file:///app/imgs/pic/cat.png"}},
            {"type": "image", "data": {"file": "cat.png"}},
            {"type": "image", "data": {"file": b64(b"BM" + b"\x00" * 8192)}},
        ]
        result = self.media.rewrite_outbound_message(untouched, settings=settings_for(self.media, min_bytes=0))
        for before, after in zip(untouched, result):
            self.assertEqual(after["data"]["file"], before["data"]["file"])
        self.assertEqual(self.media.media_store().stats()["items"], 0)

    def test_large_base64_becomes_url_and_serves_exact_bytes(self):
        raw = png(4096)
        original = b64(raw)
        payload = [
            {"type": "text", "data": {"text": "look"}},
            {"type": "image", "data": {"file": original}},
        ]
        result = self.media.rewrite_outbound_message(payload, settings=settings_for(self.media))
        url = result[1]["data"]["file"]
        self.assertTrue(url.startswith("https://cs.example.test/api/outbound-media/"), url)
        self.assertEqual(result[0]["data"]["text"], "look")
        # 入参不被就地修改：调用方/归档仍持有原始 base64。
        self.assertEqual(payload[1]["data"]["file"], original)
        name = filename_of(url)
        self.assertRegex(name, self.media.FILENAME_PATTERN)
        entry = self.media.lookup(name)
        self.assertIsNotNone(entry)
        self.assertEqual(entry[0], raw)
        self.assertEqual(entry[1], "image/png")

    def test_magic_detection_and_extensions(self):
        cases = ((png, "png", "image/png"), (jpeg, "jpg", "image/jpeg"),
                 (gif, "gif", "image/gif"), (webp, "webp", "image/webp"))
        settings = settings_for(self.media, min_bytes=0)
        for factory, ext, mime in cases:
            with self.subTest(ext=ext):
                result = self.media.rewrite_outbound_message(
                    [image_segment(factory(2048))], settings=settings)
                name = filename_of(result[0]["data"]["file"])
                self.assertTrue(name.endswith(f".{ext}"), name)
                entry = self.media.lookup(name)
                self.assertEqual(entry[1], mime)

    def test_unknown_magic_is_kept_inline(self):
        raw = b"ID3\x04" + b"\x00" * 4096  # 既不是图片格式，也不在白名单里
        original = b64(raw)
        result = self.media.rewrite_outbound_message(
            [{"type": "image", "data": {"file": original}}],
            settings=settings_for(self.media, min_bytes=0))
        self.assertEqual(result[0]["data"]["file"], original)

    def test_forward_nodes_are_rewritten_recursively(self):
        big = b64(png(4096))
        payload = [{
            "type": "node",
            "data": {
                "name": "展示名",
                "uin": "777",
                "content": [
                    {"type": "text", "data": {"text": "keep me"}},
                    {"type": "image", "data": {"file": big}},
                    {"type": "node", "data": {"name": "inner", "content": [
                        {"type": "image", "data": {"file": b64(png(8192))}},
                    ]}},
                ],
            },
        }]
        result = self.media.rewrite_outbound_message(payload, settings=settings_for(self.media))
        content = result[0]["data"]["content"]
        self.assertEqual(content[0]["data"]["text"], "keep me")
        self.assertTrue(content[1]["data"]["file"].startswith("https://cs.example.test/"))
        inner = content[2]["data"]["content"][0]["data"]["file"]
        self.assertTrue(inner.startswith("https://cs.example.test/"))
        self.assertEqual(payload[0]["data"]["content"][1]["data"]["file"], big)

    def test_disable_switch_and_empty_base_url(self):
        raw = b64(png(4096))
        with env(CS_OUTBOUND_IMAGE_URL_ENABLE="0",
                 CS_OUTBOUND_IMAGE_URL_BASE=None):
            settings = self.media.Settings.from_env()
            self.assertFalse(settings.rewriting)
            result = self.media.rewrite_outbound_message(
                [{"type": "image", "data": {"file": raw}}])
            self.assertEqual(result[0]["data"]["file"], raw)
        with env(CS_OUTBOUND_IMAGE_URL_ENABLE="false",
                 CS_OUTBOUND_IMAGE_URL_BASE="",):
            self.assertFalse(self.media.Settings.from_env().rewriting)

    def test_loopback_base_url_keeps_same_host_downloads_off_the_tunnel(self):
        raw = png(4096)
        with env(CS_OUTBOUND_IMAGE_URL_ENABLE=None,
                 CS_OUTBOUND_IMAGE_URL_BASE="http://127.0.0.1:8888",
                 CS_OUTBOUND_IMAGE_MIN_BYTES="1024"):
            result = self.media.rewrite_outbound_message([image_segment(raw)])
        url = result[0]["data"]["file"]
        self.assertTrue(url.startswith("http://127.0.0.1:8888/api/outbound-media/"), url)
        self.assertEqual(self.media.lookup(filename_of(url))[0], raw)

    def test_env_defaults_and_clamping(self):
        keys = ("CS_OUTBOUND_IMAGE_URL_ENABLE", "CS_OUTBOUND_IMAGE_URL_BASE",
                "CS_OUTBOUND_IMAGE_MIN_BYTES", "CS_OUTBOUND_IMAGE_TTL_SECONDS",
                "CS_OUTBOUND_IMAGE_MAX_ITEMS", "CS_OUTBOUND_IMAGE_MAX_TOTAL_BYTES")
        with env(**{key: None for key in keys}):
            settings = self.media.Settings.from_env()
            self.assertTrue(settings.rewriting)
            self.assertEqual(settings.base_url, "https://cs.ave-mujica.top")
            self.assertEqual(settings.min_bytes, 32768)
            self.assertEqual(settings.ttl_seconds, 180.0)
            self.assertEqual(settings.max_items, 256)
            self.assertEqual(settings.max_total_bytes, 128 * 1024 * 1024)
        with env(CS_OUTBOUND_IMAGE_URL_BASE=" https://edge.example/ ",
                 CS_OUTBOUND_IMAGE_MIN_BYTES="abc",
                 CS_OUTBOUND_IMAGE_TTL_SECONDS="nan",
                 CS_OUTBOUND_IMAGE_MAX_ITEMS="-3"):
            settings = self.media.Settings.from_env()
            self.assertEqual(settings.base_url, "https://edge.example")
            self.assertEqual(settings.min_bytes, 32768)
            self.assertEqual(settings.ttl_seconds, 180.0)
            self.assertEqual(settings.max_items, 1)

    def test_min_bytes_zero_rewrites_tiny_images(self):
        result = self.media.rewrite_outbound_message(
            [image_segment(png(8))], settings=settings_for(self.media, min_bytes=0))
        self.assertTrue(result[0]["data"]["file"].startswith("https://cs.example.test/"))

    def test_corrupt_base64_fails_open(self):
        for bad in ("base64://!!!!not-base64!!!!", "base64://", "base64://QUJD"):
            with self.subTest(value=bad):
                result = self.media.rewrite_outbound_message(
                    [{"type": "image", "data": {"file": bad}}],
                    settings=settings_for(self.media, min_bytes=0))
                self.assertEqual(result[0]["data"]["file"], bad)

    def test_store_failure_fails_open(self):
        class BrokenStore:
            def put(self, *_args, **_kwargs):
                raise RuntimeError("synthetic store failure")

        original = b64(png(4096))
        payload = [{"type": "image", "data": {"file": original}}]
        with patch.object(self.media, "_STORE", BrokenStore()):
            result = self.media.rewrite_outbound_message(payload, settings=settings_for(self.media))
        self.assertEqual(result[0]["data"]["file"], original)

    def test_string_and_non_segment_values_pass_through(self):
        self.assertEqual(self.media.rewrite_outbound_message("plain text"), "plain text")
        self.assertIsNone(self.media.rewrite_outbound_message(None))
        payload = [{"type": "node", "data": {"id": "12345"}}]
        self.assertEqual(self.media.rewrite_outbound_message(payload), payload)


# ---------------------------------------------------------------------- store
class StoreTests(unittest.TestCase):
    def setUp(self):
        self.media = load_media()
        self.store = self.media.OutboundMediaStore()

    def put(self, data, **overrides):
        values = {"ttl": 180.0, "max_items": 8, "max_total_bytes": 1 << 20}
        values.update(overrides)
        return self.store.put(data, "png", "image/png", **values)

    def test_roundtrip_and_pattern(self):
        name = self.put(png(2048))
        self.assertIsNotNone(name)
        self.assertRegex(name, self.media.FILENAME_PATTERN)
        self.assertEqual(len(name.split(".")[0]), 32)
        self.assertEqual(self.store.get(name)[1], "image/png")
        self.assertEqual(self.store.stats(), {"items": 1, "total_bytes": 2048})

    def test_same_bytes_share_one_entry(self):
        first = self.put(png(2048))
        second = self.put(png(2048))
        self.assertEqual(first, second)
        self.assertEqual(self.store.stats()["items"], 1)

    def test_expired_entry_is_gone(self):
        name = self.put(png(2048), ttl=10, now=1000.0)
        self.assertIsNotNone(self.store.get(name, now=1005.0))
        self.assertIsNone(self.store.get(name, now=1011.0))
        self.assertEqual(self.store.stats(), {"items": 0, "total_bytes": 0})

    def test_max_items_evicts_the_oldest(self):
        first = self.put(png(2048), max_items=2)
        second = self.put(png(3072), max_items=2)
        third = self.put(png(4096), max_items=2)
        self.assertIsNone(self.store.get(first))
        self.assertIsNotNone(self.store.get(second))
        self.assertIsNotNone(self.store.get(third))
        self.assertEqual(self.store.stats()["items"], 2)

    def test_read_touches_lru_order(self):
        first = self.put(png(2048), max_items=2)
        second = self.put(png(3072), max_items=2)
        self.assertIsNotNone(self.store.get(first))
        self.put(png(4096), max_items=2)
        self.assertIsNotNone(self.store.get(first))
        self.assertIsNone(self.store.get(second))

    def test_total_bytes_eviction(self):
        first = self.put(png(600), max_total_bytes=1000)
        second = self.put(png(700), max_total_bytes=1000)
        self.assertIsNone(self.store.get(first))
        self.assertIsNotNone(self.store.get(second))
        self.assertLessEqual(self.store.stats()["total_bytes"], 1000)

    def test_single_image_limit_refuses_and_degrades(self):
        with patch.object(self.media, "SINGLE_IMAGE_MAX_BYTES", 1024):
            self.assertIsNone(self.put(png(2048)))
        self.assertEqual(self.store.stats(), {"items": 0, "total_bytes": 0})
        self.assertIsNone(self.put(png(2048), max_total_bytes=1024))
        self.assertEqual(self.media.SINGLE_IMAGE_MAX_BYTES, 20 * 1024 * 1024)

    def test_invalid_names_are_rejected(self):
        for name in ("../../etc/passwd", "abc.png", "a" * 32 + ".exe", "a" * 10 + ".png",
                     "a" * 65 + ".png", ""):
            with self.subTest(name=name):
                self.assertIsNone(self.store.get(name))

    def test_concurrent_put_and_get_keep_the_books(self):
        import threading

        errors: list[BaseException] = []

        def worker(index: int):
            try:
                for _ in range(25):
                    name = self.put(png(2048 + index * 8), max_items=4,
                                    max_total_bytes=1 << 20)
                    self.assertIsNotNone(name)
                    self.store.get(name)
            except BaseException as exc:  # 线程里 fail 也要让主线程看到
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(index,)) for index in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        stats = self.store.stats()
        self.assertLessEqual(stats["items"], 4)
        self.assertGreaterEqual(stats["total_bytes"], 0)


# ---------------------------------------------------------------------- route
@unittest.skipUnless(TestClient is not None, "FastAPI is not installed")
class RouteTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.media = load_media()
        cls.app = FastAPI()
        cls.media.register_routes(cls.app)
        cls.client = TestClient(cls.app)

    @classmethod
    def tearDownClass(cls):
        cls.client.close()

    def setUp(self):
        self.media.media_store().clear()

    def tearDown(self):
        self.media.media_store().clear()

    def _store(self, raw) -> str:
        return self.media.media_store().put(
            raw, "png", "image/png", ttl=180.0, max_items=8, max_total_bytes=1 << 20)

    def test_route_accepts_get_and_head(self):
        routes = [route for route in self.app.routes
                  if getattr(route, "path", None) == "/api/outbound-media/{filename}"]
        self.assertEqual(len(routes), 2)
        # HEAD 先注册，避免框架把 HEAD 自动补进 GET 路由时被截走响应体。
        self.assertEqual(routes[0].endpoint.__name__, "outbound_media_head")
        self.assertIn("HEAD", routes[0].methods)
        self.assertIn("GET", routes[1].methods)

    def test_head_response_object_has_headers_but_no_body(self):
        raw = png(2048)
        name = self._store(raw)
        response = self.media._serve(name, with_body=False)
        self.assertEqual(response.body, b"")
        self.assertEqual(response.headers["content-length"], str(len(raw)))
        self.assertEqual(response.headers["content-type"], "image/png")
        self.assertEqual(response.headers["cache-control"], "private, no-store")

    def test_get_returns_pixels_with_safe_headers(self):
        raw = png(2048)
        name = self._store(raw)
        response = self.client.get(f"/api/outbound-media/{name}")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.content, raw)
        self.assertEqual(response.headers["content-type"], "image/png")
        self.assertEqual(response.headers["content-length"], str(len(raw)))
        self.assertEqual(response.headers["cache-control"], "private, no-store")
        self.assertEqual(response.headers["x-content-type-options"], "nosniff")

    def test_head_has_headers_but_no_body(self):
        raw = png(2048)
        name = self._store(raw)
        response = self.client.head(f"/api/outbound-media/{name}")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.content, b"")
        self.assertEqual(response.headers["content-type"], "image/png")
        self.assertEqual(response.headers["content-length"], str(len(raw)))
        self.assertEqual(response.headers["x-content-type-options"], "nosniff")

    def test_missing_expired_and_invalid_return_404(self):
        raw = png(2048)
        name = self._store(raw)
        self.assertEqual(self.client.get("/api/outbound-media/" + "a" * 32 + ".png").status_code, 404)
        self.assertEqual(self.client.get("/api/outbound-media/not-a-token.png").status_code, 404)
        self.assertEqual(self.client.get("/api/outbound-media/x.exe").status_code, 404)
        self.assertEqual(self.client.get("/api/outbound-media/..%2Fetc%2Fpasswd").status_code, 404)
        self.media.media_store()._entries[name].expires_at = 0.0  # 模拟 TTL 到期
        self.assertEqual(self.client.get(f"/api/outbound-media/{name}").status_code, 404)
        self.assertEqual(self.client.head(f"/api/outbound-media/{name}").status_code, 404)

    def test_other_methods_are_not_served(self):
        raw = png(2048)
        name = self._store(raw)
        self.assertEqual(self.client.post(f"/api/outbound-media/{name}").status_code, 405)


# ------------------------------------------------------------------ outgoing
class OutgoingIntegrationTests(unittest.TestCase):
    """`outgoing.install()` 归档原始像素，只把 wire payload 换成 URL。"""

    @classmethod
    def setUpClass(cls):
        cls.media = load_media()
        cls.outgoing = load_outgoing()
        cls.bot = _Bot()

    def setUp(self):
        WIRE.clear()
        STORE.staged.clear()
        STORE.updates.clear()
        self.media.media_store().clear()

    def _env(self):
        return env(CS_OUTBOUND_IMAGE_URL_ENABLE=None,
                   CS_OUTBOUND_IMAGE_URL_BASE="https://cs.test",
                   CS_OUTBOUND_IMAGE_MIN_BYTES="1024",
                   CS_OUTBOUND_IMAGE_TTL_SECONDS=None,
                   CS_OUTBOUND_IMAGE_MAX_ITEMS=None,
                   CS_OUTBOUND_IMAGE_MAX_TOTAL_BYTES=None)

    def test_group_send_archives_pixels_and_wires_a_url(self):
        raw = png(4096)
        original = b64(raw)
        message = _Message([
            _MessageSegment("text", {"text": "文字"}),
            _MessageSegment("image", {"file": original}),
        ])
        with self._env():
            asyncio.run(self.bot.call_api("send_group_msg", group_id=9911, message=message))
        self.assertEqual(len(STORE.staged), 1)
        staged = json.dumps(STORE.staged[0]["payload"], ensure_ascii=False)
        self.assertIn("base64://", staged)
        self.assertNotIn("/api/outbound-media/", staged)
        wire = WIRE[-1]["data"]["message"]
        self.assertEqual(wire[0]["data"]["text"], "文字")
        url = wire[1]["data"]["file"]
        self.assertTrue(url.startswith("https://cs.test/api/outbound-media/"), url)
        self.assertEqual(self.media.lookup(filename_of(url))[0], raw)

    def test_small_group_image_keeps_inline_pixels(self):
        original = b64(png(512))
        with self._env():
            asyncio.run(self.bot.call_api(
                "send_group_msg", group_id=9911,
                message=_Message([_MessageSegment("image", {"file": original})])))
        self.assertEqual(WIRE[-1]["data"]["message"][0]["data"]["file"], original)

    def test_private_send_rewrites_without_archiving(self):
        raw = png(4096)
        with self._env():
            asyncio.run(self.bot.call_api(
                "send_private_msg", user_id=12345,
                message=_Message([_MessageSegment("image", {"file": b64(raw)})])))
        self.assertEqual(STORE.staged, [])
        url = WIRE[-1]["data"]["message"][0]["data"]["file"]
        self.assertTrue(url.startswith("https://cs.test/api/outbound-media/"), url)
        self.assertEqual(self.media.lookup(filename_of(url))[0], raw)

    def test_forward_nodes_are_rewritten_after_archiving(self):
        raw = png(4096)
        messages = [{
            "type": "node",
            "data": {"name": "n", "uin": "777", "content": [
                {"type": "text", "data": {"text": "forward"}},
                {"type": "image", "data": {"file": b64(raw)}},
            ]},
        }]
        with self._env():
            asyncio.run(self.bot.call_api(
                "send_group_forward_msg", group_id=9911, messages=messages))
        staged = json.dumps(STORE.staged[0]["payload"], ensure_ascii=False)
        self.assertIn("base64://", staged)
        self.assertNotIn("/api/outbound-media/", staged)
        content = WIRE[-1]["data"]["messages"][0]["data"]["content"]
        self.assertEqual(content[0]["data"]["text"], "forward")
        self.assertTrue(content[1]["data"]["file"].startswith("https://cs.test/"))

    def test_send_msg_group_path_is_archived_and_rewritten(self):
        raw = png(4096)
        with self._env():
            asyncio.run(self.bot.call_api(
                "send_msg", group_id=9911, message_type="group",
                message=_Message([_MessageSegment("image", {"file": b64(raw)})])))
        self.assertIn("base64://", json.dumps(STORE.staged[0]["payload"]))
        self.assertTrue(WIRE[-1]["data"]["message"][0]["data"]["file"].startswith("https://cs.test/"))

    def test_switched_off_keeps_the_original_wire_payload(self):
        raw = b64(png(4096))
        with env(CS_OUTBOUND_IMAGE_URL_ENABLE="0",
                 CS_OUTBOUND_IMAGE_URL_BASE="https://cs.test",
                 CS_OUTBOUND_IMAGE_MIN_BYTES="1024"):
            asyncio.run(self.bot.call_api(
                "send_group_msg", group_id=9911,
                message=_Message([_MessageSegment("image", {"file": raw})])))
        self.assertEqual(WIRE[-1]["data"]["message"][0]["data"]["file"], raw)
        self.assertEqual(self.media.media_store().stats()["items"], 0)

    def test_archived_payload_matches_the_pre_rewrite_pixels(self):
        raw = png(4096)
        original = b64(raw)
        with self._env():
            asyncio.run(self.bot.call_api(
                "send_group_msg", group_id=9911,
                message=_Message([_MessageSegment("image", {"file": original})])))
        frozen = STORE.staged[0]["payload"]
        self.assertEqual(frozen[0]["type"], "image")
        self.assertEqual(frozen[0]["data"]["file"], original)
        self.assertNotEqual(WIRE[-1]["data"]["message"][0]["data"]["file"], original)


class SourceWiringTests(unittest.TestCase):
    """守住「先归档原始像素、后改写 wire payload」的顺序，防止后续重构破坏历史。"""

    def test_outgoing_rewrites_after_staging(self):
        source = (REPO / "plugins/allmsg/outgoing.py").read_text(encoding="utf-8")

        def position(needle):
            found = source.find(needle)
            self.assertNotEqual(found, -1, needle)
            return found

        # store.stage is offloaded through asyncio.to_thread; the call site is
        # what must still run before the wire payload is rewritten.
        staged = position("store.stage, str(self.self_id)")
        wire = position("data[field] = wire_message(")
        rewrite = source.find("data = await rewrite_media_payload(api, data)", wire)
        self.assertNotEqual(rewrite, -1, "wire payload must be rewritten right after wire_message")
        self.assertLess(staged, wire)
        self.assertLess(wire, rewrite)
        # 私聊/无群号发送不归档，但也走同一个改写入口。
        self.assertGreaterEqual(source.count("await rewrite_media_payload("), 2)

    def test_cs_server_registers_the_route(self):
        source = (REPO / "plugins/cs_server/__init__.py").read_text(encoding="utf-8")
        self.assertIn("from ..allmsg.outbound_media import register_routes", source)
        self.assertIn("_register_outbound_media(app)", source)

    def test_route_prefix_and_filename_pattern(self):
        media = load_media()
        self.assertEqual(media.ROUTE_PREFIX, "/api/outbound-media/")
        self.assertRegex("a" * 32 + ".webp", media.FILENAME_PATTERN)
        for bad in ("a" * 23 + ".png", "a" * 65 + ".png", "a" * 32 + ".exe",
                    "a" * 32 + ".PNG", "../" + "a" * 32 + ".png"):
            self.assertIsNone(media.FILENAME_PATTERN.match(bad), bad)

    def test_new_sources_stay_lf(self):
        for name in ("plugins/allmsg/outbound_media.py", "checks/outbound_media_test.py"):
            self.assertNotIn(b"\r\n", (REPO / name).read_bytes(), name)


if __name__ == "__main__":
    unittest.main(verbosity=2)
