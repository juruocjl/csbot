#!/usr/bin/env python3
"""离线单测：入站大图 HTTPS 直推暂存（`POST /api/inbound-media/`）。

不连接真实 QQ/生产库、不启动服务。存储与魔数逻辑只用标准库，FastAPI 路由用
Starlette ``TestClient`` 在本地回环内存里跑，不发任何真实网络请求。
"""
from __future__ import annotations

import asyncio
import importlib.util
import os
import sys
import threading
import unittest
from contextlib import contextmanager
from pathlib import Path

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


def load_media():
    module = sys.modules.get("csbot_inbound_media_under_test")
    if module is not None:
        return module
    spec = importlib.util.spec_from_file_location(
        "csbot_inbound_media_under_test", REPO / "plugins/allmsg/inbound_media.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules["csbot_inbound_media_under_test"] = module
    spec.loader.exec_module(module)
    return module


# ------------------------------------------------------------------ fixtures
def png(size: int = 512) -> bytes:
    return b"\x89PNG\r\n\x1a\n" + b"\x00" * max(0, size - 8)


def jpeg(size: int = 512) -> bytes:
    return b"\xff\xd8\xff\xe0" + b"\x00" * max(0, size - 4)


def gif(size: int = 512, header: bytes = b"GIF89a") -> bytes:
    return header + b"\x00" * max(0, size - len(header))


def webp(size: int = 512) -> bytes:
    body = max(0, size - 12)
    return b"RIFF" + body.to_bytes(4, "little") + b"WEBP" + b"\x00" * body


def bmp(size: int = 512, header_size: int = 40) -> bytes:
    data = bytearray(max(26, size))
    data[:2] = b"BM"
    data[6:10] = b"\x00\x00\x00\x00"
    data[14:18] = header_size.to_bytes(4, "little")
    return bytes(data)


def store_kwargs(**overrides):
    values = {
        "ttl": 180.0,
        "max_items": 8,
        "max_total_bytes": 1 << 20,
        "max_single_bytes": 64 * 1024,
    }
    values.update(overrides)
    return values


# ------------------------------------------------------------------ sniffing
class SniffTests(unittest.TestCase):
    def setUp(self):
        self.media = load_media()

    def test_supported_magic_headers(self):
        cases = [
            (png(), "png", "image/png"),
            (jpeg(), "jpg", "image/jpeg"),
            (gif(header=b"GIF87a"), "gif", "image/gif"),
            (gif(header=b"GIF89a"), "gif", "image/gif"),
            (webp(), "webp", "image/webp"),
            (bmp(), "bmp", "image/bmp"),
        ]
        for data, ext, mime in cases:
            with self.subTest(ext=ext):
                self.assertEqual(self.media.sniff_image(data), (ext, mime))

    def test_bmp_header_sizes(self):
        for header_size in (12, 40, 52, 56, 108, 124):
            with self.subTest(header_size=header_size):
                self.assertEqual(self.media.sniff_image(bmp(header_size=header_size))[0], "bmp")

    def test_rejects_unknown_payloads(self):
        bad = [
            b"hello world",
            b"BM" + b"\x00" * 40,  # 伪造 BM 但偏移/头长不合法
            b"",
            b"\x00\x01\x02\x03" * 8,
            b"GIF90a" + b"\x00" * 16,
            b"\x89PNG\r\n" + b"\x00" * 16,
            b"RIFF\x00\x00\x00\x00WAVE",
        ]
        for data in bad:
            with self.subTest(data=data[:12]):
                self.assertIsNone(self.media.sniff_image(data))


# --------------------------------------------------------------------- store
class StoreTests(unittest.TestCase):
    def setUp(self):
        self.media = load_media()
        self.store = self.media.InboundMediaStore()

    def test_put_and_lookup_roundtrip(self):
        raw = png(2048)
        media_id = self.store.put(raw, "png", "image/png", **store_kwargs(), now=100.0)
        self.assertIsNotNone(media_id)
        self.assertRegex(media_id, self.media.MEDIA_ID_PATTERN)
        self.assertEqual(self.store.get(media_id, now=100.0), (raw, "image/png"))
        self.assertEqual(self.store.stats(), {"items": 1, "total_bytes": len(raw)})

    def test_invalid_media_ids_are_rejected(self):
        for bad in (
            "../" + "a" * 32 + ".png",
            "a" * 23 + ".png",
            "a" * 65 + ".png",
            "a" * 32 + ".exe",
            "a" * 32 + ".PNG",
            "",
            None,
            123,
        ):
            with self.subTest(bad=bad):
                self.assertIsNone(self.store.get(bad, now=0.0))

    def test_duplicate_bytes_share_one_entry_and_renew_ttl(self):
        raw = png(1024)
        first = self.store.put(raw, "png", "image/png", **store_kwargs(ttl=10.0), now=0.0)
        second = self.store.put(raw, "png", "image/png", **store_kwargs(ttl=10.0), now=5.0)
        self.assertEqual(first, second)
        self.assertEqual(self.store.stats()["items"], 1)
        # 第二次写入把过期时间从 10 续到 15。
        self.assertIsNotNone(self.store.get(first, now=14.0))
        self.assertIsNone(self.store.get(first, now=15.5))

    def test_expired_entries_are_purged_lazily_on_put(self):
        first = self.store.put(png(64), "png", "image/png", **store_kwargs(ttl=10.0), now=0.0)
        self.assertEqual(self.store.stats()["items"], 1)
        second = self.store.put(jpeg(64), "jpg", "image/jpeg", **store_kwargs(ttl=10.0), now=20.0)
        self.assertIsNone(self.store.get(first, now=20.0))
        self.assertIsNotNone(self.store.get(second, now=20.0))
        self.assertEqual(self.store.stats()["items"], 1)

    def test_max_items_evicts_oldest(self):
        ids = [
            self.store.put(png(64 + index), "png", "image/png",
                            **store_kwargs(max_items=2, ttl=60.0), now=0.0)
            for index in range(3)
        ]
        self.assertIsNone(self.store.get(ids[0], now=0.0))
        self.assertIsNotNone(self.store.get(ids[1], now=0.0))
        self.assertIsNotNone(self.store.get(ids[2], now=0.0))
        self.assertEqual(self.store.stats()["items"], 2)

    def test_max_total_bytes_evicts_oldest(self):
        ids = [
            self.store.put(png(1000 + index), "png", "image/png",
                            **store_kwargs(max_total_bytes=2500, ttl=60.0), now=0.0)
            for index in range(3)
        ]
        self.assertIsNone(self.store.get(ids[0], now=0.0))
        self.assertIsNotNone(self.store.get(ids[1], now=0.0))
        self.assertIsNotNone(self.store.get(ids[2], now=0.0))
        self.assertLessEqual(self.store.stats()["total_bytes"], 2500)

    def test_lookup_refreshes_lru_order(self):
        first = self.store.put(png(64), "png", "image/png", **store_kwargs(max_items=2), now=0.0)
        second = self.store.put(jpeg(64), "jpg", "image/jpeg", **store_kwargs(max_items=2), now=0.0)
        self.assertIsNotNone(self.store.get(first, now=0.0))  # 把 first 挪到队尾
        self.store.put(gif(64), "gif", "image/gif", **store_kwargs(max_items=2), now=0.0)
        self.assertIsNotNone(self.store.get(first, now=0.0))
        self.assertIsNone(self.store.get(second, now=0.0))

    def test_single_image_limit_and_empty_payload(self):
        self.assertIsNone(
            self.store.put(png(5000), "png", "image/png",
                            **store_kwargs(max_single_bytes=4096), now=0.0))
        self.assertIsNone(
            self.store.put(b"", "png", "image/png", **store_kwargs(), now=0.0))

    def test_concurrent_put_and_get_stay_consistent(self):
        payloads = [png(256 + index) for index in range(8)]
        results: list[str] = []
        failures: list[str] = []
        lock = threading.Lock()

        def worker(index: int):
            try:
                raw = payloads[index % len(payloads)]
                media_id = self.store.put(
                    raw, "png", "image/png",
                    **store_kwargs(max_items=64, max_total_bytes=8 << 20), now=1000.0)
                if media_id is None:
                    raise AssertionError("put returned None")
                with lock:
                    results.append(media_id)
                for _ in range(10):
                    hit = self.store.get(media_id, now=1000.0)
                    if hit is None or hit[0] != raw:
                        raise AssertionError("concurrent get mismatch")
            except Exception as exc:  # noqa: BLE001 - 汇总到主线程断言
                with lock:
                    failures.append(repr(exc))

        threads = [threading.Thread(target=worker, args=(index,)) for index in range(16)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(failures, [])
        self.assertEqual(len(results), 16)
        stats = self.store.stats()
        self.assertEqual(stats["items"], 8)  # 8 种内容去重
        self.assertEqual(stats["total_bytes"], sum(len(item) for item in payloads))

    def test_clear_resets_books(self):
        self.store.put(png(64), "png", "image/png", **store_kwargs(), now=0.0)
        self.store.clear()
        self.assertEqual(self.store.stats(), {"items": 0, "total_bytes": 0})


# ------------------------------------------------------------------ settings
class SettingsTests(unittest.TestCase):
    def setUp(self):
        self.media = load_media()

    def test_defaults(self):
        with env(CS_INBOUND_MEDIA_ENABLE=None, CS_INBOUND_MEDIA_TTL_SECONDS=None,
                 CS_INBOUND_MEDIA_MAX_ITEMS=None, CS_INBOUND_MEDIA_MAX_TOTAL_BYTES=None,
                 CS_INBOUND_MEDIA_MAX_SINGLE_BYTES=None):
            settings = self.media.Settings.from_env()
        self.assertTrue(settings.enabled)
        self.assertEqual(settings.ttl_seconds, 180.0)
        self.assertEqual(settings.max_items, 256)
        self.assertEqual(settings.max_total_bytes, 128 * 1024 * 1024)
        self.assertEqual(settings.max_single_bytes, 20 * 1024 * 1024)

    def test_env_overrides_and_clamps(self):
        with env(CS_INBOUND_MEDIA_TTL_SECONDS="0", CS_INBOUND_MEDIA_MAX_ITEMS="0",
                 CS_INBOUND_MEDIA_MAX_TOTAL_BYTES="1",
                 CS_INBOUND_MEDIA_MAX_SINGLE_BYTES="99999999999"):
            settings = self.media.Settings.from_env()
        self.assertEqual(settings.ttl_seconds, 1.0)
        self.assertEqual(settings.max_items, 1)
        self.assertEqual(settings.max_total_bytes, 1)
        self.assertEqual(settings.max_single_bytes, 32 * 1024 * 1024)

    def test_disable_switches(self):
        for value in ("0", "false", "no", "off", " OFF "):
            with self.subTest(value=value), env(CS_INBOUND_MEDIA_ENABLE=value):
                self.assertFalse(self.media.Settings.from_env().enabled)
        with env(CS_INBOUND_MEDIA_ENABLE="1"):
            self.assertTrue(self.media.Settings.from_env().enabled)

    def test_token_priority_and_fallback(self):
        with env(CS_INBOUND_MEDIA_TOKEN="primary-token", ONEBOT_ACCESS_TOKEN="onebot-token"):
            self.assertEqual(self.media.resolve_token(), "primary-token")
        with env(CS_INBOUND_MEDIA_TOKEN=None, ONEBOT_ACCESS_TOKEN="onebot-token"):
            self.assertEqual(self.media.resolve_token(), "onebot-token")
        with env(CS_INBOUND_MEDIA_TOKEN="   ", ONEBOT_ACCESS_TOKEN="  onebot-token  "):
            self.assertEqual(self.media.resolve_token(), "onebot-token")
        with env(CS_INBOUND_MEDIA_TOKEN=None, ONEBOT_ACCESS_TOKEN=None):
            self.assertEqual(self.media.resolve_token(), "")

    def test_driver_config_fallback_for_dotenv_prod(self):
        import types
        from unittest.mock import patch

        fake_cfg = types.SimpleNamespace(
            cs_inbound_media_token="from-dotenv-primary",
            onebot_access_token="from-dotenv-onebot",
            cs_inbound_media_ttl_seconds="45",
        )
        fake_nb = types.SimpleNamespace(
            get_driver=lambda: types.SimpleNamespace(config=fake_cfg)
        )
        with patch.dict(sys.modules, {"nonebot": fake_nb}), env(
            CS_INBOUND_MEDIA_TOKEN=None,
            ONEBOT_ACCESS_TOKEN=None,
            CS_INBOUND_MEDIA_TTL_SECONDS=None,
        ):
            self.assertEqual(self.media.resolve_token(), "from-dotenv-primary")
            self.assertEqual(self.media.Settings.from_env().ttl_seconds, 45.0)
        fake_cfg_fallback = types.SimpleNamespace(
            onebot_access_token="from-dotenv-onebot",
            model_extra={"cs_inbound_media_max_items": 64},
        )
        fake_nb_fallback = types.SimpleNamespace(
            get_driver=lambda: types.SimpleNamespace(config=fake_cfg_fallback)
        )
        with patch.dict(sys.modules, {"nonebot": fake_nb_fallback}), env(
            CS_INBOUND_MEDIA_TOKEN=None,
            ONEBOT_ACCESS_TOKEN=None,
            CS_INBOUND_MEDIA_MAX_ITEMS=None,
        ):
            self.assertEqual(self.media.resolve_token(), "from-dotenv-onebot")
            self.assertEqual(self.media.Settings.from_env().max_items, 64)


# --------------------------------------------------------------------- routes
@unittest.skipUnless(TestClient is not None, "FastAPI is not installed")
class RouteTests(unittest.TestCase):
    TOKEN = "test-inbound-token-not-a-real-secret"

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
        self._env = env(
            CS_INBOUND_MEDIA_TOKEN=self.TOKEN,
            ONEBOT_ACCESS_TOKEN=None,
            CS_INBOUND_MEDIA_ENABLE=None,
            CS_INBOUND_MEDIA_TTL_SECONDS=None,
            CS_INBOUND_MEDIA_MAX_ITEMS=None,
            CS_INBOUND_MEDIA_MAX_TOTAL_BYTES=None,
            CS_INBOUND_MEDIA_MAX_SINGLE_BYTES=None,
        )
        self._env.__enter__()
        self.auth = {"Authorization": f"Bearer {self.TOKEN}"}

    def tearDown(self):
        self.media.media_store().clear()
        self._env.__exit__(None, None, None)

    def _post(self, path, data, headers=None, **kwargs):
        return self.client.post(
            path, content=data, headers=self.auth if headers is None else headers, **kwargs)

    def test_both_paths_accept_and_serve_from_memory(self):
        for path in ("/api/inbound-media/", "/api/inbound-media"):
            with self.subTest(path=path):
                raw = png(4096)
                response = self._post(path, raw)
                self.assertEqual(response.status_code, 200, response.text)
                body = response.json()
                self.assertEqual(body["size"], len(raw))
                self.assertEqual(body["mime"], "image/png")
                self.assertRegex(body["media_id"], self.media.MEDIA_ID_PATTERN)
                self.assertEqual(response.headers["cache-control"], "private, no-store")
                self.assertEqual(response.headers["x-content-type-options"], "nosniff")
                self.assertEqual(self.media.lookup(body["media_id"]), (raw, "image/png"))
                self.assertNotIn(self.TOKEN, response.text)

    def test_download_route_is_not_exposed(self):
        media_id = self.media.media_store().put(
            png(128), "png", "image/png",
            ttl=180.0, max_items=8, max_total_bytes=1 << 20, max_single_bytes=1 << 20)
        response = self.client.get(f"/api/inbound-media/{media_id}")
        self.assertIn(response.status_code, (404, 405))
        self.assertNotIn(self.TOKEN, response.text)

    def test_empty_body_is_400(self):
        self.assertEqual(self._post("/api/inbound-media/", b"").status_code, 400)

    def test_non_image_is_415(self):
        response = self._post("/api/inbound-media/", b"not an image at all")
        self.assertEqual(response.status_code, 415)
        self.assertEqual(response.json()["detail"], "unsupported image format")
        self.assertNotIn(self.TOKEN, response.text)

    def test_content_length_over_limit_is_413(self):
        with env(CS_INBOUND_MEDIA_MAX_SINGLE_BYTES="1024"):
            response = self._post("/api/inbound-media/", png(2048))
        self.assertEqual(response.status_code, 413)
        self.assertEqual(response.json()["detail"], "payload too large")
        self.assertEqual(self.media.media_store().stats()["items"], 0)

    def test_streamed_body_over_limit_is_413_without_content_length(self):
        with env(CS_INBOUND_MEDIA_MAX_SINGLE_BYTES="1024"):
            chunks = (png(1024), png(1024))
            response = self.client.post(
                "/api/inbound-media/", content=iter(chunks), headers=self.auth)
        self.assertEqual(response.status_code, 413)
        self.assertEqual(self.media.media_store().stats()["items"], 0)

    def test_disabled_and_missing_token_fail_closed(self):
        with env(CS_INBOUND_MEDIA_ENABLE="0"):
            self.assertEqual(self._post("/api/inbound-media/", png(64)).status_code, 503)
        with env(CS_INBOUND_MEDIA_TOKEN=None, ONEBOT_ACCESS_TOKEN=None):
            response = self._post(
                "/api/inbound-media/", png(64), headers={"Authorization": "Bearer anything"})
        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.json()["detail"], "inbound media upload disabled")

    def test_authorization_variants_and_header_fallback(self):
        variants = [
            {"Authorization": f"Bearer {self.TOKEN}"},
            {"Authorization": f"bearer {self.TOKEN}"},
            {"Authorization": f"BEARER {self.TOKEN}"},
            {"X-Inbound-Media-Token": self.TOKEN},
        ]
        for headers in variants:
            with self.subTest(headers=list(headers)):
                response = self._post("/api/inbound-media/", png(256), headers=headers)
                self.assertEqual(response.status_code, 200, response.text)

    def test_missing_or_wrong_token_is_401(self):
        for headers in ({}, {"Authorization": "Bearer wrong"},
                        {"Authorization": self.TOKEN},
                        {"X-Inbound-Media-Token": "wrong"}):
            with self.subTest(headers=headers):
                response = self._post("/api/inbound-media/", png(256), headers=headers)
                self.assertEqual(response.status_code, 401)
                self.assertEqual(response.json()["detail"], "unauthorized")
                self.assertNotIn(self.TOKEN, response.text)

    def test_negative_content_length_is_400(self):
        request = _FakeRequest(
            [png(64)], {"content-length": "-5", "authorization": f"Bearer {self.TOKEN}"})
        response = asyncio.run(self.media._handle_upload(request))
        self.assertEqual(response.status_code, 400)

    def test_streaming_reader_never_touches_unbounded_body(self):
        request = _FakeRequest(
            [png(64)], {"authorization": f"Bearer {self.TOKEN}"})
        response = asyncio.run(self.media._handle_upload(request))
        self.assertEqual(response.status_code, 200)
        self.assertFalse(request.body_called)


class _FakeRequest:
    """最小 ASGI Request 替身：只提供被测处理器用到的 headers/stream。"""

    def __init__(self, chunks, headers=None):
        self.headers = dict(headers or {})
        self._chunks = list(chunks)
        self.body_called = False
        self.streamed = False

    async def stream(self):
        self.streamed = True
        for chunk in self._chunks:
            yield chunk

    async def body(self):
        self.body_called = True
        raise AssertionError("unbounded request.body() must not be used")


# ---------------------------------------------------------------- source wiring
class SourceWiringTests(unittest.TestCase):
    def test_route_constants(self):
        media = load_media()
        self.assertEqual(media.ROUTE_PATH, "/api/inbound-media/")
        self.assertRegex("a" * 32 + ".webp", media.MEDIA_ID_PATTERN)
        self.assertRegex("a" * 24 + ".bmp", media.MEDIA_ID_PATTERN)
        for bad in ("a" * 23 + ".png", "a" * 65 + ".png", "a" * 32 + ".exe",
                    "a" * 32 + ".PNG", "../" + "a" * 32 + ".png"):
            self.assertIsNone(media.MEDIA_ID_PATTERN.match(bad), bad)

    def test_cs_server_registers_the_route(self):
        source = (REPO / "plugins/cs_server/__init__.py").read_text(encoding="utf-8")
        self.assertIn("from ..allmsg.inbound_media import register_routes", source)
        self.assertIn("_register_inbound_media(app)", source)

    def test_new_sources_stay_lf(self):
        for name in ("plugins/allmsg/inbound_media.py", "checks/inbound_media_test.py"):
            self.assertNotIn(b"\r\n", (REPO / name).read_bytes(), name)


if __name__ == "__main__":
    unittest.main(verbosity=2)
