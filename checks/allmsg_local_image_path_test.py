"""离线单测：``get_image`` 只回本机 ``file`` 绝对路径时的原图回读。

现场根因（2026-12-12 13:35:31，7.12 MiB GIF）：

* llbot 已把原图落到 ``nt_data/Pic/.../Ori/<md5>.gif``；
* HTTPS 直推 15s 超时，且原图大于 256 KiB WS 内联阈值，llbot 只回
  ``{file: "<本机绝对路径>", url: "", file_size: ...}``；
* csbot 旧逻辑只认 ``media_id``/``base64``/``url``，把本地路径丢掉后才报
  “无可用字节”，随后 ``insert_message`` 又重复一次 15s 直推。

本测试不连接真实 QQ/生产库；nonebot/插件依赖全部用内存桩替代，只用临时
目录里的真实文件验证“同机读盘”兜底与各种拒绝条件。
"""
from __future__ import annotations

import asyncio
import base64
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

ROOT = Path(__file__).parents[1]
for extra in (ROOT, ROOT / "checks"):
    if str(extra) not in sys.path:
        sys.path.insert(0, str(extra))

from allmsg_image_fallback_test import PNG, load_allmsg  # noqa: E402

HASH = "63E4CB63893694CF9107C33305175774.gif"
GIF = (
    b"GIF89a\x01\x00\x01\x00\x80\x00\x00\x00\x00\x00\xff\xff\xff!"
    b"\xf9\x04\x01\x00\x00\x00\x00,\x00\x00\x00\x00\x01\x00\x01\x00\x00\x02\x02D\x01\x00;"
)
MAX_IMAGE_BYTES = 32 * 1024**2

ALLMSG = None
REPAIR = None
INBOUND = None


def setUpModule():
    global ALLMSG, REPAIR, INBOUND
    ALLMSG = load_allmsg()
    REPAIR = sys.modules["plugins.allmsg.inbound_image_repair"]
    INBOUND = sys.modules["plugins.allmsg.inbound_media"]


class FakeBot:
    def __init__(self, result=None, error=None):
        self.result = result
        self.error = error
        self.calls = []

    async def call_api(self, api, **kwargs):
        self.calls.append((api, kwargs))
        if self.error is not None:
            raise self.error
        return self.result


def image_event(data):
    segment = SimpleNamespace(type="image", data=data)
    return SimpleNamespace(
        post_type="message",
        group_id=832126798,
        message=[segment],
        original_message=[segment],
        reply=None,
    )


class LocalImagePathTests(unittest.TestCase):
    def setUp(self):
        INBOUND.media_store().clear()
        REPAIR._FILE_MEDIA.clear()
        self._tmp = tempfile.TemporaryDirectory(prefix="csbot-getimg-")
        self.addCleanup(self._tmp.cleanup)
        self.tmp = Path(self._tmp.name)

    def _write(self, name=HASH, data=GIF):
        path = self.tmp / name
        path.write_bytes(data)
        return path

    def test_get_image_reads_local_absolute_path(self):
        path = self._write()
        bot = FakeBot({"file": str(path), "url": "", "file_size": len(GIF)})
        data = asyncio.run(ALLMSG.get_image(HASH, "", bot=bot))
        self.assertEqual(data, GIF)
        self.assertEqual(bot.calls, [("get_image", {"file": HASH})])

    def test_preprocessor_reads_local_path_and_caches_for_allmsg(self):
        path = self._write()
        seg = {"file": HASH, "url": ""}
        event = image_event(seg)
        bot = FakeBot({"file": str(path), "url": ""})
        patched = asyncio.run(REPAIR.repair_event_images(bot, event))
        self.assertEqual(patched, 1)
        self.assertEqual(urlsplit(seg["url"]).hostname, "127.0.0.1")
        self.assertIn("/api/inbound-media/", seg["url"])
        self.assertEqual(REPAIR.cached_bytes_for_file(HASH), GIF)

        # 同一个 file 的第二次取图必须命中短时缓存，不再发第二次 get_image。
        data = asyncio.run(ALLMSG.get_image(HASH, seg["url"], bot=bot))
        self.assertEqual(data, GIF)
        self.assertEqual(len(bot.calls), 1)

    def test_fetch_via_get_image_returns_local_bytes(self):
        path = self._write()
        bot = FakeBot({"file": str(path), "url": ""})
        data = asyncio.run(REPAIR._fetch_via_get_image(bot, HASH))
        self.assertEqual(data, GIF)

    def test_missing_local_path_falls_back_to_base64(self):
        bot = FakeBot({
            "file": str(self.tmp / "does-not-exist.png"),
            "base64": base64.b64encode(PNG).decode("ascii"),
        })
        data = asyncio.run(ALLMSG._get_image_via_onebot(bot, HASH))
        self.assertEqual(data, PNG)

    def test_relative_and_directory_paths_are_ignored(self):
        for bad in (".", "relative.png", str(self.tmp), "file:///" + HASH):
            with self.subTest(path=bad):
                bot = FakeBot({"file": bad, "url": ""})
                with self.assertRaises(ValueError):
                    asyncio.run(ALLMSG._get_image_via_onebot(bot, HASH))

    def test_oversized_local_file_is_rejected(self):
        path = self.tmp / "huge.gif"
        with open(path, "wb") as handle:
            handle.seek(MAX_IMAGE_BYTES)
            handle.write(b"\x00")
        self.assertGreater(path.stat().st_size, MAX_IMAGE_BYTES)
        bot = FakeBot({"file": str(path), "url": ""})
        with self.assertRaises(ValueError):
            asyncio.run(ALLMSG._get_image_via_onebot(bot, HASH))
        self.assertIsNone(REPAIR.local_path_bytes(str(path)))

    def test_no_usable_fields_still_fails_open(self):
        seg = {"file": HASH, "url": ""}
        bot = FakeBot({"file": "", "url": ""})
        patched = asyncio.run(REPAIR.repair_event_images(bot, image_event(seg)))
        self.assertEqual(patched, 0)
        self.assertEqual(seg["url"], "")


class SourceWiringTests(unittest.TestCase):
    def test_local_path_helper_is_wired_into_both_paths(self):
        allmsg = (ROOT / "plugins/allmsg/__init__.py").read_text(encoding="utf-8")
        repair = (ROOT / "plugins/allmsg/inbound_image_repair.py").read_text(encoding="utf-8")
        self.assertIn("local_path_bytes", allmsg)
        self.assertIn("def local_path_bytes", repair)
        self.assertIn("local_path_bytes, result.get(\"file\")", repair)

    def test_modified_sources_stay_lf(self):
        for name in ("plugins/allmsg/__init__.py", "plugins/allmsg/inbound_image_repair.py"):
            self.assertNotIn(b"\r\n", (ROOT / name).read_bytes(), name)


if __name__ == "__main__":
    unittest.main(verbosity=2)
