"""头像缓存回归测试：Referer 头、失败不落盘、缓存缺失补下载、失败不污染 avatarlink。

只使用内存 sqlite 与临时目录，不触网、不连生产库。
"""

import ast
import asyncio
import sys
import tempfile
import unittest
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import nonebot
from PIL import Image
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(ROOT))
nonebot.init(
    driver="~fastapi",
    cs_database="sqlite+aiosqlite:///:memory:",
    cs_mysteam_id=0,
    cs_wmtoken="unused-test-token",
)
for plugin in ("models", "utils", "runtime_config", "cs_db_val", "cs_db_upd"):
    assert nonebot.load_plugin(ROOT / "plugins" / plugin) is not None

from plugins import cs_db_upd as updater
from plugins import utils
from plugins.models import SteamBaseInfo, SteamDetailInfo

AVATAR_URL = "https://cdn.wmpvp.com/avatars/deadbeef.jpg"
OLD_AVATAR_URL = "https://cdn.wmpvp.com/avatars/cafebabe.jpg"


def png_bytes(size=8):
    buffer = BytesIO()
    Image.new("RGB", (size, size), "red").save(buffer, "PNG")
    return buffer.getvalue()


class FakeResponse:
    def __init__(self, status=200, body=b"", content_type="image/png"):
        self.status = status
        self._body = body
        self.headers = {"Content-Type": content_type}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def read(self):
        return self._body


class FakeSession:
    def __init__(self, response):
        self.response = response
        self.calls = []

    def get(self, url, headers=None, **kwargs):
        self.calls.append({"url": url, "headers": headers or {}})
        return self.response


class DownloadAvatarTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.dir = Path(self.temp.name)
        self.patch_dir = patch.object(utils, "avatar_dir", self.dir)
        self.patch_dir.start()
        utils._avatar_failed_at.clear()

    def tearDown(self):
        self.patch_dir.stop()
        self.temp.cleanup()

    async def test_download_sends_referer_and_saves_128_png(self):
        session = FakeSession(FakeResponse(body=png_bytes()))
        with patch.object(utils, "get_session", return_value=session):
            ok = await utils.download_avatar("7656119", AVATAR_URL)

        self.assertTrue(ok)
        target = self.dir / "7656119.png"
        self.assertTrue(target.exists())
        with Image.open(target) as saved:
            self.assertEqual(saved.size, (128, 128))
            self.assertEqual(saved.format, "PNG")
        self.assertEqual(session.calls[0]["headers"]["Referer"], "https://www.wmpvp.com/")
        self.assertIn("Mozilla", session.calls[0]["headers"]["User-Agent"])
        self.assertEqual(list(self.dir.glob("*.tmp")), [])

    async def test_403_html_does_not_create_file_or_poison_cache(self):
        session = FakeSession(FakeResponse(status=403, body=b"<!DOCTYPE html>", content_type="text/html"))
        with patch.object(utils, "get_session", return_value=session):
            ok = await utils.download_avatar("7656119", AVATAR_URL)

        self.assertFalse(ok)
        self.assertEqual(list(self.dir.iterdir()), [])

    async def test_ensure_skips_existing_file_but_force_redownloads(self):
        (self.dir / "7656119.png").write_bytes(png_bytes())
        session = FakeSession(FakeResponse(body=png_bytes()))
        with patch.object(utils, "get_session", return_value=session):
            self.assertTrue(await utils.ensure_avatar("7656119", AVATAR_URL))
            self.assertEqual(session.calls, [])
            self.assertTrue(
                await utils.ensure_avatar("7656119", AVATAR_URL, force=True)
            )
        self.assertEqual(len(session.calls), 1)

    async def test_failure_cooldown_blocks_retry_but_force_bypasses(self):
        session = FakeSession(FakeResponse(status=500, body=b""))
        with patch.object(utils, "get_session", return_value=session):
            self.assertFalse(await utils.ensure_avatar("7656119", AVATAR_URL))
            self.assertFalse(await utils.ensure_avatar("7656119", AVATAR_URL))
            self.assertEqual(len(session.calls), 1)  # 冷却期内不再打 CDN

            session.response = FakeResponse(body=png_bytes())
            self.assertTrue(await utils.ensure_avatar("7656119", AVATAR_URL, force=True))
            self.assertEqual(len(session.calls), 2)
            # 成功后冷却清除且文件已存在，不再请求
            self.assertTrue(await utils.ensure_avatar("7656119", AVATAR_URL))
            self.assertEqual(len(session.calls), 2)

    async def test_empty_url_is_noop(self):
        session = FakeSession(FakeResponse(body=png_bytes()))
        with patch.object(utils, "get_session", return_value=session):
            self.assertFalse(await utils.ensure_avatar("7656119", ""))
        self.assertEqual(session.calls, [])


class StatsCardAvatarTest(unittest.IsolatedAsyncioTestCase):
    """_update_stats_card 在缓存缺失时应补图，失败时不得写入新 avatarlink。"""

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.dir = Path(self.temp.name)
        self.engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        self.patches = [
            patch.object(updater, "async_session_factory", self.sessions),
            patch.object(updater, "avatar_dir", self.dir),
            patch.object(updater.asyncio, "sleep", AsyncMock()),
        ]
        for patched in self.patches:
            patched.start()
        async with self.engine.begin() as connection:
            for model in (SteamBaseInfo, SteamDetailInfo):
                await connection.run_sync(model.__table__.create)
        self.seasons = SimpleNamespace(current="S26", previous="S25")

    async def asyncTearDown(self):
        for patched in reversed(self.patches):
            patched.stop()
        await self.engine.dispose()
        self.temp.cleanup()

    async def run_update(self, stored_link, api_link, download_ok, avatar_exists):
        payload = {"avatar": api_link, "name": "player", "ladderScoreList": []}
        db = updater.DataManager()
        async with self.sessions.begin() as session:
            session.add(SteamBaseInfo(
                steamid="7656119", name="player", updateTime=0, updateMatchTime=0,
                avatarlink=stored_link, lasttime=0, ladderScore="[]",
            ))
        if avatar_exists:
            (self.dir / "7656119.png").write_bytes(png_bytes())
        ensure = AsyncMock(return_value=download_ok)
        with patch.object(db, "_request_detail_stats", AsyncMock(return_value={"data": payload})), \
             patch.object(db, "_probe_season_from_ladder",
                          AsyncMock(return_value=(self.seasons, {"data": payload}, False))), \
             patch.object(db, "_insert_detail_info", AsyncMock()), \
             patch.object(updater, "ensure_avatar", ensure):
            async with self.sessions.begin() as session:
                await db._update_stats_card(
                    "7656119", session, interval=-1, seasons=self.seasons,
                )
        async with self.sessions.begin() as session:
            stored = await session.get(SteamBaseInfo, "7656119")
        return stored.avatarlink, ensure

    async def test_missing_cache_is_refetched_even_when_link_unchanged(self):
        link, ensure = await self.run_update(AVATAR_URL, AVATAR_URL, True, False)
        ensure.assert_awaited_once_with("7656119", AVATAR_URL, force=False)
        self.assertEqual(link, AVATAR_URL)

    async def test_existing_cache_is_not_refetched(self):
        link, ensure = await self.run_update(AVATAR_URL, AVATAR_URL, True, True)
        ensure.assert_not_awaited()
        self.assertEqual(link, AVATAR_URL)

    async def test_changed_link_forces_redownload(self):
        link, ensure = await self.run_update(OLD_AVATAR_URL, AVATAR_URL, True, True)
        ensure.assert_awaited_once_with("7656119", AVATAR_URL, force=True)
        self.assertEqual(link, AVATAR_URL)

    async def test_failed_download_keeps_old_link_for_retry(self):
        link, _ = await self.run_update(OLD_AVATAR_URL, AVATAR_URL, False, False)
        self.assertEqual(link, OLD_AVATAR_URL)

    async def test_failed_download_on_fresh_record_stays_empty(self):
        link, _ = await self.run_update("", AVATAR_URL, False, False)
        self.assertEqual(link, "")


class StatsImageLazyAvatarTest(unittest.TestCase):
    def test_gen_stats_image_ensures_avatar_before_rendering(self):
        path = ROOT / "plugins" / "cs_img" / "__init__.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        function = next(
            node for node in tree.body
            if isinstance(node, ast.AsyncFunctionDef) and node.name == "gen_stats_image"
        )
        first = function.body[0]
        self.assertIsInstance(first, ast.Expr)
        self.assertIsInstance(first.value, ast.Await)
        call = first.value.value
        self.assertEqual(getattr(call.func, "id", None), "ensure_avatar")


if __name__ == "__main__":
    unittest.main()
