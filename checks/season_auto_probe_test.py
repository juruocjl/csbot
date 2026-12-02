"""完美赛季自动探测：离线纯逻辑 + 内存数据库集成测试。"""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import AsyncMock, patch

import nonebot
from sqlalchemy import insert
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine


ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(ROOT))
nonebot.init(
    driver="~fastapi",
    cs_database="sqlite+aiosqlite:///:memory:",
    cs_mysteam_id=1,
    cs_wmtoken="unused-test-token",
)
for plugin in ("models", "utils", "runtime_config", "cs_db_val", "cs_db_upd"):
    assert nonebot.load_plugin(ROOT / "plugins" / plugin) is not None

from nonebot_plugin_apscheduler import scheduler

from plugins import cs_db_upd as updater
from plugins import cs_db_val as queries
from plugins import runtime_config as settings
from plugins.cs_db_upd.season_probe import (
    detect_active_season_pair,
    should_advance_season,
)
from plugins.models import RuntimeConfig, SteamBaseInfo, SteamDetailInfo, SteamExtraInfo
from plugins.runtime_config import SeasonConfig


class FakeResponse:
    def __init__(self, data):
        self.data = data

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def json(self):
        return self.data


def row_values(model, **overrides):
    values = {column.key: column.type.python_type() for column in model.__table__.columns}
    return values | overrides


def season_entry(season: str, start_time: str) -> dict:
    return {
        "season": season,
        "currSStars": 0,
        "score": 0,
        "currSLevel": 0,
        "matchCount": 0,
        "startTime": start_time,
        "srank": 0,
    }


class FakeWmpvpClient:
    """只实现 detailStats；按请求赛季回显 seasonId。"""

    def __init__(self, ladder: list[dict]):
        self.ladder = ladder
        self.calls: list[str] = []

    def post(self, url, *, headers=None, json=None, **kwargs):
        season_id = json["csgoSeasonId"]
        self.calls.append(season_id)
        return FakeResponse({"statusCode": 0, "data": {
            "steamId": json["toSteamId"],
            "seasonId": season_id,
            "avatar": "",
            "name": "player",
            "ladderScoreList": self.ladder,
        }})


class SeasonProbeLogicTest(unittest.TestCase):
    def test_start_time_boundary_uses_utc(self):
        ladder = [
            season_entry("S41", "2026-09-04 16:00:00"),
            season_entry("S42", "2026-12-01 16:00:00"),
        ]
        before = datetime(2026, 12, 1, 15, 59, 59, tzinfo=timezone.utc)
        exact = datetime(2026, 12, 1, 16, 0, 0, tzinfo=timezone.utc)
        after = datetime(2026, 12, 1, 16, 0, 1, tzinfo=timezone.utc)

        self.assertEqual(detect_active_season_pair(ladder, now_utc=before), ("S41", "S40"))
        self.assertEqual(detect_active_season_pair(ladder, now_utc=exact), ("S42", "S41"))
        self.assertEqual(detect_active_season_pair(ladder, now_utc=after), ("S42", "S41"))

    def test_future_placeholder_is_filtered(self):
        ladder = [
            season_entry("S41", "2026-09-04 16:00:00"),
            season_entry("S42", "2026-12-01 16:00:00"),
            season_entry("S43", "2027-03-01 16:00:00"),
        ]
        pair = detect_active_season_pair(
            ladder, now_utc=datetime(2026, 12, 2, 0, 0, 0),
        )
        self.assertEqual(pair, ("S42", "S41"))

    def test_out_of_order_dirty_and_duplicate_entries(self):
        ladder = [
            season_entry("S42", "2026-12-01 16:00:00"),
            None,
            "not-a-dict",
            {"season": "S41"},
            {"season": "s41", "startTime": "2026-09-04 16:00:00"},
            {"season": "S41", "startTime": "bad-time"},
            {"season": "S40", "startTime": "2026-06-05 16:00:00"},
            season_entry("S41", "2026-09-04 16:00:00"),
            season_entry("S42", "2026-12-01 16:00:00"),
        ]
        pair = detect_active_season_pair(
            ladder, now_utc=datetime(2026, 12, 2, 0, 0, 0),
        )
        self.assertEqual(pair, ("S42", "S41"))

    def test_previous_falls_back_to_previous_number(self):
        now = datetime(2026, 12, 2, 0, 0, 0)
        self.assertEqual(
            detect_active_season_pair(
                [season_entry("S26", "2026-12-01 16:00:00")], now_utc=now,
            ),
            ("S26", "S25"),
        )
        self.assertIsNone(detect_active_season_pair(
            [season_entry("S1", "2020-01-01 00:00:00")], now_utc=now,
        ))

    def test_empty_or_invalid_list_returns_none(self):
        for value in (None, [], "x", [{}], [{"season": "S26"}]):
            with self.subTest(value=value):
                self.assertIsNone(detect_active_season_pair(value))

    def test_naive_now_is_treated_as_utc(self):
        ladder = [season_entry("S26", "2026-12-01 16:00:00")]
        self.assertEqual(
            detect_active_season_pair(ladder, now_utc=datetime(2026, 12, 1, 16, 0, 0)),
            ("S26", "S25"),
        )

    def test_should_advance_is_strictly_monotonic(self):
        self.assertTrue(should_advance_season("S25", "S26"))
        self.assertFalse(should_advance_season("S26", "S26"))
        self.assertFalse(should_advance_season("S26", "S25"))
        self.assertFalse(should_advance_season("S26", None))
        self.assertFalse(should_advance_season("bad", "S26"))


class SeasonAutoProbeIntegrationTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        self.patches = [
            patch.object(module, "async_session_factory", self.sessions)
            for module in (settings, queries, updater)
        ]
        for patched in self.patches:
            patched.start()
        async with self.engine.begin() as connection:
            for model in (
                RuntimeConfig, SteamBaseInfo, SteamDetailInfo, SteamExtraInfo,
            ):
                await connection.run_sync(model.__table__.create)
        self.manager = settings.RuntimeConfigManager()
        await self.manager.ensure_defaults()
        await self.manager.set("cs_season_id", "S41", "admin")
        await self.manager.set("cs_last_season_id", "S40", "admin")

    async def asyncTearDown(self):
        for patched in reversed(self.patches):
            patched.stop()
        await self.engine.dispose()

    async def test_stats_card_probe_advances_and_reuses_old_current_data(self):
        ladder = [
            season_entry("S40", "2020-01-01 00:00:00"),
            season_entry("S41", "2020-06-01 00:00:00"),
            season_entry("S42", "2020-12-01 00:00:00"),
        ]
        client = FakeWmpvpClient(ladder)
        inserted: list[str] = []

        async def fake_insert(data, session):
            inserted.append(data["seasonId"])
            await session.execute(insert(SteamDetailInfo), row_values(
                SteamDetailInfo, steamid=data["steamId"], seasonId=data["seasonId"],
            ))

        db = updater.DataManager()
        with patch.object(updater, "get_session", return_value=client), \
             patch.object(db, "_insert_detail_info", side_effect=fake_insert), \
             patch.object(updater.asyncio, "sleep", new_callable=AsyncMock):
            async with self.sessions.begin() as session:
                updated = await db._update_stats_card(
                    "player", session, interval=-1,
                    seasons=SeasonConfig("S41", "S40"),
                )

        self.assertEqual(client.calls, ["S41", "S42"])
        self.assertEqual(inserted, ["S41", "S42"])
        self.assertEqual(updated, SeasonConfig("S42", "S41"))
        self.assertEqual(await self.manager.get("cs_season_id"), "S42")
        self.assertEqual(await self.manager.get("cs_last_season_id"), "S41")

    async def test_stats_card_does_not_roll_back_on_stale_response(self):
        await self.manager.set("cs_season_id", "S43", "admin")
        await self.manager.set("cs_last_season_id", "S42", "admin")
        ladder = [
            season_entry("S40", "2020-01-01 00:00:00"),
            season_entry("S41", "2020-06-01 00:00:00"),
        ]
        client = FakeWmpvpClient(ladder)
        db = updater.DataManager()
        with patch.object(updater, "get_session", return_value=client), \
             patch.object(db, "_insert_detail_info", new_callable=AsyncMock), \
             patch.object(updater.asyncio, "sleep", new_callable=AsyncMock):
            async with self.sessions.begin() as session:
                updated = await db._update_stats_card(
                    "player", session, interval=-1,
                    seasons=SeasonConfig("S43", "S42"),
                )

        self.assertIsNone(updated)
        self.assertEqual(client.calls, ["S43", "S42"])
        self.assertEqual(await self.manager.get("cs_season_id"), "S43")

    async def test_update_stats_uses_detected_pair_for_match_list(self):
        async with self.sessions.begin() as session:
            await session.execute(insert(SteamBaseInfo), row_values(
                SteamBaseInfo, steamid="player", name="player", updateTime=0,
                updateMatchTime=0, avatarlink="", ladderScore="[]", lasttime=0,
            ))

        payloads: list[str] = []
        extra_seasons: list[SeasonConfig] = []

        def post(url, *, headers=None, json=None, **kwargs):
            payloads.append(json.get("csgoSeasonId", ""))
            return FakeResponse({"statusCode": 0, "data": {
                "matchList": [], "dataPublic": True,
            }})

        async def fake_card(steamid, session, *, seasons):
            return SeasonConfig("S42", "S41")

        async def fake_extra(steamid, session, *, seasons=None):
            extra_seasons.append(seasons)

        with patch.object(updater, "get_session", return_value=unittest.mock.Mock(post=post)), \
             patch.object(updater.DataManager, "_update_stats_card", side_effect=fake_card), \
             patch.object(updater.DataManager, "_update_extra_info", side_effect=fake_extra), \
             patch.object(updater.DataManager, "_update_faceit_matches", new_callable=AsyncMock, return_value=[]), \
             patch.object(updater.asyncio, "sleep", new_callable=AsyncMock):
            await updater.db.update_stats("player", interval=0)

        seasons_payloads = [item for item in payloads if item]
        self.assertEqual(seasons_payloads, ["S42", "S41"])
        self.assertEqual(extra_seasons, [SeasonConfig("S42", "S41")])

    async def test_probe_active_season_writes_pair_once(self):
        ladder = [
            season_entry("S41", "2026-09-04 16:00:00"),
            season_entry("S42", "2026-12-01 16:00:00"),
        ]
        client = FakeWmpvpClient(ladder)
        with patch.object(updater, "get_session", return_value=client):
            result = await updater.db.probe_active_season(
                now_utc=datetime(2026, 12, 2, 0, 0, 0),
            )

        self.assertEqual(result, ("S42", "S41"))
        self.assertEqual(client.calls, ["S41"])
        self.assertEqual(await self.manager.get("cs_season_id"), "S42")
        self.assertEqual(await self.manager.get("cs_last_season_id"), "S41")

    async def test_probe_active_season_noop_when_not_newer(self):
        ladder = [
            season_entry("S40", "2020-01-01 00:00:00"),
            season_entry("S41", "2020-06-01 00:00:00"),
        ]
        client = FakeWmpvpClient(ladder)
        with patch.object(updater, "get_session", return_value=client):
            result = await updater.db.probe_active_season(
                now_utc=datetime(2026, 12, 2, 0, 0, 0),
            )

        self.assertIsNone(result)
        self.assertEqual(await self.manager.get("cs_season_id"), "S41")
        self.assertEqual(await self.manager.get("cs_last_season_id"), "S40")

    async def test_config_write_failure_keeps_old_pair(self):
        db = updater.DataManager()
        with patch.object(
            updater.runtime_config, "set", new_callable=AsyncMock,
            side_effect=RuntimeError("db down"),
        ):
            updated = await db._write_detected_season_pair(
                SeasonConfig("S41", "S40"), "S42", "S41",
            )

        self.assertIsNone(updated)
        self.assertEqual(await self.manager.get("cs_season_id"), "S41")

    async def test_partial_config_write_is_rolled_back(self):
        db = updater.DataManager()
        original_set = settings.runtime_config.set
        previous_writes = 0

        async def flaky_set(key, value, updated_by):
            nonlocal previous_writes
            if key == "cs_last_season_id":
                previous_writes += 1
                if previous_writes == 1:
                    raise RuntimeError("second write failed")
            return await original_set(key, value, updated_by)

        with patch.object(
            updater.runtime_config, "set", side_effect=flaky_set,
        ):
            updated = await db._write_detected_season_pair(
                SeasonConfig("S41", "S40"), "S42", "S41",
            )

        self.assertIsNone(updated)
        self.assertEqual(await self.manager.get("cs_season_id"), "S41")
        self.assertEqual(await self.manager.get("cs_last_season_id"), "S40")

    async def test_scheduled_probe_swallows_errors_and_is_registered(self):
        job = scheduler.get_job("cs_season_probe")
        self.assertIsNotNone(job)
        with patch.object(
            updater.db, "probe_active_season", new_callable=AsyncMock,
            side_effect=RuntimeError("network down"),
        ):
            await updater.probe_season_job()


if __name__ == "__main__":
    unittest.main()
