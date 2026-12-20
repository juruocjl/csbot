"""cs_db_upd 对局详情空值防护离线单测。

纯离线 mock：不联网、不连接生产库、不发送 QQ 消息。
"""

from __future__ import annotations

from pathlib import Path
import sys
import time
import unittest
from unittest.mock import AsyncMock, Mock, patch

import nonebot
from sqlalchemy import func, select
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

from plugins import cs_db_upd as updater
from plugins import cs_db_val as queries
from plugins.models import (
    MatchStatsGP,
    MatchStatsGPExtra,
    MatchStatsPW,
    MatchStatsPWExtra,
    SteamBaseInfo,
    SteamExtraInfo,
)
from plugins.runtime_config import SeasonConfig


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def json(self):
        return self.payload


class FakeClient:
    """模拟完美接口：对局详情、PW 列表与 GP 列表，全部返回本地预设载荷。"""

    def __init__(self, payload):
        self.payload = payload
        self.pw_match_list: list[dict] = []
        self.gp_public = False
        self.calls = 0

    def post(self, url, *, headers=None, json=None, **kwargs):
        self.calls += 1
        if "csgoSeasonId" in json:
            matches = self.pw_match_list if json.get("page", 1) == 1 else []
            return FakeResponse(
                {"statusCode": 0, "data": {"matchList": matches}},
            )
        if json.get("dataSource") == 0:
            return FakeResponse(
                {"statusCode": 0, "data": {"dataPublic": self.gp_public, "matchList": []}},
            )
        return FakeResponse(self.payload)


def pw_base() -> dict:
    return {
        "map": "de_mirage",
        "duration": 2400,
        "mode": "天梯",
        "greenMatch": 0,
        "winTeam": 1,
        "score1": 13,
        "score2": 8,
    }


def pw_player(player_id: str, team: int, team_id: int) -> dict:
    return {
        "playerId": player_id,
        "team": team,
        "teamId": team_id,
        "pwRating": 1.2,
        "we": 5.0,
        "pvpScore": 2000,
        "pvpStars": 10,
        "pvpScoreChange": 12,
        "mvp": 2,
        "kill": 20,
        "death": 12,
        "assist": 5,
        "entryKill": 3,
        "firstDeath": 2,
        "headShot": 8,
        "headShotRatio": 40.0,
        "dmgArmor": 100,
        "dmgHealth": 1500,
        "snipeNum": 1,
        "flashTeammate": 1,
        "flashSuccess": 4,
        "throwsCnt": 12,
        "twoKill": 3,
        "threeKill": 1,
        "fourKill": 0,
        "fiveKill": 0,
        "vs1": 1,
        "vs2": 0,
        "vs3": 0,
        "vs4": 0,
        "vs5": 0,
        "adpr": 90.5,
        "rws": 9.0,
    }


def gp_base() -> dict:
    return {
        "map": "de_inferno",
        "winTeam": 1,
        "score1": 13,
        "score2": 7,
        "mode": "官匹",
        "duration": 2500,
    }


def gp_player(player_id: str, team: int) -> dict:
    return {
        "playerId": player_id,
        "team": team,
        "adpr": 85.0,
        "rws": 8.0,
        "kill": 18,
    }


def pw_payload() -> dict:
    return {
        "statusCode": 0,
        "data": {
            "base": pw_base(),
            "players": [
                pw_player("76561199047964816", team=1, team_id=101),
                pw_player("76561199047964817", team=2, team_id=102),
            ],
        },
    }


def gp_payload() -> dict:
    return {
        "statusCode": 0,
        "data": {
            "base": gp_base(),
            "players": [
                gp_player("76561199047964816", team=1),
                gp_player("76561199047964817", team=2),
            ],
        },
    }


def empty_payloads(base_factory, player_factory) -> dict[str, dict]:
    return {
        "data_none": {"statusCode": 0, "data": None},
        "base_none": {
            "statusCode": 0,
            "data": {"base": None, "players": [player_factory()]},
        },
        "players_none": {
            "statusCode": 0,
            "data": {"base": base_factory(), "players": None},
        },
        "players_empty": {
            "statusCode": 0,
            "data": {"base": base_factory(), "players": []},
        },
    }


class CsDbUpdNullMatchTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        async with self.engine.begin() as connection:
            for model in (
                MatchStatsPW,
                MatchStatsPWExtra,
                MatchStatsGP,
                MatchStatsGPExtra,
                SteamBaseInfo,
                SteamExtraInfo,
            ):
                await connection.run_sync(model.__table__.create)

        self.client = FakeClient({"statusCode": 0, "data": None})
        self.db = updater.DataManager()
        self.warning = Mock()
        self.patches = [
            patch.object(updater, "get_session", return_value=self.client),
            patch.object(updater.asyncio, "sleep", new_callable=AsyncMock),
            patch.object(
                self.db, "_update_stats_card", new_callable=AsyncMock, return_value=None,
            ),
            patch.object(self.db, "_update_extra_info", new_callable=AsyncMock),
            patch.object(updater.logger, "warning", self.warning),
        ]
        for patched in self.patches:
            patched.start()

    async def asyncTearDown(self):
        for patched in reversed(self.patches):
            patched.stop()
        await self.engine.dispose()

    async def _pw(self, mid: str, payload: dict) -> int:
        self.client.payload = payload
        async with self.sessions.begin() as session:
            return await self.db._update_match(mid, 1790000000, "S41", session)

    async def _gp(self, mid: str, payload: dict) -> int:
        self.client.payload = payload
        async with self.sessions.begin() as session:
            return await self.db._update_matchgp(mid, 1790000000, session)

    async def _count(self, model, mid: str) -> int:
        async with self.sessions() as session:
            stmt = select(func.count()).select_from(model).where(model.mid == mid)
            return (await session.execute(stmt)).scalar_one()

    async def _get(self, model, mid: str):
        async with self.sessions() as session:
            return await session.get(model, mid)

    async def test_pw_empty_detail_returns_zero_without_writing_rows(self):
        variants = empty_payloads(
            pw_base,
            lambda: pw_player("76561199047964816", team=1, team_id=101),
        )
        for name, payload in variants.items():
            mid = f"pw-{name}"
            with self.subTest(case=name):
                self.warning.reset_mock()
                result = await self._pw(mid, payload)

                self.assertEqual(result, 0)
                self.assertEqual(await self._count(MatchStatsPW, mid), 0)
                self.assertEqual(await self._count(MatchStatsPWExtra, mid), 0)
                self.assertTrue(self.warning.called)
                message = self.warning.call_args.args[0]
                self.assertIn(mid, message)
                self.assertIn("missing_base=", message)
                self.assertIn("missing_players=", message)

    async def test_gp_empty_detail_returns_zero_and_keeps_retryable_state(self):
        variants = empty_payloads(
            gp_base,
            lambda: gp_player("76561199047964816", team=1),
        )
        for name, payload in variants.items():
            mid = f"gp-{name}"
            with self.subTest(case=name):
                self.warning.reset_mock()
                result = await self._gp(mid, payload)

                self.assertEqual(result, 0)
                self.assertEqual(await self._count(MatchStatsGP, mid), 0)
                extra = await self._get(MatchStatsGPExtra, mid)
                self.assertIsNotNone(extra)
                # 未推进退避时间/抓取次数，下一轮 update_stats 仍会立即重试。
                self.assertEqual(extra.nextUpdateTime, 0)
                self.assertEqual(extra.fetchCount, 0)
                self.assertTrue(self.warning.called)
                message = self.warning.call_args.args[0]
                self.assertIn(mid, message)
                self.assertIn("missing_base=", message)
                self.assertIn("missing_players=", message)

    async def test_pw_normal_payload_is_parsed_after_empty(self):
        mid = "pw-normal"
        self.assertEqual(
            await self._pw(mid, {"statusCode": 0, "data": {"base": None, "players": None}}),
            0,
        )
        self.assertEqual(await self._count(MatchStatsPW, mid), 0)

        result = await self._pw(mid, pw_payload())

        self.assertEqual(result, 1)
        self.assertEqual(await self._count(MatchStatsPW, mid), 2)
        async with self.sessions() as session:
            rows = (
                await session.execute(select(MatchStatsPW).where(MatchStatsPW.mid == mid))
            ).scalars().all()
        self.assertEqual({row.steamid for row in rows}, {
            "76561199047964816", "76561199047964817",
        })
        self.assertEqual({row.mapName for row in rows}, {"de_mirage"})
        self.assertEqual({row.team for row in rows}, {1, 2})

    async def test_gp_normal_payload_is_parsed_after_empty(self):
        mid = "gp-normal"
        self.assertEqual(
            await self._gp(mid, {"statusCode": 0, "data": {"base": None, "players": None}}),
            0,
        )
        self.assertEqual(await self._count(MatchStatsGP, mid), 0)

        result = await self._gp(mid, gp_payload())

        self.assertEqual(result, 1)
        self.assertEqual(await self._count(MatchStatsGP, mid), 2)
        async with self.sessions() as session:
            rows = (
                await session.execute(select(MatchStatsGP).where(MatchStatsGP.mid == mid))
            ).scalars().all()
        self.assertEqual({row.steamid for row in rows}, {
            "76561199047964816", "76561199047964817",
        })
        self.assertEqual({row.mapName for row in rows}, {"de_inferno"})
        self.assertEqual({row.adpr for row in rows}, {85.0})
        extra = await self._get(MatchStatsGPExtra, mid)
        self.assertEqual(extra.fetchCount, 1)
        self.assertGreater(extra.nextUpdateTime, int(time.time()))

    async def test_update_stats_retries_empty_pw_match_next_round(self):
        steamid = "76561199047964816"
        async with self.sessions.begin() as session:
            session.add(SteamBaseInfo(
                steamid=steamid,
                name="player",
                updateTime=0,
                updateMatchTime=0,
                avatarlink="",
                ladderScore="[]",
                lasttime=1000,
            ))
        self.client.payload = {"statusCode": 0, "data": {"base": None, "players": None}}
        self.client.pw_match_list = [{"matchId": "pw-retry", "timeStamp": 2000}]
        self.client.gp_public = False
        common_patches = (
            patch.object(updater, "async_session_factory", self.sessions),
            patch.object(queries, "async_session_factory", self.sessions),
            patch.object(
                updater.runtime_config,
                "get_seasons",
                new_callable=AsyncMock,
                return_value=SeasonConfig("S41", "S40"),
            ),
            patch.object(
                self.db,
                "_update_faceit_matches",
                new_callable=AsyncMock,
                return_value=[],
            ),
        )

        with common_patches[0], common_patches[1], common_patches[2], common_patches[3]:
            await self.db.update_stats(steamid, interval=0)
        async with self.sessions() as session:
            base = await session.get(SteamBaseInfo, steamid)
        # 空详情未落库，lasttime 不越过该场，下一轮仍会抓取。
        self.assertEqual(base.lasttime, 1000)
        self.assertEqual(await self._count(MatchStatsPW, "pw-retry"), 0)

        self.client.payload = pw_payload()
        with common_patches[0], common_patches[1], common_patches[2], common_patches[3]:
            await self.db.update_stats(steamid, interval=0)
        async with self.sessions() as session:
            base = await session.get(SteamBaseInfo, steamid)
        self.assertEqual(base.lasttime, 2000)
        self.assertEqual(await self._count(MatchStatsPW, "pw-retry"), 2)

    async def test_detail_stats_null_data_skips_profile_update(self):
        db = updater.DataManager()
        with patch.object(
            db,
            "_request_detail_stats",
            new_callable=AsyncMock,
            return_value={"statusCode": 0, "data": None},
        ):
            async with self.sessions.begin() as session:
                result = await db._update_stats_card(
                    "76561199047964816",
                    session,
                    interval=-1,
                    seasons=SeasonConfig("S41", "S40"),
                )

        self.assertIsNone(result)
        self.assertTrue(self.warning.called)
        message = self.warning.call_args.args[0]
        self.assertIn("detailStats", message)
        self.assertIn("76561199047964816", message)


if __name__ == "__main__":
    unittest.main()
