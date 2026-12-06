"""Major 淘汰赛共享解析器（按晋级图谱匹配、自动跳过季军赛）离线单元测试。

覆盖：

1. 纯解析器 ``resolve_playoff_matches``：常规 7 场（含 / 不含 ``matchups``）、
   8 场且季军赛在总决赛**之前** / **之后**、季军赛不会被误判成总决赛、
   同半区约束、非法 ``matchups`` 回退、进度永远是 ``7/7`` 上限；
2. 阶段资产 ``playoff_start_match_count`` 解析（缺省 / 非法 / 自定义）；
3. ``major_hw.calc_val`` 与 ``cs_server`` 网页态逐场（0..8 场）一致性：
   八强 / 半决赛 / 总决赛的已完成标志、冠军判定、作业通过率与网页 pick 状态
   必须同源，季军赛打完也不能提前点亮“冠军”；
4. 自定义 ``playoff_start_match_count`` 在群命令侧与网页侧同时生效。

测试使用临时文件 SQLite 与真实 ``local_storage``，不连接生产库、不联网、
不发 QQ 消息。``fcntl`` 垫片仅为让 ``allmsg`` 可导入（``cs_server`` 依赖链），
不改变业务逻辑。
"""

import json
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

# --- Windows test shim: allmsg imports fcntl (POSIX only) -------------------
if "fcntl" not in sys.modules:
    _fcntl = types.ModuleType("fcntl")
    _fcntl.LOCK_EX = 2
    _fcntl.LOCK_SH = 1
    _fcntl.LOCK_NB = 4
    _fcntl.LOCK_UN = 8
    _fcntl.flock = lambda fd, op: 0
    sys.modules["fcntl"] = _fcntl

import nonebot
from sqlalchemy import delete

ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(ROOT))

TMPDIR = Path(tempfile.mkdtemp(prefix="csbot_playoff_decider_"))
DB_FILE = TMPDIR / "playoff_decider_test.db"

nonebot.init(
    _env_file=None,
    driver="~fastapi",
    cs_database=f"sqlite+aiosqlite:///{DB_FILE.as_posix()}",
    cs_mysteam_id=0,
    cs_wmtoken="unused-test-token",
    cs_group_list=[],
    cs_event_group_list=[],
    major_name="2026-cologne",
    major_stage="playoffs",
    major_event_id=8301,
)

for _plugin in (
    "models",
    "utils",
    "runtime_config",
    "cs_db_val",
    "cs_db_upd",
    "chat_history",
    "cs_ai",
    "allmsg",
    "pic",
    "major_hw",
    "hltv_watcher",
    "cs_server",
):
    assert nonebot.load_plugin(ROOT / "plugins" / _plugin) is not None, _plugin

from plugins import cs_server as CS  # noqa: E402
from plugins.major_hw import playoff_homework as PH  # noqa: E402
from plugins.models import (  # noqa: E402
    Base,
    MajorHW,
    MajorHWSnapshot,
    MajorSimulationSnapshot,
    StorageItem,
)
from plugins.utils import async_session_factory, engine, local_storage  # noqa: E402

HW = nonebot.get_plugin("major_hw").module
STAGE = HW.major_stage_name
STORAGE_KEY = f"hltvresult{HW.config.major_event_id}"
SWISS_PREFIX = 33

assert STAGE == "2026-cologne-playoffs", STAGE

# 2026-cologne-playoffs.json 的八强对阵：前两场上半区、后两场下半区。
MATCHUPS = [
    ["Aurora", "BetBoom"],
    ["9z", "FURIA"],
    ["Spirit", "G2"],
    ["Falcons", "Vitality"],
]
QUAD = [
    ("Aurora", "BetBoom"),
    ("9z", "FURIA"),
    ("Spirit", "G2"),
    ("Falcons", "Vitality"),
]
SEMI = [("Aurora", "9z"), ("Spirit", "Falcons")]
THIRD = ("9z", "Falcons")  # 季军赛：双方都是半决赛败者
FINAL = ("Aurora", "Spirit")

UID_CORRECT = "100001"
UID_MIXED = "100002"


async def _create_schema() -> None:
    tables = [
        MajorHW.__table__,
        MajorHWSnapshot.__table__,
        MajorSimulationSnapshot.__table__,
        StorageItem.__table__,
    ]
    async with engine.begin() as conn:
        await conn.run_sync(lambda sync_conn: Base.metadata.create_all(sync_conn, tables=tables))


async def _clear_state() -> None:
    async with async_session_factory() as session:
        async with session.begin():
            await session.execute(delete(MajorHW))
            await session.execute(delete(MajorHWSnapshot))
            await session.execute(delete(StorageItem).where(StorageItem.key == STORAGE_KEY))


class _LocalStorage:
    """把 ``local_storage`` 换成直接读写临时库，避免跨测试残留。"""

    async def get(self, key: str, default: str | None = None):
        return await local_storage.get(key, default)

    async def set(self, key: str, value: str) -> None:
        await local_storage.set(key, value)


def _swiss_rows(count: int = SWISS_PREFIX) -> list[tuple[str, str, str, str]]:
    return [
        ("Spirit", "Vitality", "2:0", f"swiss{index}")
        for index in range(count)
    ]


def _playoff_rows(third_before_final: bool) -> list[tuple[str, str, str, str]]:
    matches = [*QUAD, *SEMI]
    matches += [THIRD, FINAL] if third_before_final else [FINAL, THIRD]
    return [(winner, loser, "2:0", f"playoff{index}") for index, (winner, loser) in enumerate(matches)]


def _games_newest_first(
    playoff_count: int,
    third_before_final: bool = True,
    swiss_count: int = SWISS_PREFIX,
) -> list[tuple[str, str, str, str]]:
    chronological = [*_swiss_rows(swiss_count), *_playoff_rows(third_before_final)[:playoff_count]]
    return list(reversed(chronological))


# 8 场淘汰赛（含季军赛）逐场推进的期望状态：finished / quad / semi / final。
EXPECTED_THIRD_BEFORE_FINAL = {
    0: (0, False, False, False),
    1: (1, False, False, False),
    2: (2, False, False, False),
    3: (3, False, False, False),
    4: (4, True, False, False),
    5: (5, True, False, False),
    6: (6, True, True, False),
    7: (6, True, True, False),  # 第 7 场是季军赛：冠军必须仍然待定
    8: (7, True, True, True),   # 第 8 场才是总决赛
}
EXPECTED_THIRD_AFTER_FINAL = {
    **{count: EXPECTED_THIRD_BEFORE_FINAL[count] for count in range(7)},
    7: (7, True, True, True),   # 第 7 场就是总决赛
    8: (7, True, True, True),   # 第 8 场季军赛不增加场次
}


# --------------------------------------------------------------------------- #
# 1. 纯解析器
# --------------------------------------------------------------------------- #
class PlayoffResolverPureTest(unittest.TestCase):
    BRACKET = [["A", "B"], ["C", "D"], ["E", "F"], ["G", "H"]]
    QUAD = [("A", "B"), ("C", "D"), ("E", "F"), ("G", "H")]
    SEMI = [("A", "C"), ("E", "G")]
    THIRD = ("C", "G")
    FINAL = ("A", "E")

    def _resolve(self, results, matchups=BRACKET):
        return PH.resolve_playoff_matches(results, matchups)

    def test_start_match_count_asset_parsing(self):
        self.assertEqual(PH.resolve_playoff_start_match_count({}), 33)
        self.assertEqual(PH.resolve_playoff_start_match_count(None), 33)
        self.assertEqual(PH.resolve_playoff_start_match_count({"playoff_start_match_count": 21}), 21)
        self.assertEqual(PH.resolve_playoff_start_match_count({"playoff_start_match_count": "25"}), 25)
        self.assertEqual(PH.resolve_playoff_start_match_count({"playoff_start_match_count": "oops"}), 33)
        self.assertEqual(PH.resolve_playoff_start_match_count({"playoff_start_match_count": -1}), 33)
        self.assertEqual(PH.resolve_playoff_start_match_count({}, default=10), 10)

    def test_seven_game_bracket_with_matchups(self):
        resolution = self._resolve([*self.QUAD, *self.SEMI, self.FINAL])
        self.assertEqual(resolution.quad_matches, self.QUAD)
        self.assertEqual(resolution.semi_matches, self.SEMI)
        self.assertEqual(resolution.final_matches, [self.FINAL])
        self.assertEqual(resolution.quad_winners, ["A", "C", "E", "G"])
        self.assertEqual(resolution.quad_losers, ["B", "D", "F", "H"])
        self.assertEqual(resolution.semi_winners, ["A", "E"])
        self.assertEqual(resolution.semi_losers, ["C", "G"])
        self.assertEqual(resolution.final_winners, ["A"])
        self.assertEqual(resolution.final_losers, ["E"])
        self.assertEqual(
            resolution.eliminated,
            {"B", "D", "F", "H", "C", "G", "E"},
        )
        self.assertEqual(resolution.ignored_matches, [])
        self.assertTrue(resolution.quad_done)
        self.assertTrue(resolution.semi_done)
        self.assertTrue(resolution.final_done)
        self.assertEqual(resolution.finished_match_count, 7)
        self.assertEqual(resolution.total_match_count, 7)
        self.assertEqual(resolution.progress, "7/7")

        winners = resolution.winners
        self.assertEqual(winners["4强"], ["A", "C", "E", "G"])
        self.assertEqual(winners["2强"], ["A", "E"])
        self.assertEqual(winners["冠军"], ["A"])
        self.assertEqual(resolution.losers["冠军"], ["E"])

        as_dict = resolution.as_dict()
        for key in (
            "quad_winners",
            "quad_losers",
            "semi_winners",
            "semi_losers",
            "final_winners",
            "final_losers",
            "eliminated",
            "quad_done",
            "semi_done",
            "final_done",
            "finished_match_count",
            "total_match_count",
        ):
            self.assertIn(key, as_dict)

    def test_seven_game_bracket_without_matchups(self):
        resolution = self._resolve([*self.QUAD, *self.SEMI, self.FINAL], matchups=None)
        self.assertEqual(resolution.quad_matches, self.QUAD)
        self.assertEqual(resolution.semi_matches, self.SEMI)
        self.assertEqual(resolution.final_matches, [self.FINAL])
        self.assertEqual(resolution.ignored_matches, [])

    def test_third_place_before_final_never_becomes_champion(self):
        # 前 7 场 = 八强 4 + 半决赛 2 + 季军赛：冠军必须待定，且季军赛胜者不得当冠军。
        partial = self._resolve([*self.QUAD, *self.SEMI, self.THIRD])
        self.assertEqual(partial.final_matches, [])
        self.assertFalse(partial.final_done)
        self.assertTrue(partial.semi_done)
        self.assertEqual(partial.finished_match_count, 6)
        self.assertEqual(partial.ignored_matches, [self.THIRD])
        self.assertNotIn("C", partial.final_winners)
        self.assertEqual(partial.final_winners, [])

        full = self._resolve([*self.QUAD, *self.SEMI, self.THIRD, self.FINAL])
        self.assertEqual(full.final_matches, [self.FINAL])
        self.assertEqual(full.final_winners, ["A"])
        self.assertEqual(full.ignored_matches, [self.THIRD])
        self.assertEqual(full.finished_match_count, 7)
        self.assertEqual(full.progress, "7/7")

    def test_third_place_after_final(self):
        full = self._resolve([*self.QUAD, *self.SEMI, self.FINAL, self.THIRD])
        self.assertEqual(full.final_matches, [self.FINAL])
        self.assertEqual(full.final_winners, ["A"])
        self.assertEqual(full.ignored_matches, [self.THIRD])
        self.assertEqual(full.finished_match_count, 7)
        self.assertEqual(full.progress, "7/7")

    def test_third_place_without_matchups_before_final(self):
        # 历史资产没有 matchups 时，两个半决赛必然先于季军赛打完，仍能跳过季军赛。
        full = self._resolve([*self.QUAD, *self.SEMI, self.THIRD, self.FINAL], matchups=None)
        self.assertEqual(full.final_matches, [self.FINAL])
        self.assertEqual(full.ignored_matches, [self.THIRD])
        self.assertEqual(full.finished_match_count, 7)

    def test_matchups_within_halves_reordered(self):
        reordered = [self.BRACKET[1], self.BRACKET[0], self.BRACKET[3], self.BRACKET[2]]
        resolution = self._resolve([*self.QUAD, *self.SEMI, self.THIRD, self.FINAL], reordered)
        self.assertEqual(resolution.quad_matches, self.QUAD)
        self.assertEqual(resolution.final_matches, [self.FINAL])

    def test_invalid_matchups_falls_back_to_first_four(self):
        resolution = self._resolve([*self.QUAD, *self.SEMI, self.FINAL], matchups=[["A", "B"]])
        self.assertEqual(resolution.quad_matches, self.QUAD)
        self.assertEqual(resolution.final_matches, [self.FINAL])

    def test_semifinal_must_stay_inside_same_half(self):
        # C 属于上半区、E/G 属于下半区：C vs G 不是合法半决赛，不能被计入。
        results = [*self.QUAD, ("C", "G")]
        resolution = self._resolve(results)
        self.assertEqual(resolution.semi_matches, [])
        self.assertFalse(resolution.semi_done)

    def test_extra_exhibition_matches_are_ignored_and_progress_capped(self):
        exhibition = [("B", "H"), ("D", "F")]
        resolution = self._resolve([*self.QUAD, *self.SEMI, self.FINAL, *exhibition])
        self.assertEqual(resolution.final_matches, [self.FINAL])
        self.assertEqual(resolution.ignored_matches, exhibition)
        self.assertEqual(resolution.finished_match_count, 7)
        self.assertEqual(resolution.progress, "7/7")

    def test_empty_and_garbage_results(self):
        resolution = self._resolve([])
        self.assertFalse(resolution.quad_done)
        self.assertFalse(resolution.final_done)
        self.assertEqual(resolution.finished_match_count, 0)
        self.assertEqual(resolution.progress, "0/7")

        resolution = self._resolve([(), ("A",), (1, 2), ("", "B"), ("A", "B", "2:0")])
        self.assertEqual(resolution.quad_matches, [("A", "B")])
        self.assertEqual(resolution.finished_match_count, 1)

    def test_playoff_results_from_games_keeps_eighth_game(self):
        # 旧实现按 [start:start+7] 截断会丢掉第 8 场（真正的总决赛）。
        games = _games_newest_first(8, swiss_count=33)
        results = PH.playoff_results_from_games(games, 33)
        self.assertEqual(len(results), 8)
        self.assertEqual(results[-1], FINAL)
        self.assertEqual(results[6], THIRD)


# --------------------------------------------------------------------------- #
# 2. calc_val 与网页态逐场一致性
# --------------------------------------------------------------------------- #
class PlayoffCalcValConsistencyTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await _create_schema()
        await _clear_state()
        await local_storage.set(STORAGE_KEY, "[]")
        await HW.db.add_hw(UID_CORRECT, STAGE + "-quad", json.dumps(["Aurora", "9z", "Spirit", "Falcons"]))
        await HW.db.add_hw(UID_CORRECT, STAGE + "-semi", json.dumps(["Aurora", "Spirit"]))
        await HW.db.add_hw(UID_CORRECT, STAGE + "-final", json.dumps(["Aurora"]))
        await HW.db.add_hw(UID_MIXED, STAGE + "-quad", json.dumps(["Aurora", "FURIA", "G2", "Falcons"]))
        await HW.db.add_hw(UID_MIXED, STAGE + "-semi", json.dumps(["Aurora", "Falcons"]))
        await HW.db.add_hw(UID_MIXED, STAGE + "-final", json.dumps(["Aurora"]))
        # SQLite 把 NaN 绑成 NULL，会撞上 NOT NULL；生产是 PostgreSQL。
        # 这里只拦截写入，读取仍走真实 DB，语义与线上一致。
        self.written: dict[str, tuple[float, float]] = {}
        self._set_patcher = patch.object(HW.db, "set_uid_val", side_effect=self._record)
        self._set_patcher.start()

    async def _record(self, uid, stage, winrate, expval):
        self.written[stage] = (winrate, expval)

    async def asyncTearDown(self):
        self._set_patcher.stop()
        await _clear_state()

    def _values(self, uid: str) -> tuple[float, float, float, float, float, float]:
        nan = float("nan")
        quad = self.written.get(STAGE + "-quad", (nan, nan))
        semi = self.written.get(STAGE + "-semi", (nan, nan))
        final = self.written.get(STAGE + "-final", (nan, nan))
        return (quad[0], quad[1], semi[0], semi[1], final[0], final[1])

    def _assert_pending(self, value: float) -> None:
        self.assertNotEqual(value, value, f"期望 NaN，实际 {value}")

    async def _run_arrangement(self, third_before_final: bool, expected: dict[int, tuple[int, bool, bool, bool]]):
        for count in range(9):
            games = _games_newest_first(count, third_before_final)
            await local_storage.set(STORAGE_KEY, json.dumps(games))
            await HW.calc_val(UID_CORRECT)
            quad_wr, quad_exp, semi_wr, semi_exp, final_wr, final_exp = self._values(UID_CORRECT)
            finished, quad_done, semi_done, final_done = expected[count]
            label = f"count={count} third_before_final={third_before_final}"

            # 场次进度：季军赛不计数，永远 <= 7。
            state = CS._playoff_state(games)
            self.assertEqual(state["finished_match_count"], finished, label)
            self.assertEqual(state["total_match_count"], 7, label)
            self.assertLessEqual(state["finished_match_count"], 7, label)

            # 冠军判定同源。
            self.assertEqual(state["winners"]["冠军"], ["Aurora"] if final_done else [], label)
            if not final_done:
                self._assert_pending(final_exp)
            else:
                self.assertEqual(final_exp, 1.0, label)
            self.assertEqual(final_wr == final_wr, final_done, label)

            # 八强 / 半决赛完成标志与 expval 一致。
            self.assertEqual(quad_exp == quad_exp, quad_done, label)
            if quad_done:
                self.assertEqual(quad_exp, 4.0, label)
                self.assertEqual(quad_wr, 1.0, label)
            self.assertEqual(semi_exp == semi_exp, semi_done, label)
            if semi_done:
                self.assertEqual(semi_exp, 2.0, label)
                self.assertEqual(semi_wr, 1.0, label)

            # 网页接口返回同一进度与冠军。
            response = await CS.get_major_homework_rank(None)
            self.assertEqual(response.finishedMatchCount, finished, label)
            self.assertEqual(response.totalMatchCount, 7, label)
            champion_pick = response.resultPicks["冠军"][0]
            self.assertEqual(champion_pick.team, "Aurora" if final_done else "?", label)
            self.assertEqual(champion_pick.status, "correct" if final_done else "pending", label)

            players = {player.uid: player for player in response.players}
            correct_player = players[UID_CORRECT]
            self.assertEqual(
                correct_player.picks["冠军"][0].status,
                "correct" if final_done else "pending",
                label,
            )
            self.assertEqual(
                correct_player.picks["2强"][0].status,
                "correct" if semi_done else "pending",
                label,
            )

    async def test_third_place_before_final_progression(self):
        await self._run_arrangement(True, EXPECTED_THIRD_BEFORE_FINAL)

    async def test_third_place_after_final_progression(self):
        await self._run_arrangement(False, EXPECTED_THIRD_AFTER_FINAL)

    async def test_mixed_homework_scoring(self):
        # 季军赛打完时（8 场中的第 7 场），混合作业的冠军仍必须待定。
        games = _games_newest_first(7, third_before_final=True)
        await local_storage.set(STORAGE_KEY, json.dumps(games))
        await HW.calc_val(UID_MIXED)
        quad_wr, quad_exp, semi_wr, semi_exp, final_wr, final_exp = self._values(UID_MIXED)
        self.assertEqual(quad_exp, 2.0)
        self.assertEqual(quad_wr, 1.0)
        self.assertEqual(semi_exp, 1.0)  # Aurora 进了决赛
        self.assertEqual(semi_wr, 1.0)
        self._assert_pending(final_exp)
        self._assert_pending(final_wr)

        state = CS._playoff_state(games)
        self.assertEqual(state["winners"]["2强"], ["Aurora", "Spirit"])
        self.assertEqual(state["losers"]["2强"], ["9z", "Falcons"])
        self.assertEqual(CS._playoff_pick_status("Falcons", "2强", state), "wrong")
        self.assertEqual(CS._playoff_pick_status("Aurora", "冠军", state), "pending")

        # 总决赛结束后冠军才落地。
        games = _games_newest_first(8, third_before_final=True)
        await local_storage.set(STORAGE_KEY, json.dumps(games))
        await HW.calc_val(UID_MIXED)
        *_, final_wr, final_exp = self._values(UID_MIXED)
        self.assertEqual(final_exp, 1.0)
        self.assertEqual(final_wr, 1.0)
        state = CS._playoff_state(games)
        self.assertEqual(CS._playoff_record_status("Falcons", state), "finalist")
        self.assertEqual(CS._playoff_record_status("Aurora", state), "champion")
        self.assertEqual(CS._playoff_record_status("Spirit", state), "runner-up")
        self.assertEqual(CS._playoff_record_status("BetBoom", state), "semifinalist")
        # 季军赛不得被重复计入战绩：两队都只有“八强 1 胜 + 半决赛 1 负”。
        self.assertEqual(state["records"]["Falcons"], (1, 1))
        self.assertEqual(state["records"]["9z"], (1, 1))
        self.assertEqual(state["records"]["Aurora"], (3, 0))


# --------------------------------------------------------------------------- #
# 3. 自定义 playoff_start_match_count
# --------------------------------------------------------------------------- #
class PlayoffStartCountTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await _create_schema()
        await _clear_state()
        await HW.db.add_hw(UID_CORRECT, STAGE + "-quad", json.dumps(["Aurora", "9z", "Spirit", "Falcons"]))
        await HW.db.add_hw(UID_CORRECT, STAGE + "-semi", json.dumps(["Aurora", "Spirit"]))
        await HW.db.add_hw(UID_CORRECT, STAGE + "-final", json.dumps(["Aurora"]))
        self.written: dict[str, tuple[float, float]] = {}
        self._set_patcher = patch.object(HW.db, "set_uid_val", side_effect=self._record)
        self._set_patcher.start()

    async def _record(self, uid, stage, winrate, expval):
        self.written[stage] = (winrate, expval)

    async def asyncTearDown(self):
        self._set_patcher.stop()
        await _clear_state()

    def _final_values(self):
        nan = float("nan")
        return self.written.get(STAGE + "-final", (nan, nan))

    async def test_stage_asset_default_is_33(self):
        self.assertEqual(HW.playoff_start_match_count, 33)
        self.assertEqual(CS._playoff_start_match_count(), 33)

    async def test_custom_start_match_count_applies_to_both_plugins(self):
        # 10 场瑞士轮 + 8 场淘汰赛（含季军赛）：默认 33 会把整段淘汰赛切掉，
        # 自定义 10 才能解析出总决赛。
        games = _games_newest_first(8, third_before_final=True, swiss_count=10)
        await local_storage.set(STORAGE_KEY, json.dumps(games))

        await HW.calc_val(UID_CORRECT)
        final_wr, final_exp = self._final_values()
        self.assertNotEqual(final_exp, final_exp, "默认 33 不应解析出冠军")
        self.assertEqual(CS._playoff_state(games)["finished_match_count"], 0)

        with patch.object(HW, "playoff_start_match_count", 10), patch.object(
            CS, "_playoff_start_match_count", lambda: 10
        ):
            await HW.calc_val(UID_CORRECT)
            final_wr, final_exp = self._final_values()
            self.assertEqual(final_exp, 1.0)
            self.assertEqual(final_wr, 1.0)
            state = CS._playoff_state(games)
            self.assertEqual(state["finished_match_count"], 7)
            self.assertEqual(state["winners"]["冠军"], ["Aurora"])
            response = await CS.get_major_homework_rank(None)
            self.assertEqual(response.finishedMatchCount, 7)
            self.assertEqual(response.resultPicks["冠军"][0].team, "Aurora")

    async def test_games_still_newest_first(self):
        # local_storage 中赛果是倒序；解析器必须自行反转，不能把季军赛当成八强赛。
        games = _games_newest_first(8, third_before_final=True, swiss_count=10)
        await local_storage.set(STORAGE_KEY, json.dumps(games))
        with patch.object(HW, "playoff_start_match_count", 10), patch.object(
            CS, "_playoff_start_match_count", lambda: 10
        ):
            state = CS._playoff_state(games)
            self.assertEqual(state["finished_match_count"], 7)
            self.assertEqual(state["winners"]["4强"], ["Aurora", "9z", "Spirit", "Falcons"])
            self.assertEqual(state["ignored_matches"], [THIRD])


if __name__ == "__main__":
    unittest.main()
