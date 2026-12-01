"""离线回归：赛事作业结果浮点精度（稳过玩家被算成 ``❔``）。

线上故障：``stage='2026-singapore-stage2'`` 两位稳过玩家（``2078553406`` /
``3662762862``）的 ``winrate`` 是 ``1.0000000000000002``，而消费端用严格
``== 1.0`` 判稳过，于是 ``/赛事作业结果`` 既不打 ``✅`` 也不计入奖牌。

根因：``verify.evaluate_combination`` 用 3.12 的补偿求和 ``sum()`` 做分母，
却用朴素 ``+=`` 累加分子，全过时出现 ``1.0000000000000002`` /
``0.9999999999999999``。

本测试覆盖：

1. ``evaluate_combination``：全过 / 全挂 / 混合 / 零权重 / 全零 权重；
2. 数值掩码（``# teams:`` + ``m ...``）分支同样精确，且与字符串分支一致；
3. 遗留朴素公式的漂移被复现（证明用例真的踩中了原始 Bug）；
4. ``to_emoji`` 与奖牌计数辅助函数在 ``1.0`` / ``1.0000000000000002`` /
   ``0.9999999999999999`` / ``0.0`` / ``1e-16`` / ``0.999`` / ``0.001`` /
   ``nan`` 上的判定；
5. 真实「未定」概率（``0.999999``、``0.001``）不被误伤成稳过 / 稳挂。

纯离线：临时 SQLite、不联网、不发 QQ 消息。
"""

import json
import sys
import tempfile
import types
import unittest
from pathlib import Path

# --- Windows test shim: allmsg imports fcntl (POSIX only) -------------------
try:
    import fcntl as _real_fcntl  # noqa: F401
except ImportError:
    _fcntl = types.ModuleType("fcntl")
    _fcntl.LOCK_EX = 2
    _fcntl.LOCK_SH = 1
    _fcntl.LOCK_NB = 4
    _fcntl.LOCK_UN = 8
    _fcntl.flock = lambda fd, op: 0
    sys.modules["fcntl"] = _fcntl

import nonebot

ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(ROOT))

TMPDIR = Path(tempfile.mkdtemp(prefix="csbot_hw_precision_"))
DB_FILE = TMPDIR / "hw_precision_test.db"

nonebot.init(
    _env_file=None,
    driver="~fastapi",
    cs_database=f"sqlite+aiosqlite:///{DB_FILE.as_posix()}",
    cs_mysteam_id=0,
    cs_wmtoken="unused-test-token",
    cs_group_list=[],
    cs_event_group_list=[],
    major_name="2026-singapore",
    major_stage="stage2",
    major_event_id=9303,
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
):
    assert nonebot.load_plugin(ROOT / "plugins" / _plugin) is not None, _plugin

from plugins.major_hw import verify as VERIFY  # noqa: E402
from plugins.major_hw.verify import SimulationResults  # noqa: E402

HW = nonebot.get_plugin("major_hw").module

TEAMS = ["Alpha", "Bravo", "Charlie", "Delta", "Echo", "Foxtrot", "Golf", "Hotel", "India", "Juliett"]

GROUP_30 = TEAMS[0:2]
GROUP_312 = TEAMS[2:8]
GROUP_03 = TEAMS[8:10]

COMBO = {"3-0": GROUP_30, "3-1/3-2": GROUP_312, "0-3": GROUP_03}

# 朴素 ``+=`` 求和后除以 3.12 补偿求和 ``sum()``，结果为 1.0000000000000002
# ——与线上两位玩家完全同型的漂移权重。
DRIFT_WEIGHTS = (0.0001, 0.0002, 0.0003)

# 掩码分支：命中 10 队 / 命中 8 队 / 命中 8 队（三个正权重分支都 >= 5）
FULL_MASK = (0b11, 0b11111100, 0b1100000000)
MASK_ROWS = (
    FULL_MASK,
    (0b11, 0b11111100, 0),            # 3-0 全中 + 3-1/3-2 全中 = 8
    (0, 0b11111100, 0b1100000000),    # 3-1/3-2 全中 + 0-3 全中 = 8
)
MASK_LINES = ("m 3 fc 300: 0.0001/1", "m 3 fc 0: 0.0002/1", "m 0 fc 300: 0.0003/1")


def correct_key(tag: str = "") -> tuple:
    """命中全部 10 支队伍的分支；``tag`` 只用来区分不同分支的 key。"""
    extra = frozenset([tag]) if tag else frozenset()
    return (frozenset(GROUP_30) | extra, frozenset(GROUP_312), frozenset(GROUP_03))


def wrong_key(tag: str) -> tuple:
    """一个都不中的分支。"""
    return (frozenset([tag]), frozenset(), frozenset())


class TestDriftFixture(unittest.TestCase):
    """先证明用例真的复现了原始 Bug，避免「修复后测不出差异」。"""

    def test_naive_formula_still_drifts(self):
        naive = 0.0
        for weight in DRIFT_WEIGHTS:
            naive += weight
        legacy = naive / sum(DRIFT_WEIGHTS)
        self.assertNotEqual(legacy, 1.0)
        self.assertGreater(legacy, 1.0)
        self.assertEqual(repr(legacy), "1.0000000000000002")

    def test_production_value_shape(self):
        value = 1.0000000000000002
        self.assertEqual(repr(value), "1.0000000000000002")
        # 消费端旧逻辑：严格 == 1.0 判稳过，所以这里必然是 ❔
        self.assertFalse(value == 1.0)
        # 新逻辑必须认它
        self.assertTrue(VERIFY.is_stable_pass(value))


class TestEvaluateCombination(unittest.TestCase):
    def test_all_pass_is_exactly_one(self):
        results = {
            correct_key(): DRIFT_WEIGHTS[0],
            correct_key("extra"): DRIFT_WEIGHTS[1],
            correct_key("more"): DRIFT_WEIGHTS[2],
        }
        _, prob, expected = VERIFY.evaluate_combination(COMBO, results)
        self.assertEqual(prob, 1.0)
        self.assertEqual(repr(prob), "1.0")
        self.assertTrue(VERIFY.is_stable_pass(prob))
        self.assertGreater(expected, 5.0)

    def test_all_pass_with_mixed_branch_shapes_is_exactly_one(self):
        # 三个分支命中数不同但都 >= 5，同样必须精确 1.0
        results = {
            correct_key(): DRIFT_WEIGHTS[0],
            (frozenset(TEAMS[0:2]), frozenset(GROUP_312), frozenset()): DRIFT_WEIGHTS[1],
            (frozenset(), frozenset(GROUP_312), frozenset(GROUP_03)): DRIFT_WEIGHTS[2],
        }
        _, prob, _ = VERIFY.evaluate_combination(COMBO, results)
        self.assertEqual(prob, 1.0)

    def test_all_fail_is_exactly_zero(self):
        results = {
            wrong_key("A"): DRIFT_WEIGHTS[0],
            wrong_key("B"): DRIFT_WEIGHTS[1],
            wrong_key("C"): DRIFT_WEIGHTS[2],
        }
        _, prob, expected = VERIFY.evaluate_combination(COMBO, results)
        self.assertEqual(prob, 0.0)
        self.assertEqual(repr(prob), "0.0")
        self.assertTrue(VERIFY.is_stable_fail(prob))
        self.assertLess(expected, 5.0)

    def test_mixed_stays_inside_unit_interval(self):
        weights = (0.46316054017384956, 0.7433527108043209, 0.08491924945115048,
                   0.15885605044665674, 0.9931123564171669, 0.027548850708832506)
        results = {}
        for index, weight in enumerate(weights):
            if index % 2 == 0:
                results[correct_key(f"k{index}")] = weight
            else:
                results[wrong_key(f"L{index}")] = weight
        _, prob, _ = VERIFY.evaluate_combination(COMBO, results)
        self.assertGreater(prob, 0.0)
        self.assertLess(prob, 1.0)
        self.assertFalse(VERIFY.is_stable_pass(prob))
        self.assertFalse(VERIFY.is_stable_fail(prob))
        expected_ratio = sum(weights[0::2]) / sum(weights)
        self.assertAlmostEqual(prob, expected_ratio, places=12)

    def test_zero_total_returns_zero(self):
        _, prob, expected = VERIFY.evaluate_combination(COMBO, {})
        self.assertEqual((prob, expected), (0.0, 0.0))
        _, prob2, expected2 = VERIFY.evaluate_combination(COMBO, {correct_key(): 0.0})
        self.assertEqual((prob2, expected2), (0.0, 0.0))

    def test_zero_weight_branch_does_not_break_all_pass(self):
        results = {
            correct_key(): 0.25,
            (frozenset(GROUP_30), frozenset(GROUP_312), frozenset()): 0.75,
            wrong_key("Zero"): 0.0,
        }
        _, prob, _ = VERIFY.evaluate_combination(COMBO, results)
        self.assertEqual(prob, 1.0)

    def test_zero_weight_branch_does_not_break_all_fail(self):
        results = {
            wrong_key("A"): 0.25,
            wrong_key("B"): 0.75,
            correct_key(): 0.0,
        }
        _, prob, _ = VERIFY.evaluate_combination(COMBO, results)
        self.assertEqual(prob, 0.0)

    def test_all_pass_through_mask_results(self):
        results = SimulationResults()
        results.team_to_bit = {team: 1 << index for index, team in enumerate(TEAMS)}
        for row, weight in zip(MASK_ROWS, DRIFT_WEIGHTS):
            results[row] = weight
        _, prob, _ = VERIFY.evaluate_combination(COMBO, results)
        self.assertEqual(prob, 1.0)
        self.assertEqual(repr(prob), "1.0")

    def test_mask_and_text_branches_agree(self):
        mask_results = SimulationResults()
        mask_results.team_to_bit = {team: 1 << index for index, team in enumerate(TEAMS)}
        mask_results[FULL_MASK] = 0.5
        text_results = {correct_key(): 0.5}
        mask_prob = VERIFY.evaluate_combination(COMBO, mask_results)[1]
        text_prob = VERIFY.evaluate_combination(COMBO, text_results)[1]
        self.assertEqual(mask_prob, text_prob)
        self.assertEqual(mask_prob, 1.0)

    def test_mask_all_fail_is_exactly_zero(self):
        results = SimulationResults()
        results.team_to_bit = {team: 1 << index for index, team in enumerate(TEAMS)}
        results[(0, 0, 0)] = DRIFT_WEIGHTS[0]
        results[(1, 0, 0)] = DRIFT_WEIGHTS[1]
        results[(2, 0, 0)] = DRIFT_WEIGHTS[2]
        _, prob, _ = VERIFY.evaluate_combination(COMBO, results)
        self.assertEqual(prob, 0.0)

    def test_mask_requires_team_header(self):
        with self.assertRaises(ValueError):
            VERIFY.evaluate_combination(COMBO, {(0, 0, 0): 1.0})


class TestHelpers(unittest.TestCase):
    def test_clamp_probability(self):
        self.assertEqual(VERIFY.clamp_probability(1.0000000000000002), 1.0)
        self.assertEqual(VERIFY.clamp_probability(-1e-16), 0.0)
        self.assertEqual(VERIFY.clamp_probability(0.5), 0.5)
        self.assertNotEqual(VERIFY.clamp_probability(float("nan")), VERIFY.clamp_probability(float("nan")))

    def test_stable_pass_boundaries(self):
        cases = {
            1.0: True,
            1.0000000000000002: True,
            0.9999999999999999: True,
            0.999999999: True,
            0.999999: False,
            0.999: False,
            0.5: False,
            1e-9: False,
            0.0: False,
            1e-16: False,
            float("nan"): False,
            float("inf"): False,
            None: False,
            "not-a-number": False,
        }
        for value, expected in cases.items():
            with self.subTest(value=value):
                self.assertEqual(VERIFY.is_stable_pass(value), expected)

    def test_stable_fail_boundaries(self):
        cases = {
            0.0: True,
            1e-16: True,
            -0.0: True,
            -1e-16: True,
            1e-9: True,
            1e-7: False,
            0.001: False,
            0.5: False,
            0.9999999999999999: False,
            1.0000000000000002: False,
            float("nan"): False,
            float("inf"): False,
            None: False,
        }
        for value, expected in cases.items():
            with self.subTest(value=value):
                self.assertEqual(VERIFY.is_stable_fail(value), expected)

    def test_pass_and_fail_are_mutually_exclusive(self):
        for value in (0.0, 1.0, 0.5, 1e-16, 1.0000000000000002, 0.9999999999999999, float("nan")):
            with self.subTest(value=value):
                self.assertFalse(VERIFY.is_stable_pass(value) and VERIFY.is_stable_fail(value))


class TestToEmoji(unittest.TestCase):
    def test_to_emoji_matrix(self):
        cases = {
            1.0: "✅",
            1.0000000000000002: "✅",
            0.9999999999999999: "✅",
            0.0: "❌",
            1e-16: "❌",
            0.999: "❔",
            0.001: "❔",
            0.999999: "❔",
            float("nan"): "❔",
        }
        for value, expected in cases.items():
            with self.subTest(value=value):
                self.assertEqual(HW.to_emoji(value), expected)

    def test_to_emoji_handles_missing_value(self):
        self.assertEqual(HW.to_emoji(None), "❔")
        self.assertEqual(HW.to_emoji(float("nan")), "❔")

    def test_stage_result_flags_agrees_with_emoji(self):
        for value in (1.0, 1.0000000000000002, 0.9999999999999999, 0.0, 1e-16,
                      0.999, 0.001, float("nan")):
            with self.subTest(value=value):
                passed, failed = HW.stage_result_flags(value)
                emoji = HW.to_emoji(value)
                self.assertEqual(passed, emoji == "✅")
                self.assertEqual(failed, emoji == "❌")
                self.assertFalse(passed and failed)


class TestAllRankMedalLogic(unittest.TestCase):
    """复刻 ``allrank_function`` 的 right / wrong 计数与奖牌判定。"""

    STAGES = [f"2026-singapore-{x}" for x in
              ["stage1", "stage2", "stage3", "playoffs-quad", "playoffs-semi", "playoffs-final"]]

    def _medal(self, data):
        right = 0
        wrong = 0
        for stage in self.STAGES:
            passed, failed = HW.stage_result_flags(data.get(stage, float("nan")))
            if passed:
                right += 1
            elif failed:
                wrong += 1
        if right == 6:
            return "💎", right, wrong
        if right >= 3 and wrong != 0:
            return "🥇", right, wrong
        if wrong > 3:
            return "🥈", right, wrong
        return "❔", right, wrong

    def test_all_six_over_drift_values_award_diamond(self):
        data = {stage: 1.0000000000000002 for stage in self.STAGES}
        self.assertEqual(self._medal(data), ("💎", 6, 0))

    def test_all_six_under_drift_values_award_diamond(self):
        data = {stage: 0.9999999999999999 for stage in self.STAGES}
        self.assertEqual(self._medal(data), ("💎", 6, 0))

    def test_single_drifted_stage_counts_as_right(self):
        # 线上两位玩家就是这一形态：stage2 稳过却显示 ❔
        data = {self.STAGES[1]: 1.0000000000000002}
        medal, right, wrong = self._medal(data)
        self.assertEqual((right, wrong), (1, 0))
        self.assertEqual(medal, "❔")
        self.assertEqual(HW.to_emoji(data[self.STAGES[1]]), "✅")

    def test_all_fail_awards_silver(self):
        data = {stage: 0.0 for stage in self.STAGES}
        self.assertEqual(self._medal(data), ("🥈", 0, 6))

    def test_uncertain_values_stay_neutral(self):
        data = {stage: float("nan") for stage in self.STAGES}
        self.assertEqual(self._medal(data), ("❔", 0, 0))

    def test_missing_stage_is_neutral(self):
        self.assertEqual(self._medal({}), ("❔", 0, 0))


class TestParseSimulationResults(unittest.TestCase):
    """精度修复后仍能正确解析两种格式的模拟结果文件。"""

    def test_parse_mask_and_text_rows(self):
        path = TMPDIR / "sim.txt"
        path.write_text(
            "\n".join([
                "# teams: " + json.dumps(TEAMS),
                "m 3 ff 300: 0.0001/1",
                "3-0: Alpha,Bravo | 3-1/3-2: " + ",".join(GROUP_312) + " | 0-3: India,Juliett: 0.0002/1",
                "",
            ]),
            encoding="utf-8",
        )
        results, total = VERIFY.parse_simulation_results(str(path))
        self.assertAlmostEqual(total, 0.0003, places=15)
        self.assertIn((0x3, 0xFF, 0x300), results)
        self.assertIn((frozenset(GROUP_30), frozenset(GROUP_312), frozenset(GROUP_03)), results)

    def test_parsed_all_pass_is_exactly_one(self):
        path = TMPDIR / "sim_pass.txt"
        path.write_text(
            "\n".join(["# teams: " + json.dumps(TEAMS), *MASK_LINES, ""]),
            encoding="utf-8",
        )
        results, _ = VERIFY.parse_simulation_results(str(path))
        _, prob, _ = VERIFY.evaluate_combination(COMBO, results)
        self.assertEqual(prob, 1.0)
        self.assertEqual(repr(prob), "1.0")


if __name__ == "__main__":
    unittest.main()
