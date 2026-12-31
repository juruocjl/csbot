import importlib.util
from pathlib import Path
import unittest


MODULE_PATH = Path(__file__).parents[1] / "plugins" / "cs_ai" / "output_guard.py"
SPEC = importlib.util.spec_from_file_location("cs_ai_output_guard", MODULE_PATH)
assert SPEC and SPEC.loader
GUARD = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(GUARD)


class QQOutputGuardLogicTest(unittest.TestCase):
    def test_allow_preserves_original_draft(self):
        result = GUARD.parse_qq_guard_response(
            '{"decision":"allow","text":"被模型擅自修改","reason":"safe"}',
            "原始回答 [at:123456]",
        )
        self.assertEqual(result.decision, "allow")
        self.assertEqual(result.text, "原始回答 [at:123456]")

    def test_rewrite_uses_guarded_text(self):
        result = GUARD.parse_qq_guard_response(
            '{"decision":"rewrite","text":"已去除高风险推广和引流内容。","reason":"platform-risk-promotion"}',
            "草稿",
        )
        self.assertEqual(result.decision, "rewrite")
        self.assertEqual(result.text, "已去除高风险推广和引流内容。")

    def test_block_uses_fixed_message(self):
        result = GUARD.parse_qq_guard_response(
            '{"decision":"block","text":"不得泄露的内容","reason":"unsafe"}',
            "草稿",
        )
        self.assertEqual(result.decision, "block")
        self.assertEqual(result.text, GUARD.QQ_GUARD_BLOCKED_TEXT)

    def test_fenced_json_is_tolerated(self):
        result = GUARD.parse_qq_guard_response(
            '```json\n{"decision":"allow","text":"","reason":"safe"}\n```',
            "正常内容",
        )
        self.assertEqual(result.text, "正常内容")

    def test_invalid_response_fails(self):
        with self.assertRaises(ValueError):
            GUARD.parse_qq_guard_response("可以发送", "草稿")

    def test_plain_text_normalization_preserves_slashes(self):
        draft = "## 符号区别\n- `／` 是全角\n- `/` 是半角\n1. 参考 [说明](https://example.com)"
        result = GUARD.normalize_qq_plain_text(draft)
        self.assertEqual(
            result,
            "符号区别\n• ／ 是全角\n• / 是半角\n1、参考 说明",
        )

    def test_guard_tool_requires_structured_decision(self):
        parameters = GUARD.QQ_OUTPUT_GUARD_TOOL["function"]["parameters"]
        self.assertEqual(
            parameters["properties"]["decision"]["enum"],
            ["allow", "rewrite", "block"],
        )
        self.assertEqual(parameters["required"], ["decision", "text", "reason"])

    def test_emphasis_markers_are_stripped_safely(self):
        draft = "**结论**：__明天__ 有 ~~比赛~~，结果见 [at:123456]"
        self.assertEqual(
            GUARD.normalize_qq_plain_text(draft),
            "结论：明天 有 比赛，结果见 [at:123456]",
        )

    def test_identifiers_and_math_survive_normalization(self):
        draft = "`__init__` 和 snake_case_name，算式 2 * 3 * 4 不动"
        self.assertEqual(
            GUARD.normalize_qq_plain_text(draft),
            "__init__ 和 snake_case_name，算式 2 * 3 * 4 不动",
        )

    def test_markdown_pipe_table_becomes_plain_sentences(self):
        draft = "| 地图 | 胜率 |\n|---|---|\n| 荒漠迷城 | 62% |\n| 炼狱小镇 | 55% |"
        self.assertEqual(
            GUARD.normalize_qq_plain_text(draft),
            "地图：荒漠迷城；胜率：62%\n地图：炼狱小镇；胜率：55%",
        )

    def test_alignment_separator_is_removed(self):
        draft = "| 项目 | 数值 |\n|:---|---:|\n| 击杀 | 20 |"
        self.assertEqual(GUARD.normalize_qq_plain_text(draft), "项目：击杀；数值：20")

    def test_empty_cells_are_skipped(self):
        draft = "| 项目 | 数值 |\n|---|---|\n| A | 1 |\n|  | 2 |"
        self.assertEqual(
            GUARD.normalize_qq_plain_text(draft),
            "项目：A；数值：1\n数值：2",
        )

    def test_mismatched_columns_join_non_empty_cells(self):
        draft = "| a | b |\n|---|---|\n| 1 |"
        self.assertEqual(GUARD.normalize_qq_plain_text(draft), "1")

    def test_header_only_table_joins_with_slash(self):
        draft = "| 只有表头 | 第二列 |\n|---|---|"
        self.assertEqual(GUARD.normalize_qq_plain_text(draft), "只有表头 / 第二列")

    def test_plain_single_line_pipes_are_untouched(self):
        for draft in ("A | B", "命令行: ls | grep x", "2 * 3 * 4"):
            with self.subTest(draft=draft):
                self.assertEqual(GUARD.normalize_qq_plain_text(draft), draft)

    def test_guard_prompt_names_reply_marker(self):
        self.assertIn("[reply:消息ID]", GUARD.QQ_OUTPUT_GUARD_PROMPT)
        self.assertIn("[at:QQ号]", GUARD.QQ_OUTPUT_GUARD_PROMPT)

    def test_internal_reply_and_at_markers_survive_link_cleanup(self):
        for draft in (
            "[reply:643100]",
            "[reply:643100](测试)",
            "[at:2864405242](wyll)",
        ):
            with self.subTest(draft=draft):
                self.assertEqual(GUARD.normalize_qq_plain_text(draft), draft)
        # Markdown links that are not internal markers still lose their syntax.
        self.assertEqual(GUARD.normalize_qq_plain_text("参考 [说明](https://example.com)"), "参考 说明")


if __name__ == "__main__":
    unittest.main()
