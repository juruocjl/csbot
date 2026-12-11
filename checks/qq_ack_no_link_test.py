"""防风控回归：QQ 群发消息（ACK / 起手提示 / 日报提示 / 分享提示）不得带网站文本外链。

只做静态校验，避免启动 nonebot / 连接 QQ；运行时 ACK 断言在
`scripts/check_ai_image_reply.py` 中覆盖。
"""

import ast
from pathlib import Path
import unittest

ROOT = Path(__file__).parents[1]

# 会向 QQ 群发送文本的插件入口。
OUTBOUND_MODULES = [
    ROOT / "plugins" / "cs_ai" / "__init__.py",
    ROOT / "plugins" / "cs_report" / "__init__.py",
    ROOT / "plugins" / "birthday" / "__init__.py",
    ROOT / "plugins" / "cs_server" / "__init__.py",
]

# 曾经把网页会话链接拼进群消息的字面量，出现即回归。
FORBIDDEN_LITERALS = ("ai-chat", "记录在这里", "正在生成中：", "AI 记录：")

# 这三个插件不应再引用站点域名去拼群消息。
NO_DOMAIN_MODULES = [
    ROOT / "plugins" / "cs_ai" / "__init__.py",
    ROOT / "plugins" / "cs_report" / "__init__.py",
    ROOT / "plugins" / "birthday" / "__init__.py",
]


class QQOutboundNoLinkTest(unittest.TestCase):
    def test_outbound_sources_compile(self) -> None:
        for path in OUTBOUND_MODULES:
            compile(path.read_text(encoding="utf-8"), str(path), "exec")

    def test_no_chat_link_literals_in_outbound_modules(self) -> None:
        for path in OUTBOUND_MODULES:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                if not isinstance(node, ast.Constant) or not isinstance(node.value, str):
                    continue
                for literal in FORBIDDEN_LITERALS:
                    self.assertNotIn(
                        literal, node.value,
                        f"{path.name}:{node.lineno} 仍含外链字面量 {literal!r}",
                    )

    def test_ack_modules_do_not_use_site_domain(self) -> None:
        for path in NO_DOMAIN_MODULES:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.Attribute):
                    self.assertNotEqual(
                        node.attr, "cs_domain",
                        f"{path.name}:{node.lineno} 仍用站点域名拼消息",
                    )

    def test_page_share_does_not_append_link(self) -> None:
        path = ROOT / "plugins" / "cs_server" / "__init__.py"
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        send_page_image = next(
            node for node in ast.walk(tree)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            and node.name == "send_page_image"
        )
        source = ast.unparse(send_page_image)
        self.assertNotIn("cs_domain", source)
        self.assertNotIn("http", source)


if __name__ == "__main__":
    unittest.main()
