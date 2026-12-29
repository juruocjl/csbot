#!/usr/bin/env python3
"""AI 触发优先级与命令避让规则检查：不启动 NoneBot、不连网络与数据库。"""
from __future__ import annotations

import ast
import asyncio
from pathlib import Path
import sys
import types
import unittest

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
PLUGIN_PATH = REPO / "plugins" / "cs_ai" / "__init__.py"

BOT_ID = "10000"
BLOCKED_UID = "2864405242"
NORMAL_UID = "123456789"


class FakeRuntimeConfig:
    def __init__(self, value):
        self.value = value

    async def get(self, key):
        if isinstance(self.value, Exception):
            raise self.value
        if key != "cs_ai_blocked_users":
            raise AssertionError(f"unexpected config key: {key}")
        return self.value


def _config(command_start=("/",), memes_command_prefixes=None):
    return types.SimpleNamespace(
        command_start=command_start,
        memes_command_prefixes=memes_command_prefixes,
    )


def _load_helpers(blocked_value, config=None):
    tree = ast.parse(PLUGIN_PATH.read_text(encoding="utf-8"), filename=str(PLUGIN_PATH))
    wanted = (
        "_ai_command_prefixes",
        "_starts_with_command",
        "_is_blocked_user",
        "_explicitly_called",
    )
    nodes = [
        item
        for item in tree.body
        if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef))
        and item.name in wanted
    ]
    assert {node.name for node in nodes} == set(wanted)
    namespace = {
        "Bot": object,
        "GroupMessageEvent": object,
        "runtime_config": FakeRuntimeConfig(blocked_value),
        "logger": types.SimpleNamespace(warning=lambda *args, **kwargs: None),
        "get_driver": lambda: types.SimpleNamespace(
            config=config if config is not None else _config()
        ),
    }
    exec(
        compile(ast.Module(body=nodes, type_ignores=[]), str(PLUGIN_PATH), "exec"),
        namespace,
    )
    return namespace


def _seg(seg_type, **data):
    return types.SimpleNamespace(type=seg_type, data=data)


def _event(
    user_id,
    *,
    content="",
    at_bot=False,
    reply_to_bot=False,
    image_only=False,
):
    original = []
    message = []
    if at_bot:
        original.append(_seg("at", qq=BOT_ID))
    if image_only:
        original.append(_seg("image", file="synthetic.png"))
        message.append(_seg("image", file="synthetic.png"))
    if content:
        original.append(_seg("text", text=content))
        message.append(_seg("text", text=content))
    reply = None
    if reply_to_bot:
        reply = types.SimpleNamespace(
            sender=types.SimpleNamespace(user_id=BOT_ID)
        )
    return types.SimpleNamespace(
        user_id=user_id,
        original_message=original,
        message=message,
        reply=reply,
        get_plaintext=lambda: "" if image_only else content,
    )


def _bot():
    return types.SimpleNamespace(self_id=BOT_ID)


def _priority_and_block():
    tree = ast.parse(PLUGIN_PATH.read_text(encoding="utf-8"), filename=str(PLUGIN_PATH))
    assignment = next(
        node
        for node in tree.body
        if isinstance(node, ast.Assign)
        and any(
            isinstance(target, ast.Name) and target.id == "ai_called"
            for target in node.targets
        )
    )
    call = assignment.value
    assert isinstance(call, ast.Call)
    keywords = {item.arg: item.value for item in call.keywords}
    return ast.literal_eval(keywords["priority"]), ast.literal_eval(keywords["block"])


class PriorityRegistrationTest(unittest.TestCase):
    def test_ai_called_runs_after_memes_and_blocking_commands(self) -> None:
        priority, block = _priority_and_block()
        # nonebot_plugin_memes 表情包匹配器 priority=12；本仓 /帮助 为 20。
        self.assertGreater(priority, 12)
        self.assertGreater(priority, 20)
        self.assertTrue(block)

    def test_rule_uses_explicitly_called(self) -> None:
        tree = ast.parse(PLUGIN_PATH.read_text(encoding="utf-8"), filename=str(PLUGIN_PATH))
        assignment = next(
            node
            for node in tree.body
            if isinstance(node, ast.Assign)
            and any(
                isinstance(target, ast.Name) and target.id == "ai_called"
                for target in node.targets
            )
        )
        keywords = {item.arg: item.value for item in assignment.value.keywords}
        self.assertIsInstance(keywords["rule"], ast.Name)
        self.assertEqual(keywords["rule"].id, "_explicitly_called")


class CommandAvoidanceRuleTest(unittest.TestCase):
    def setUp(self) -> None:
        self.helpers = _load_helpers([])

    def _called(self, event, helpers=None):
        helpers = helpers or self.helpers
        return asyncio.run(helpers["_explicitly_called"](_bot(), event))

    def test_command_prefixed_messages_are_not_ai_calls(self) -> None:
        cases = [
            {"content": "/对称", "reply_to_bot": True},
            {"content": "/对称", "at_bot": True},
            {"content": "  /对称", "at_bot": True},
            {"content": "/帮助", "reply_to_bot": True},
            {"content": "/ai 你好", "at_bot": True},
        ]
        for kwargs in cases:
            with self.subTest(kwargs=kwargs):
                self.assertFalse(self._called(_event(NORMAL_UID, **kwargs)))

    def test_normal_ai_dialogue_still_triggers(self) -> None:
        cases = [
            {"content": "你好", "reply_to_bot": True},
            {"content": "你好", "at_bot": True},
            {"content": "1/2是多少", "at_bot": True},
            {"content": "https://example.com", "at_bot": True},
            {"image_only": True, "at_bot": True},
            {"content": "/", "reply_to_bot": True},
            {"content": "  /  ", "at_bot": True},
        ]
        for kwargs in cases:
            with self.subTest(kwargs=kwargs):
                self.assertTrue(self._called(_event(NORMAL_UID, **kwargs)))

    def test_plain_text_without_call_does_not_trigger(self) -> None:
        self.assertFalse(self._called(_event(NORMAL_UID, content="你好")))

    def test_blocked_user_and_bot_self_are_rejected(self) -> None:
        blocked_helpers = _load_helpers([BLOCKED_UID])
        self.assertFalse(
            self._called(
                _event(BLOCKED_UID, content="你好", at_bot=True, reply_to_bot=True),
                blocked_helpers,
            )
        )
        self.assertFalse(
            self._called(_event(BOT_ID, content="你好", reply_to_bot=True))
        )

    def test_command_prefix_uses_command_start_and_memes_override_union(self) -> None:
        helpers = _load_helpers(
            [],
            _config(command_start={"/"}, memes_command_prefixes=["!", "."]),
        )
        starts = helpers["_starts_with_command"]
        self.assertTrue(starts("!对称"))
        self.assertTrue(starts(".对称"))
        self.assertTrue(starts("/对称"))
        self.assertFalse(starts("/"))
        self.assertFalse(starts("你好"))
        self.assertFalse(
            self._called(_event(NORMAL_UID, content="!你好", at_bot=True), helpers)
        )

    def test_default_command_prefix_is_slash(self) -> None:
        helpers = _load_helpers([])
        self.assertEqual(helpers["_ai_command_prefixes"](), ("/",))


if __name__ == "__main__":
    unittest.main()
