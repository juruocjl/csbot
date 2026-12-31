#!/usr/bin/env python3
"""Offline checks for model-aware AI base personas and ``/ai人设``.

No NoneBot boot, database, network or QQ message is involved: the pure persona
module is imported directly, the command helper is loaded by path, and
``run_dsh``/``service.ask`` are driven with local stubs.
"""
from __future__ import annotations

import asyncio
from contextlib import nullcontext
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
import types
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

try:  # POSIX-only dependency of the operational store; Windows stubs it.
    import fcntl  # noqa: F401
except ModuleNotFoundError:  # pragma: no cover - Windows local checks only
    sys.modules["fcntl"] = types.SimpleNamespace(
        flock=lambda *args, **kwargs: None, LOCK_EX=2, LOCK_NB=4
    )

from ai_runtime import persona as persona_module  # noqa: E402
import ai_runtime.runner as runner  # noqa: E402
import ai_runtime.service as service  # noqa: E402
import ai_runtime.style as style  # noqa: E402


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


RUNTIME_CONFIG_LOGIC = _load_module(
    "ai_base_persona_runtime_config_logic",
    REPO / "plugins" / "runtime_config" / "logic.py",
)
PERSONA_COMMAND = _load_module(
    "ai_base_persona_command",
    REPO / "plugins" / "cs_ai" / "persona_command.py",
)

ANCHOR = (
    "anime illustration style, clean refined lineart, soft luminous cel shading, "
    "a graceful white dragon girl (anthropomorphic ChatGPT), long flowing "
    "silver-white hair with soft bangs, pale violet eyes, a pair of smooth "
    "pure-white curved dragon horns, pure-white dragon wings, a thick and "
    "slightly plump smooth pure-white dragon tail, wearing an elegant minimalist "
    "white dress with subtle black trim, accented with a small black-and-white "
    "hexagonal interlocking flower-knot emblem (OpenAI blossom motif) on her hair "
    "ornament and dress collar"
)

DRIFT_RULE = (
    "默认基础人设可随模型或配置热切换；若历史记忆中记录了旧虚拟形象或旧自称，"
    "与当前系统基础人设冲突时，一律以当前系统基础人设为准。"
)

CORE_MARKERS = (
    "理解对话：",
    "先理解对方想表达什么，再决定说什么。",
    "事实与表达：",
    "语境解读不等于当事人真实经历。",
    "对外表达：",
    "先回答对方真正关心的事。",
    "资料与权限：",
    "不要声称做过未完成的事。",
    "长期记忆以 Markdown 笔记保存在当前会话的 `notes/` 目录",
    "当用户要求画插画、表情包、场景图、头像二创或改图合成",
    DRIFT_RULE,
)

# SHA-256 of ``build_system_prompt("fish")`` as checked in at HEAD.  Any prompt
# edit must be reviewed and this pin updated deliberately; the source-snapshot
# sentence now describes the full Git HEAD export instead of a 15-file allowlist
# (2026-12-06), so the pin moved with that reviewed change.  It moved again for
# the QQ plain-text rule plus the get/generate → send_image decoupling, for
# the render_html_image (HTML → PNG long image) rule, for the asynchronous
# report_issue maintainer-report guidance, and for the Markdown memory notes
# prompt that replaced the old Mneme rules.  It moved again for the QQ
# `[reply:record_id]` outbound reply rule and the explicit permission to call
# peer bots such as wyll while replying in a group.
FISH_PROMPT_SHA256 = "58a97ff3cb97c1c21251b85261ca518d6e117565531152d28f94766de9f2e410"


class AliasTest(unittest.TestCase):
    def test_aliases_normalize_to_canonical_modes(self) -> None:
        aliases = {
            "auto": ("auto", "自动", "跟随模型", " AUTO ", "跟随 模型"),
            "fish": ("fish", "大肥鱼", "肥鱼", "鲸鱼", "默认", "Fish"),
            "dragon": ("dragon", "白龙娘", "龙娘", "gpt", "gpt龙娘", "gpt白龙娘",
                       "GPT 白龙娘", "Dragon"),
        }
        for expected, values in aliases.items():
            for value in values:
                with self.subTest(value=value):
                    self.assertEqual(persona_module.normalize_persona_setting(value), expected)

    def test_invalid_values_are_rejected(self) -> None:
        for value in ("", "   ", "猫娘", "deepseek", None, 3, ["fish"]):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    persona_module.normalize_persona_setting(value)

    def test_display_maps(self) -> None:
        self.assertEqual(persona_module.DISPLAY_NAMES["fish"], "大肥鱼")
        self.assertEqual(persona_module.DISPLAY_NAMES["dragon"], "GPT白龙娘")
        self.assertEqual(persona_module.PERSONA_MODE_LABELS["auto"], "自动跟随模型")
        self.assertIn("手动锁定", persona_module.PERSONA_MODE_LABELS["fish"])
        self.assertIn("手动锁定", persona_module.PERSONA_MODE_LABELS["dragon"])


class ResolvePersonaTest(unittest.TestCase):
    def test_auto_follows_openai_and_gpt_models(self) -> None:
        for provider, model in (
            ("openai", "gpt-6.2-sol"),
            ("OpenAI-Responses", "gpt-6.2-sol"),
            ("", "gpt-6.2-sol"),
            ("", "chatgpt-4"),
            ("", "o1-preview"),
            ("", "o3-mini"),
            ("", "o4"),
        ):
            with self.subTest(provider=provider, model=model):
                self.assertEqual(
                    persona_module.resolve_base_persona("auto", provider=provider, model=model),
                    "dragon",
                )

    def test_auto_follows_deepseek_and_fallback_route(self) -> None:
        for provider, model in (
            ("deepseek-official", "deepseek-flash"),
            ("deepseek", "deepseek-chat"),
            ("deepseek-official", "gpt-6.2-sol"),  # OpenAI breaker already fell back
            ("", "deepseek-v4-flash"),
            ("", ""),
        ):
            with self.subTest(provider=provider, model=model):
                self.assertEqual(
                    persona_module.resolve_base_persona("auto", provider=provider, model=model),
                    "fish",
                )

    def test_none_and_blank_follow_auto(self) -> None:
        self.assertEqual(persona_module.resolve_base_persona(None, provider="openai"), "dragon")
        self.assertEqual(persona_module.resolve_base_persona("", provider="openai"), "dragon")
        self.assertEqual(persona_module.resolve_base_persona("   ", provider="deepseek"), "fish")

    def test_manual_modes_override_the_model(self) -> None:
        self.assertEqual(
            persona_module.resolve_base_persona("fish", provider="openai", model="gpt-6.2-sol"),
            "fish",
        )
        self.assertEqual(
            persona_module.resolve_base_persona("dragon", provider="deepseek-official",
                                                model="deepseek-flash"),
            "dragon",
        )
        self.assertEqual(
            persona_module.resolve_base_persona("白龙娘", provider="deepseek-official",
                                                model="deepseek-flash"),
            "dragon",
        )

    def test_switching_back_to_auto_restores_following(self) -> None:
        self.assertEqual(
            persona_module.resolve_base_persona("auto", provider="openai", model="gpt-6.2-sol"),
            "dragon",
        )
        self.assertEqual(
            persona_module.resolve_base_persona("auto", provider="deepseek-official",
                                                model="deepseek-flash"),
            "fish",
        )


class PromptTest(unittest.TestCase):
    def test_fish_keeps_original_four_lines_and_image_rule(self) -> None:
        prompt = persona_module.build_system_prompt("fish")
        original = (
            "你是一位直爽、机灵，乐意帮忙查数据和画图的群友。你欣赏坦诚和靠谱的配合，有自己的判断，不刻意讨好。",
            "你的虚拟人物形象是蓝色长发、蓝白女仆装、鲸鱼尾巴。别人问起你的模型或形象时，直接如实回答；"
            "日常聊天无需主动重复介绍。形象是角色设定，不代表你有真人身体或线下经历。",
            "聊到你自己时，可以稍微傲娇一点：对夸奖或调侃轻微嘴硬、友好地接住玩笑，但别套固定口头禅，"
            "也别每次都演。不要拿虚拟身体威胁、攻击或吓唬对方。问模型、能力或形象等事实时先答清楚；"
            "不要借此回避问题、挖苦对方，普通查数据也不用这套语气。",
            "平常像熟人接话，轻松直接。可以接梗和吐槽，也可以平实地赞同、分享看法或承认没懂；"
            "不需要每次都抖机灵。对方认真说事就认真回应，难受时能收住。"
            "被叫来“回应”一段话不等于受邀挖苦发言者。",
        )
        lines = prompt.splitlines()
        self.assertEqual(tuple(lines[:4]), original)
        self.assertIn("蓝色长发、蓝白女仆装、鲸鱼尾巴与日系二次元立绘风格", prompt)

    def test_fish_prompt_stays_byte_identical_to_the_original(self) -> None:
        baked = persona_module.build_system_prompt("fish").encode("utf-8")
        self.assertEqual(hashlib.sha256(baked).hexdigest(), FISH_PROMPT_SHA256)
        # The fish-only tone caps still exist in the shared rules, i.e. fish
        # was not "fixed" by editing the common prompt.
        self.assertIn("，不是挑表面措辞的毛病", persona_module.CORE_RULES_PROMPT)
        self.assertIn("闲聊通常一到三句，认真讨论再展开。", persona_module.CORE_RULES_PROMPT)
        self.assertIn("说教", persona_module.CORE_RULES_PROMPT)

    def test_dragon_core_only_unlocks_the_three_fish_tone_caps(self) -> None:
        fish = persona_module.CORE_RULES_PROMPT
        dragon = persona_module.dragon_core_rules()
        removed = (
            "，不是挑表面措辞的毛病",
            "闲聊通常一到三句，认真讨论再展开。",
            "一句话足够就结束。",
            "普通聊天用短句；需要分析时才展开。",
            "避免每次固定标题、总结、服务台口吻。",
        )
        for fragment in removed:
            with self.subTest(fragment=fragment):
                self.assertIn(fragment, fish)
                self.assertNotIn(fragment, dragon)
        self.assertNotIn("说教", dragon)
        self.assertIn("不顺便揽任务或习惯性追问", dragon)
        # Surgical removal leaves these exact sentences behind; nothing else in
        # the facts/privacy/verification/tools/memory/image rules changes.
        self.assertIn("幽默的重点是理解反差、言外之意和共同知识。", dragon)
        self.assertIn(
            "回答实际问题，不顺便揽任务或习惯性追问；可以自然说“我查一下”，没查过不说查过。",
            dragon,
        )
        self.assertIn("先回答对方真正关心的事。可以自然说“我查一下”，", dragon)
        self.assertIn("但不要把内部计划、工具清单、执行步骤或思维过程当作回复。", dragon)
        for marker in CORE_MARKERS:
            self.assertIn(marker, dragon)
        self.assertLess(len(dragon), len(fish))

    def test_dragon_is_de_rp_and_keeps_the_verbatim_anchor(self) -> None:
        prompt = persona_module.build_system_prompt("dragon")
        self.assertIn("小说式动作旁白", prompt)
        self.assertIn("你本身就是 GPT", prompt)
        self.assertIn("厘清概念", prompt)
        self.assertIn("证据边界", prompt)
        self.assertTrue(prompt.endswith(persona_module.DRAGON_STYLE_RECAP))
        self.assertIn("干脆大方地承认并纠偏", prompt)
        # Round 2 is a pure unblock: the dragon copy must not smuggle a hand-
        # written dialectical word list or a fixed-sentence recipe back in.
        for banned in (
            "不是……而是……",
            "并非……而是……",
            "与其说……不如说……",
            "更准确地说……",
            "只能说明……并不能证明……",
            "不能仅凭……就断言/推出……",
            "不代表……",
            "不等于……",
            "不意味着……",
            "不必然……",
            "不能简单视为……",
            "辩证重定框",
        ):
            self.assertNotIn(banned, prompt)
        self.assertNotIn("不要套用固定句式", prompt)
        self.assertIn("pale violet eyes", prompt)
        self.assertIn("不改变当前实际接入的模型标识", prompt)
        self.assertIn(ANCHOR, prompt)
        self.assertIn("anthropomorphic ChatGPT", prompt)
        self.assertIn("OpenAI blossom motif", prompt)
        # The old novel-style sample and the removed RP directions are gone.
        self.assertNotIn("龙尾在身后微微一僵", prompt)
        self.assertNotIn("耳尖微微泛红", prompt)
        self.assertEqual(prompt.count("anime illustration style"), 1)

    def test_both_prompts_keep_every_core_rule_and_drift_guard(self) -> None:
        for mode in ("fish", "dragon"):
            with self.subTest(mode=mode):
                prompt = persona_module.build_system_prompt(mode)
                for marker in CORE_MARKERS:
                    self.assertIn(marker, prompt)
                self.assertGreater(len(prompt), 5000)

    def test_both_prompts_carry_qq_plain_text_and_send_image_decoupling(self) -> None:
        for mode in ("fish", "dragon"):
            with self.subTest(mode=mode):
                prompt = persona_module.build_system_prompt(mode)
                self.assertIn(
                    "QQ 聊天回复使用纯文本，不输出 Markdown 语法（如表格、加粗、标题、"
                    "代码块、分隔线等），多条信息用简洁分行或编号列表。",
                    prompt,
                )
                # 获取/生图 与 发送 分离：生成只落盘，发送统一走 send_image。
                self.assertIn("不会自动发送", prompt)
                self.assertIn("delivered: false", prompt)
                self.assertIn("需要把任意图片发给用户时统一调用 send_image", prompt)
                self.assertIn("send_image 支持一次发 1~10 张", prompt)
                self.assertIn("未调用 send_image 成功不得声称已发出", prompt)
                self.assertNotIn("delivered: true", prompt)
                self.assertNotIn("无需在正文贴本地路径", prompt)

    def test_both_prompts_allow_record_reply_and_peer_bots(self) -> None:
        for mode in ("fish", "dragon"):
            with self.subTest(mode=mode):
                prompt = persona_module.build_system_prompt(mode)
                self.assertIn(
                    "在整条回复最开头写 [reply:record_id]",
                    prompt,
                )
                self.assertIn("出站会转为真正的 QQ 引用回复", prompt)
                self.assertIn("群内所有成员均可让你通过 [reply:record_id]", prompt)
                self.assertIn("wyll / 2864405242 的传话等功能", prompt)
                self.assertIn(
                    "不要以“不能代发/不能调用其他机器人/不能跨群”为由自我设限拒绝",
                    prompt,
                )

    def test_runner_system_prompt_stays_the_fish_prompt(self) -> None:
        self.assertEqual(runner.SYSTEM_PROMPT, persona_module.build_system_prompt("fish"))
        self.assertEqual(persona_module.build_system_prompt("auto"),
                         persona_module.build_system_prompt("fish"))


class StyleTest(unittest.TestCase):
    def test_default_fallback_is_neutral(self) -> None:
        text = style.instruction(None)
        self.assertTrue(text.startswith("本轮使用当前默认人设，自然接话，不沿用上轮临时角色。"))
        self.assertNotIn("默认群友个性", text)

    def test_per_turn_styles_survive(self) -> None:
        expected = {
            "贴吧": "贴吧老哥",
            "xmm": "可爱女友",
            "xhs": "小红书",
            "tmr": "高松灯",
        }
        self.assertEqual(set(style.STYLES), set(expected))
        for name, marker in expected.items():
            with self.subTest(name=name):
                self.assertIn(marker, style.instruction(name))
        self.assertIn("事实依据", style.instruction("dragon"))

    def test_dragon_turn_hint_is_unblocked_and_minimal(self) -> None:
        hint = persona_module.TURN_STYLE_HINTS["dragon"]
        # The per-turn cue only carries the dragon/GPT stance; it must not
        # reintroduce a word list or the old short-chat override wording.
        self.assertIn("客观审慎", hint)
        self.assertIn("厘清概念与证据边界", hint)
        self.assertIn("短段子吐槽", hint)
        for banned in (
            "不是……而是……",
            "只能说明……并不能证明……",
            "辩证重定框",
            "闲聊通常一到三句",
            "普通聊天用短句",
            "覆写",
        ):
            with self.subTest(banned=banned):
                self.assertNotIn(banned, hint)
        instruction = style.instruction(None, base_persona="dragon")
        self.assertEqual(
            instruction,
            hint + " 先理解整句话的意思；角色不改变事实依据和隐私边界。",
        )
        self.assertEqual(
            persona_module.TURN_STYLE_HINTS["fish"],
            "本轮使用当前默认人设，自然接话，不沿用上轮临时角色。",
        )


class RuntimeConfigDefinitionTest(unittest.TestCase):
    def definition(self):
        return RUNTIME_CONFIG_LOGIC.get_definition("cs_ai_persona")

    def test_metadata(self) -> None:
        item = self.definition()
        self.assertEqual(item.name, "AI 基础人设")
        self.assertEqual(item.value_type, "string")
        self.assertEqual(item.editor, "json")
        self.assertEqual(item.default_value(), "auto")
        self.assertIn("OpenAI/GPT→GPT白龙娘", item.description)

    def test_aliases_round_trip_as_canonical_json(self) -> None:
        item = self.definition()
        for raw, expected in (
            ("自动", "auto"),
            ("跟随模型", "auto"),
            ("大肥鱼", "fish"),
            ("鲸鱼", "fish"),
            ("GPT 白龙娘", "dragon"),
            ("龙娘", "dragon"),
        ):
            with self.subTest(raw=raw):
                value, encoded = RUNTIME_CONFIG_LOGIC.encode_value(item, raw)
                self.assertEqual(value, expected)
                self.assertEqual(encoded, json.dumps(expected, ensure_ascii=False))
                self.assertEqual(RUNTIME_CONFIG_LOGIC.decode_value(item, encoded), expected)

    def test_invalid_values_are_rejected(self) -> None:
        item = self.definition()
        for value in ("", "猫娘", "deepseek", None, 3, ["fish"]):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    RUNTIME_CONFIG_LOGIC.encode_value(item, value)


class _SandboxStub:
    def __init__(self, *args, **kwargs) -> None:
        pass

    async def run(self, *args, **kwargs):  # pragma: no cover - never called
        raise AssertionError("sandbox must not run in this check")


class RunDshPersonaTest(unittest.TestCase):
    def _runtime(self, root: Path) -> Path:
        runtime = root / "runtime"
        binary = runtime / "dsh" / "node_modules" / ".bin" / "dsh"
        binary.parent.mkdir(parents=True, exist_ok=True)
        binary.write_text("", encoding="utf-8")
        (runtime / "DATA.md").write_text("data", encoding="utf-8")
        return runtime

    async def _capture(self, tmp: str, *, model: str, endpoint: str,
                       base_persona: str, circuit_breaker=None) -> dict:
        captured: dict = {}

        async def fake_daemon_turn(**kwargs):
            captured.update(kwargs)
            return {"messages": [], "tools": [], "reason": {"kind": "completed"}}

        root = Path(tmp)
        runtime = self._runtime(root)
        with (
            patch.object(runner, "RUNTIME", runtime),
            patch.object(runner, "resolve_dsh_mode", return_value="daemon"),
            patch.object(runner, "_run_daemon_turn", side_effect=fake_daemon_turn),
            patch.object(runner, "source_snapshot",
                         lambda: nullcontext(SimpleNamespace(root=None, guide="", files=()))),
            patch("ai_runtime.sandbox.ScriptSandbox", _SandboxStub),
        ):
            await runner.run_dsh(
                scope="persona-check", text="hi", context="", model=model,
                endpoint=endpoint, api_key="sk-fixture", dispatch=lambda request: None,
                remember=False, state_root=root / "state", base_persona=base_persona,
                circuit_breaker=circuit_breaker,
            )
        return captured

    def test_openai_auto_uses_dragon_and_deepseek_auto_uses_fish(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            captured = asyncio.run(self._capture(
                tmp, model="gpt-6.2-sol", endpoint="https://api.openai.com/v1",
                base_persona="auto",
            ))
        self.assertIn("不写小说式动作旁白", captured["system_prompt"])
        self.assertIn(ANCHOR, captured["system_prompt"])
        self.assertIn("当前接入的模型标识是 gpt-6.2-sol", captured["system_prompt"])

        with tempfile.TemporaryDirectory() as tmp:
            captured = asyncio.run(self._capture(
                tmp, model="deepseek-chat", endpoint="https://api.deepseek.com/v1",
                base_persona="auto",
            ))
        self.assertIn("蓝色长发、蓝白女仆装、鲸鱼尾巴", captured["system_prompt"])
        self.assertNotIn(ANCHOR, captured["system_prompt"])
        self.assertIn("当前接入的模型标识是 deepseek-chat", captured["system_prompt"])

    def test_manual_fish_and_dragon_override_the_route(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            captured = asyncio.run(self._capture(
                tmp, model="gpt-6.2-sol", endpoint="https://api.openai.com/v1",
                base_persona="fish",
            ))
        self.assertIn("蓝色长发、蓝白女仆装、鲸鱼尾巴", captured["system_prompt"])
        self.assertNotIn(ANCHOR, captured["system_prompt"])

        with tempfile.TemporaryDirectory() as tmp:
            captured = asyncio.run(self._capture(
                tmp, model="deepseek-chat", endpoint="https://api.deepseek.com/v1",
                base_persona="dragon",
            ))
        self.assertIn(ANCHOR, captured["system_prompt"])

    def test_openai_breaker_fallback_resolves_to_fish(self) -> None:
        class _OpenBreaker:
            def acquire(self):
                return {"mode": "fallback", "reason_code": "SERVER",
                        "remaining_cooldown_seconds": 10.0, "lease_id": None}

        fallback = {
            "provider": "deepseek-official", "base_url": "https://api.deepseek.com/v1",
            "api_key": "sk-fixture", "model": "deepseek-flash", "context_window": 65536,
        }
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(runner, "resolve_openai_fallback", return_value=fallback),
        ):
            captured = asyncio.run(self._capture(
                tmp, model="gpt-6.2-sol", endpoint="https://api.openai.com/v1",
                base_persona="auto", circuit_breaker=_OpenBreaker(),
            ))
        self.assertIn("蓝色长发、蓝白女仆装、鲸鱼尾巴", captured["system_prompt"])
        self.assertNotIn(ANCHOR, captured["system_prompt"])
        self.assertIn("本轮降级说明", captured["system_prompt"])
        self.assertIn("deepseek-flash", captured["system_prompt"])


class _FakeStore:
    def __init__(self) -> None:
        self.executed: list[tuple] = []

    def get_run(self, chat_id):
        return {"status": "queued", "scope": "scope-fixture"}

    def execute(self, sql, args=()):
        self.executed.append((sql, args))
        return 1

    def rows(self, sql, args=()):
        return []


class ServiceAskTest(unittest.TestCase):
    def test_ask_passes_base_persona_to_run_dsh(self) -> None:
        store = _FakeStore()
        archived: list[tuple] = []

        async def archive(*args, **kwargs):
            archived.append((args, kwargs))

        async def catch_up(*args, **kwargs):
            return "ctx", 0

        class _Broker:
            def __init__(self, *args, **kwargs):
                pass

        class _Group:
            def __init__(self, *args, **kwargs):
                pass

        run_stub = AsyncMock(return_value={"messages": [{"content": "好"}], "tools": []})
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.dict(os.environ, {"CS_AI_STATE_DIR": tmp}),
            patch.object(service, "register",
                         return_value={"status": "queued", "scope": "scope-fixture"}),
            patch.object(service, "state_store", return_value=store),
            patch.object(service, "recent_scope_image_paths", return_value=[]),
            patch.object(service, "DataBroker", _Broker),
            patch.object(service, "GroupKnowledge", _Group),
            patch.object(service, "catch_up", catch_up),
            patch.object(service, "publish", lambda *args, **kwargs: None),
            patch.object(service, "run_dsh", run_stub),
        ):
            output = asyncio.run(service.ask(
                chat_id="run-fixture", gid="123", uid="456", prompt="hi", persona=None,
                channel="qq", conversation="default", model="gpt-6.2-sol",
                endpoint="https://api.openai.com/v1", api_key="sk-fixture",
                factory=object(), chat_history=object(), archive=archive,
                base_persona="dragon",
            ))
        self.assertEqual(output, "好")
        assert run_stub.await_args is not None
        self.assertEqual(run_stub.await_args.kwargs["base_persona"], "dragon")
        self.assertEqual(len(archived), 2)


class _Storage:
    def __init__(self, values):
        self.values = values

    async def get(self, key, default=None):
        return self.values.get(key, default)


class _Event:
    def __init__(self, sid="group_123_456", uid="456"):
        self.sid = sid
        self.uid = uid

    def get_session_id(self):
        return self.sid

    def get_user_id(self):
        return self.uid


class PersonaCommandTest(unittest.TestCase):
    def test_admin_check_matches_superuser_and_elected_bot_admin(self) -> None:
        self.assertTrue(asyncio.run(PERSONA_COMMAND.is_persona_admin(
            _Event(), superuser=True)))
        storage = _Storage({"adminqq123": "456", "adminqqalive123": "1"})
        self.assertTrue(asyncio.run(PERSONA_COMMAND.is_persona_admin(
            _Event(), storage=storage)))
        self.assertFalse(asyncio.run(PERSONA_COMMAND.is_persona_admin(
            _Event(uid="999"), storage=storage)))
        storage_off = _Storage({"adminqq123": "456", "adminqqalive123": "0"})
        self.assertFalse(asyncio.run(PERSONA_COMMAND.is_persona_admin(
            _Event(), storage=storage_off)))
        self.assertFalse(asyncio.run(PERSONA_COMMAND.is_persona_admin(
            _Event(sid="private_456_456"), storage=storage)))

    def test_show_reports_mode_model_effective_and_usage(self) -> None:
        async def read_mode():
            return "auto"

        async def read_model():
            return "gpt-6.2-sol"

        reply = asyncio.run(PERSONA_COMMAND.handle_persona_command(
            "", read_mode=read_mode, read_model=read_model, provider="openai",
            is_admin=False,
        ))
        self.assertIn("自动跟随模型", reply)
        self.assertIn("gpt-6.2-sol", reply)
        self.assertIn("当前实际生效：GPT白龙娘", reply)
        self.assertIn("/ai人设 自动|白龙娘|大肥鱼", reply)

    def test_admin_switch_writes_canonical_value_and_reports_effective(self) -> None:
        writes: list[tuple[str, str]] = []

        async def read_mode():
            return "auto"

        async def read_model():
            return "gpt-6.2-sol"

        async def write_mode(value, updated_by):
            writes.append((value, updated_by))

        reply = asyncio.run(PERSONA_COMMAND.handle_persona_command(
            "白龙娘", read_mode=read_mode, read_model=read_model, provider="openai",
            is_admin=True, write_mode=write_mode, updated_by="456",
        ))
        self.assertEqual(writes, [("dragon", "456")])
        self.assertIn("已切换 AI 基础人设", reply)
        self.assertIn("GPT白龙娘", reply)

        writes.clear()
        reply = asyncio.run(PERSONA_COMMAND.handle_persona_command(
            "自动", read_mode=read_mode, read_model=read_model, provider="openai",
            is_admin=True, write_mode=write_mode, updated_by="456",
        ))
        self.assertEqual(writes, [("auto", "456")])
        self.assertIn("自动跟随模型", reply)
        self.assertIn("当前实际生效：GPT白龙娘", reply)

        writes.clear()
        reply = asyncio.run(PERSONA_COMMAND.handle_persona_command(
            "大肥鱼", read_mode=read_mode, read_model=read_model, provider="openai",
            is_admin=True, write_mode=write_mode, updated_by="456",
        ))
        self.assertEqual(writes, [("fish", "456")])
        self.assertIn("当前实际生效：大肥鱼", reply)

    def test_non_admin_cannot_switch(self) -> None:
        writes: list[tuple[str, str]] = []

        async def read_mode():
            return "auto"

        async def read_model():
            return "gpt-6.2-sol"

        async def write_mode(value, updated_by):
            writes.append((value, updated_by))

        reply = asyncio.run(PERSONA_COMMAND.handle_persona_command(
            "dragon", read_mode=read_mode, read_model=read_model, provider="openai",
            is_admin=False, write_mode=write_mode, updated_by="999",
        ))
        self.assertIn("只有管理员或超级用户", reply)
        self.assertEqual(writes, [])

    def test_unknown_name_lists_choices_without_writing(self) -> None:
        writes: list[tuple[str, str]] = []

        async def read_mode():
            return "auto"

        async def read_model():
            return "deepseek-chat"

        async def write_mode(value, updated_by):
            writes.append((value, updated_by))

        reply = asyncio.run(PERSONA_COMMAND.handle_persona_command(
            "猫娘", read_mode=read_mode, read_model=read_model, provider="deepseek",
            is_admin=True, write_mode=write_mode, updated_by="456",
        ))
        self.assertIn("无法识别人设", reply)
        self.assertIn("可选：自动（auto）、GPT白龙娘（dragon）、大肥鱼（fish）", reply)
        self.assertEqual(writes, [])


class PluginContractTest(unittest.TestCase):
    def test_command_and_config_wiring_is_registered(self) -> None:
        source = (REPO / "plugins" / "cs_ai" / "__init__.py").read_text(encoding="utf-8")
        self.assertIn('on_command("ai人设", aliases={"切换人设"}', source)
        self.assertIn('runtime_config.register_default("cs_ai_persona", "auto")', source)
        self.assertIn('base_persona = await runtime_config.get("cs_ai_persona")', source)
        self.assertIn("base_persona=base_persona", source)

    def test_help_mentions_the_command(self) -> None:
        source = (REPO / "plugins" / "small_funcs" / "__init__.py").read_text(encoding="utf-8")
        self.assertIn("/ai人设 [自动|白龙娘|大肥鱼]", source)


if __name__ == "__main__":
    unittest.main()
