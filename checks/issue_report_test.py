"""Offline checks for the asynchronous maintainer issue-report tool.

No network, database, NoneBot startup or real Matrix/QQ message is involved.
The reporter is driven with a mock poster, the runner closure is driven with a
fake RPC dispatcher and a stubbed daemon, and Node imports the shared JS
modules.  OpenAI strict-schema blank/null optional values are covered at both
the Python and JS validation boundaries.
"""
from __future__ import annotations

from contextlib import ExitStack, nullcontext
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

REPO = Path(__file__).resolve().parents[1]
DSH = REPO / "ai_runtime" / "dsh"
sys.path.insert(0, str(REPO))

from ai_runtime import issue_report as IR  # noqa: E402
from ai_runtime import persona  # noqa: E402
from ai_runtime import runner  # noqa: E402


class Poster:
    def __init__(self, failure: Exception | None = None):
        self.calls = []
        self.failure = failure

    def __call__(self, url, payload, timeout):
        self.calls.append((url, dict(payload), timeout))
        if self.failure is not None:
            raise self.failure


class ValidationTest(unittest.TestCase):
    def test_required_summary_and_optional_normalization(self):
        self.assertEqual(
            IR.validate_issue_report_request(
                summary="  工具持续报错  ", details="", tool_name="   ",
                severity=""),
            {"summary": "工具持续报错", "details": "", "tool_name": "",
             "severity": "normal"},
        )
        # OpenAI strict-schema fills every optional field with null or blanks.
        self.assertEqual(
            IR.validate_issue_report_request(
                summary="数据查询失败", details=None, tool_name=None,
                severity=None),
            {"summary": "数据查询失败", "details": "", "tool_name": "",
             "severity": "normal"},
        )
        self.assertEqual(
            IR.validate_issue_report_request(
                summary="渲染失败", details="Traceback ...", tool_name=" render_html_image ",
                severity=" URGENT "),
            {"summary": "渲染失败", "details": "Traceback ...",
             "tool_name": "render_html_image", "severity": "urgent"},
        )

    def test_invalid_arguments_are_rejected(self):
        cases = (
            {},
            {"summary": None},
            {"summary": ""},
            {"summary": "   "},
            {"summary": 5},
            {"summary": "x" * (IR.MAX_SUMMARY_CHARS + 1)},
            {"summary": "x", "details": 5},
            {"summary": "x", "details": "d" * (IR.MAX_DETAILS_CHARS + 1)},
            {"summary": "x", "tool_name": 5},
            {"summary": "x", "tool_name": "t" * (IR.MAX_TOOL_NAME_CHARS + 1)},
            {"summary": "x", "severity": "high"},
            {"summary": "x", "severity": 5},
        )
        for kwargs in cases:
            with self.subTest(kwargs=str(kwargs)[:80]), self.assertRaises(ValueError):
                IR.validate_issue_report_request(**kwargs)

    def test_constants_match_the_contract(self):
        self.assertEqual(IR.MAX_ISSUE_REPORTS_PER_TURN, 2)
        self.assertEqual(IR.MAX_MESSAGE_CHARS, 1000)
        self.assertEqual(IR.MAX_SUMMARY_CHARS, 200)
        self.assertEqual(IR.MAX_DETAILS_CHARS, 2000)
        self.assertEqual(IR.MAX_HTTP_TIMEOUT_SEC, 8.0)


class ReportTest(unittest.TestCase):
    def test_message_contains_mention_scope_run_id_and_details(self):
        poster = Poster()
        with patch.dict(os.environ, {
            "CSBOT_ERROR_ALERT_URL": "http://127.0.0.1:9/notify",
            "CSBOT_ERROR_ALERT_ROOM": "csbot",
            "CSBOT_ERROR_ALERT_MENTION": "@csbot",
        }):
            result = IR.report_issue(
                summary="render_html_image 反复超时",
                details="Chromium navigation timeout after 30s",
                tool_name="render_html_image",
                severity="urgent",
                scope="qq:group:123456",
                run_id="run-issue-42",
                poster=poster,
            )
        self.assertTrue(result["ok"])
        self.assertEqual(result["room"], "csbot")
        self.assertEqual(result["severity"], "urgent")
        url, payload, timeout = poster.calls[0]
        self.assertEqual(url, "http://127.0.0.1:9/notify")
        self.assertEqual(payload["room"], "csbot")
        self.assertEqual(timeout, 8.0)
        text = payload["text"]
        self.assertIn("@csbot", text)
        self.assertIn("run-issue-42", text)
        self.assertIn("qq:group:123456", text)
        self.assertIn("render_html_image 反复超时", text)
        self.assertIn("Chromium navigation timeout", text)
        self.assertIn("紧急", text)
        self.assertLessEqual(len(text), IR.MAX_MESSAGE_CHARS)

    def test_environment_room_and_mention_are_used(self):
        poster = Poster()
        with patch.dict(os.environ, {
            "CSBOT_ERROR_ALERT_URL": "http://127.0.0.1:9/notify",
            "CSBOT_ERROR_ALERT_ROOM": "ops",
            "CSBOT_ERROR_ALERT_MENTION": "@maintainer",
        }):
            result = IR.report_issue(
                summary="测试", scope="group-1", run_id="run-1", poster=poster)
        self.assertTrue(result["ok"])
        self.assertEqual(poster.calls[0][1]["room"], "ops")
        self.assertIn("@maintainer", poster.calls[0][1]["text"])

    def test_secrets_are_sanitized(self):
        poster = Poster()
        secret = (
            "Authorization: Bearer abcDEF1234567890 "
            "password=hunter2 postgresql://csbot:SuperSecret@db:5432/x"
        )
        with patch.dict(os.environ, {"CSBOT_ERROR_ALERT_URL": "http://127.0.0.1:9/notify"}):
            result = IR.report_issue(
                summary="连接失败", details=secret, scope="g", run_id="r",
                poster=poster)
        self.assertTrue(result["ok"])
        text = poster.calls[0][1]["text"]
        self.assertNotIn("abcDEF1234567890", text)
        self.assertNotIn("hunter2", text)
        self.assertNotIn("SuperSecret", text)
        self.assertIn("***", text)

    def test_message_is_truncated_to_1000_chars(self):
        poster = Poster()
        with patch.dict(os.environ, {"CSBOT_ERROR_ALERT_URL": "http://127.0.0.1:9/notify"}):
            result = IR.report_issue(
                summary="长现场", details="细节" * 900, scope="group-1",
                run_id="run-long", poster=poster)
        self.assertTrue(result["ok"])
        text = poster.calls[0][1]["text"]
        self.assertLessEqual(len(text), 1000)
        self.assertTrue(text.startswith("@csbot"))
        self.assertIn("run-long", text)
        self.assertTrue(text.endswith("…"))

    def test_timeout_failure_returns_structured_error(self):
        poster = Poster(failure=TimeoutError("hub timed out"))
        with patch.dict(os.environ, {"CSBOT_ERROR_ALERT_URL": "http://127.0.0.1:9/notify"}):
            result = IR.report_issue(
                summary="投递测试", scope="g", run_id="r", poster=poster)
        self.assertFalse(result["ok"])
        self.assertIn("maintainer notify delivery failed", result["error"])
        self.assertIn("TimeoutError", result["error"])

    def test_unconfigured_channel_degrades_gracefully(self):
        poster = Poster()
        with patch.dict(os.environ, {"CSBOT_ERROR_ALERT_URL": ""}):
            result = IR.report_issue(
                summary="未配置", scope="g", run_id="r", poster=poster)
        self.assertEqual(
            result, {"ok": False, "error": "maintainer notify channel is not configured"})
        self.assertEqual(poster.calls, [])

    def test_optional_timeout_is_capped_at_eight_seconds(self):
        poster = Poster()
        with patch.dict(os.environ, {"CSBOT_ERROR_ALERT_URL": "http://127.0.0.1:9/notify"}):
            IR.report_issue(
                summary="超时上限", scope="g", run_id="r", poster=poster,
                timeout_sec=30)
        self.assertEqual(poster.calls[0][2], 8.0)


class _SandboxStub:
    def __init__(self, gateway, artifacts, source_root=None, files_root=None):
        self.gateway = gateway
        self.artifacts = Path(artifacts)
        self.artifacts.mkdir(parents=True, exist_ok=True)

    async def run(self, code):
        return {"exit_code": 0, "output": "", "artifacts": [], "deliver_images": []}


class RunnerDispatchTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.runtime = self.root / "runtime"
        shim = self.runtime / "dsh" / "node_modules" / ".bin" / "dsh"
        shim.parent.mkdir(parents=True, exist_ok=True)
        shim.write_text("", encoding="utf-8")
        self.state_root = self.root / "state"
        self.scope = "issue-group-123456"
        self.workspace = self.state_root / "scopes" / self.scope / "workspace"
        self.workspace.mkdir(parents=True, exist_ok=True)
        self.reported = []

    def fake_report_issue(self, **kwargs):
        self.reported.append(kwargs)
        return {"ok": True, "room": "csbot", "severity": kwargs.get("severity")}

    async def drive(self, scenario):
        captured = {}

        async def fake_daemon(**kwargs):
            captured.update(kwargs)
            return {"messages": [], "tools": [], "reason": {"kind": "completed"}}

        async def fake_dispatch(request):
            return {}

        patches = [
            patch.object(runner, "RUNTIME", self.runtime),
            patch.object(runner, "resolve_dsh_mode", return_value="daemon"),
            patch.object(runner, "_run_daemon_turn", side_effect=fake_daemon),
            patch.object(runner, "source_snapshot",
                         lambda: nullcontext(SimpleNamespace(root=None, guide="", files=()))),
            patch("ai_runtime.sandbox.ScriptSandbox", _SandboxStub),
            patch.object(runner, "resolve_openai_fallback", return_value=None),
            patch.object(runner, "report_issue", side_effect=self.fake_report_issue),
        ]
        with ExitStack() as stack:
            for item in patches:
                stack.enter_context(item)
            await runner.run_dsh(
                scope=self.scope, text="工具报错", context="", model="deepseek-flash",
                endpoint="https://api.deepseek.com/v1", api_key="sk-fixture",
                dispatch=fake_dispatch, remember=False, state_root=self.state_root,
                run_id="run-issue-42")
            return await scenario(captured)

    async def test_rpc_uses_server_scope_and_run_id_with_strict_defaults(self):
        async def scenario(captured):
            return await captured["dispatch_rpc"]({
                "id": "issue-1", "method": "report_issue",
                "summary": " 渲染工具超时 ", "details": "", "tool_name": "   ",
                "severity": None,
            })

        reply = await self.drive(scenario)
        self.assertEqual(reply["result"], {"ok": True, "room": "csbot",
                                           "severity": "normal"})
        self.assertEqual(len(self.reported), 1)
        call = self.reported[0]
        self.assertEqual(call["summary"], "渲染工具超时")
        self.assertEqual(call["details"], "")
        self.assertEqual(call["tool_name"], "")
        self.assertEqual(call["severity"], "normal")
        self.assertEqual(call["scope"], self.scope)
        self.assertEqual(call["run_id"], "run-issue-42")

    async def test_two_report_budget_and_invalid_calls_do_not_spend_it(self):
        async def scenario(captured):
            invalid_summary = await captured["dispatch_rpc"]({
                "id": "bad-1", "method": "report_issue", "summary": "   "})
            invalid_optional = await captured["dispatch_rpc"]({
                "id": "bad-2", "method": "report_issue", "summary": "x",
                "severity": "high"})
            first = await captured["dispatch_rpc"]({
                "id": "ok-1", "method": "report_issue", "summary": "first"})
            second = await captured["dispatch_rpc"]({
                "id": "ok-2", "method": "report_issue", "summary": "second"})
            overflow = await captured["dispatch_rpc"]({
                "id": "over", "method": "report_issue", "summary": "third"})
            return invalid_summary, invalid_optional, first, second, overflow

        invalid_summary, invalid_optional, first, second, overflow = await self.drive(scenario)
        self.assertIn("summary", invalid_summary["error"])
        self.assertIn("severity", invalid_optional["error"])
        self.assertTrue(first["result"]["ok"])
        self.assertTrue(second["result"]["ok"])
        self.assertIn(
            "Issue report budget exhausted (at most 2 reports per turn).",
            overflow["error"])
        self.assertEqual(len(self.reported), 2)


class NodeSurfaceTest(unittest.TestCase):
    MODULES = ("issue-report.mjs", "bridge.mjs", "daemon-bridge.mjs")

    def setUp(self):
        if not shutil.which("node"):
            self.skipTest("node is not installed")

    def test_modules_parse_and_import(self):
        for name in self.MODULES:
            with self.subTest(module=name):
                completed = subprocess.run(
                    ["node", "--check", str(DSH / name)],
                    capture_output=True, text=True, timeout=60)
                self.assertEqual(completed.returncode, 0, completed.stderr[-1500:])
        for name in ("issue-report.mjs", "bridge.mjs", "daemon-bridge.mjs"):
            with self.subTest(import_module=name):
                url = (DSH / name).as_uri()
                script = (
                    f"import({repr(url)}).then(m=>{{"
                    "if(typeof m.validateIssueReportArgs!=='function' && "
                    "typeof m.apply!=='function')process.exit(2);})"
                )
                completed = subprocess.run(
                    ["node", "--input-type=module", "-e", script],
                    capture_output=True, text=True, timeout=90)
                self.assertEqual(completed.returncode, 0, completed.stderr[-1500:])

    def test_validator_and_definition(self):
        module_url = (DSH / "issue-report.mjs").as_uri()
        script = f"""
import assert from 'node:assert/strict';
import {{
  ISSUE_REPORT_MAX_CALLS_PER_TURN, ISSUE_REPORT_TOOL_DEFINITION,
  validateIssueReportArgs,
}} from {module_url!r};
assert.equal(ISSUE_REPORT_MAX_CALLS_PER_TURN, 2);
const tool = ISSUE_REPORT_TOOL_DEFINITION;
assert.equal(tool.name, 'report_issue');
assert.equal(tool.parameters.additionalProperties, false);
assert.deepEqual(tool.parameters.required, ['summary']);
assert.deepEqual(validateIssueReportArgs({{summary: '  工具报错  '}}),
  {{summary: '工具报错', severity: 'normal'}});
assert.deepEqual(
  validateIssueReportArgs({{summary: '工具报错', details: '  ', tool_name: null, severity: ''}}),
  {{summary: '工具报错', severity: 'normal'}});
assert.deepEqual(
  validateIssueReportArgs({{summary: '工具报错', details: ' trace ', tool_name: ' render ', severity: ' URGENT '}}),
  {{summary: '工具报错', details: 'trace', tool_name: 'render', severity: 'urgent'}});
for (const bad of [null, [], {{}}, {{summary: ''}}, {{summary: '   '}},
  {{summary: 5}}, {{summary: 'x', details: 5}}, {{summary: 'x', severity: 'high'}},
  {{summary: 'x', extra: 1}}, {{summary: 'x', details: 'd'.repeat(2001)}},
  {{summary: 'x', tool_name: 't'.repeat(81)}}, {{summary: 'x'.repeat(201)}}])
  assert.throws(() => validateIssueReportArgs(bad));
console.log('issue-report-helpers-ok');
"""
        completed = subprocess.run(
            ["node", "--input-type=module", "-e", script],
            capture_output=True, text=True, timeout=120)
        self.assertEqual(completed.returncode, 0, completed.stderr[-2000:])
        self.assertIn("issue-report-helpers-ok", completed.stdout)

    def test_bridge_wiring_and_text_tools(self):
        bridge = (DSH / "bridge.mjs").read_text(encoding="utf-8")
        daemon = (DSH / "daemon-bridge.mjs").read_text(encoding="utf-8")
        text_tools = next(line for line in daemon.splitlines()
                          if line.startswith("const TEXT_TOOLS"))
        self.assertNotIn("report_issue", text_tools)
        for name, source in (("bridge.mjs", bridge), ("daemon-bridge.mjs", daemon)):
            with self.subTest(module=name):
                self.assertIn("./issue-report.mjs", source)
                self.assertIn("ISSUE_REPORT_MAX_CALLS_PER_TURN", source)
                self.assertIn("validateIssueReportArgs", source)
                self.assertIn(
                    "Issue report budget exhausted (at most ${ISSUE_REPORT_MAX_CALLS_PER_TURN} reports per turn).",
                    source)
                self.assertIn("allow.add('report_issue')", source)
                self.assertIn("report_issue", source)
        self.assertIn("allow.has('report_issue')", bridge)
        self.assertIn("rpc('report_issue'", bridge)
        self.assertIn("turn.issueReportCount", daemon)
        self.assertIn("rpc(turn, 'report_issue'", daemon)

    def test_persona_and_runner_are_wired(self):
        fish = persona.build_system_prompt("fish")
        self.assertIn("report_issue", fish)
        self.assertIn("report_issue", persona.dragon_core_rules())
        runner_source = (REPO / "ai_runtime" / "runner.py").read_text(encoding="utf-8")
        for marker in (
            "from .issue_report import",
            "event['method']=='report_issue'",
            "Issue report budget exhausted",
            "validate_issue_report_request",
            "run_id=run_id or 'unknown'",
        ):
            self.assertIn(marker, runner_source)


if __name__ == "__main__":
    unittest.main(verbosity=2)
