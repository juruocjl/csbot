"""Offline checks for the native HTML -> PNG long-image renderer.

No Chromium, network, database or NoneBot startup is used.  Stub browser pages
exercise the size/timeout/fallback logic, a real runner closure drives
``dispatch_rpc`` with a fake renderer, and Node imports the shared JS modules
without touching the network.  A separate local script performs the real
Chromium end-to-end sample render.
"""
import asyncio
import base64
from contextlib import ExitStack, nullcontext, redirect_stdout
from io import BytesIO, StringIO
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.parse import urlparse
from urllib.request import url2pathname

from PIL import Image

REPO = Path(__file__).resolve().parents[1]
DSH = REPO / "ai_runtime" / "dsh"
sys.path.insert(0, str(REPO))

from ai_runtime import csdata  # noqa: E402
from ai_runtime import html_render as HR  # noqa: E402
from ai_runtime import runner  # noqa: E402
from ai_runtime import sandbox as SANDBOX  # noqa: E402

SAMPLE_HTML = (
    "<!doctype html><html><head><meta charset='utf-8'>"
    "<style>body{font-family:'Microsoft YaHei',sans-serif}</style></head>"
    "<body><h1>群年度总结</h1><svg width='20' height='20'></svg></body></html>"
)


def png_bytes(width=10, height=20, color=(240, 80, 60)) -> bytes:
    buffer = BytesIO()
    Image.new("RGB", (width, height), color).save(buffer, "PNG")
    return buffer.getvalue()


class FakePool:
    def __init__(self, page):
        self.page = page
        self.calls = 0

    async def run(self, render):
        self.calls += 1
        return await render(self.page)


class StubPage:
    """Browser page stub; the renderer's evaluate calls are matched by intent."""

    def __init__(self, *, heights=None, wait_result="done", pending=0, stats=None,
                 screenshot=None, goto_error=None, read_file=False):
        self.heights = list(heights or [1000])
        self.height_index = 0
        self.wait_result = wait_result
        self.pending = pending
        self.stats = stats if stats is not None else {"loaded": 1, "failed": 0, "total": 1}
        self.screenshot_bytes = screenshot if screenshot is not None else png_bytes(10, 20)
        self.goto_error = goto_error
        self.read_file = read_file
        self.seen_html = None
        self.seen_url = None
        self.viewports = []
        self.goto_calls = []
        self.evaluate_scripts = []
        self.screenshot_calls = []
        self.dialogs = []

    def on(self, event, handler):
        if event == "dialog":
            self.dialogs.append(handler)

    async def setViewport(self, viewport):
        self.viewports.append(dict(viewport))

    async def goto(self, url, options):
        self.goto_calls.append((url, dict(options)))
        self.seen_url = url
        if self.read_file:
            self.seen_html = Path(url2pathname(urlparse(url).path)).read_text(encoding="utf-8")
        if self.goto_error is not None:
            raise self.goto_error
        return SimpleNamespace(status=200)

    async def evaluate(self, script, *args):
        self.evaluate_scripts.append(script)
        if "document.fonts" in script:
            return None
        if "dispatchEvent" in script:
            return self.pending
        if "naturalWidth" in script:
            return self.stats
        if "scrollHeight" in script:
            index = min(self.height_index, len(self.heights) - 1)
            self.height_index += 1
            return self.heights[index]
        if "complete()" in script:
            return self.wait_result
        return None

    async def screenshot(self, options):
        self.screenshot_calls.append(dict(options))
        if isinstance(self.screenshot_bytes, Exception):
            raise self.screenshot_bytes
        return self.screenshot_bytes


class RenderParamTest(unittest.TestCase):
    def test_mutual_exclusion_and_non_empty_html(self):
        for kwargs in (
            {},
            {"html": SAMPLE_HTML, "html_path": "a.html"},
            {"html": ""},
            {"html": "   "},
            {"html": 5},
            {"html_path": ""},
            {"html_path": 5},
            {"html_path": "https://example.com/a.html"},
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(HR.HtmlRenderError):
                HR.validate_html_render_request(**kwargs)

    def test_html_size_and_option_bounds(self):
        cases = (
            {"html": "a" * (HR.MAX_HTML_BYTES + 1)},
            {"html": SAMPLE_HTML, "width": HR.MIN_WIDTH - 1},
            {"html": SAMPLE_HTML, "width": HR.MAX_WIDTH + 1},
            {"html": SAMPLE_HTML, "height": HR.MIN_HEIGHT - 1},
            {"html": SAMPLE_HTML, "height": HR.MAX_HEIGHT + 1},
            {"html": SAMPLE_HTML, "device_scale_factor": 0.9},
            {"html": SAMPLE_HTML, "device_scale_factor": 2.1},
            {"html": SAMPLE_HTML, "device_scale_factor": float("nan")},
            {"html": SAMPLE_HTML, "wait_ms": -1},
            {"html": SAMPLE_HTML, "wait_ms": HR.MAX_WAIT_MS + 1},
            {"html": SAMPLE_HTML, "full_page": "yes"},
            {"html": SAMPLE_HTML, "width": True},
        )
        for kwargs in cases:
            with self.subTest(kwargs=str(kwargs)[:80]), self.assertRaises(HR.HtmlRenderError):
                HR.validate_html_render_request(**kwargs)

    def test_normalization_applies_documented_defaults(self):
        normalized = HR.validate_html_render_request(html=SAMPLE_HTML)
        self.assertEqual(normalized["width"], 750)
        self.assertEqual(normalized["height"], 1000)
        self.assertTrue(normalized["full_page"])
        self.assertEqual(normalized["device_scale_factor"], 1.0)
        self.assertEqual(normalized["wait_ms"], 500)
        self.assertIsNone(normalized["html_path"])
        path_value = HR.validate_html_render_request(html_path=" page.html ")
        self.assertEqual(path_value["html_path"], "page.html")
        self.assertIsNone(path_value["html"])
        # OpenAI strict schema populates the unused alternative with "".
        strict_inline = HR.validate_html_render_request(html=SAMPLE_HTML, html_path="")
        self.assertEqual(strict_inline["html"], SAMPLE_HTML)
        self.assertIsNone(strict_inline["html_path"])
        strict_file = HR.validate_html_render_request(html="   ", html_path="page.html")
        self.assertIsNone(strict_file["html"])
        self.assertEqual(strict_file["html_path"], "page.html")

    def test_constants_match_the_contract(self):
        self.assertEqual(HR.MAX_HTML_BYTES, 512 * 1024)
        self.assertEqual(HR.MAX_HTML_FILE_BYTES, 1024 * 1024)
        self.assertEqual(HR.MAX_OUTPUT_BYTES, 16 * 1024 * 1024)
        self.assertEqual(HR.MAX_OUTPUT_PIXELS, 64_000_000)
        self.assertEqual(HR.MAX_FULL_PAGE_HEIGHT, 24000)
        self.assertEqual(HR.MAX_HTML_RENDERS_PER_TURN, 6)
        self.assertFalse(HR.HtmlRenderError.retryable_browser_disconnect)


class RenderCoreTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.artifacts = self.root / "artifacts"
        self.artifacts.mkdir(parents=True, exist_ok=True)

    async def render(self, page, *, html=SAMPLE_HTML, html_path=None, **kwargs):
        options = {
            "artifacts_dir": self.artifacts,
            "pool": FakePool(page),
            "timeout_seconds": 5,
            "resource_timeout_seconds": 0.5,
            "wait_ms": 0,
        }
        options.update(kwargs)
        if html_path is not None:
            options["html_path"] = html_path
            options.pop("html", None)
        else:
            options["html"] = html
        return await HR.render_html_to_image(**options)

    async def test_happy_path_returns_metadata_and_cleans_temp_html(self):
        page = StubPage(
            heights=[4200],
            screenshot=png_bytes(750, 4200),
            stats={"loaded": 3, "failed": 0, "total": 3},
            read_file=True,
        )
        result = await self.render(page, width=750, full_page=True)
        self.assertTrue(result["ok"])
        self.assertFalse(result["delivered"])
        self.assertEqual(result["format"], "PNG")
        self.assertEqual((result["width"], result["height"]), (750, 4200))
        self.assertEqual(result["bytes"], len(png_bytes(750, 4200)))
        self.assertEqual(result["device_scale_factor"], 1.0)
        self.assertEqual(result["loaded_images"], 3)
        self.assertEqual((result["failed_images"], result["timed_out_images"]), (0, 0))
        output = Path(result["file_path"])
        self.assertTrue(output.is_file())
        self.assertEqual(output.parent, self.artifacts.resolve())
        # Chromium read the temporary file after write_text closed its handle.
        self.assertEqual(page.seen_html, SAMPLE_HTML)
        seen_path = Path(url2pathname(urlparse(page.seen_url).path))
        self.assertEqual(seen_path.parent.resolve(), self.artifacts.resolve())
        self.assertTrue(page.seen_url.endswith(".html"))
        self.assertFalse(seen_path.exists())  # temp HTML was cleaned up
        self.assertNotEqual(page.seen_url, output.as_uri())
        self.assertTrue(page.seen_url.startswith("file:///"))
        self.assertEqual(page.goto_calls[0][1]["waitUntil"], "domcontentloaded")
        self.assertEqual(page.screenshot_calls[0],
                         {"type": "png", "fullPage": True})
        self.assertEqual(page.viewports[0],
                         {"width": 750, "height": 1000, "deviceScaleFactor": 1.0})
        self.assertEqual(list(self.artifacts.glob(".render-*.html")), [])

    async def test_navigation_error_still_cleans_temp_html(self):
        page = StubPage(goto_error=RuntimeError("boom"))
        with self.assertRaises(HR.HtmlRenderError) as caught:
            await self.render(page)
        self.assertIn("HTML navigation failed", str(caught.exception))
        self.assertEqual(list(self.artifacts.glob(".render-*.html")), [])

    async def test_external_html_path_is_copied_not_deleted(self):
        source = self.root / "source.html"
        source.write_text(SAMPLE_HTML, encoding="utf-8")
        page = StubPage(heights=[1500], screenshot=png_bytes(750, 1500), read_file=True)
        result = await self.render(page, html_path=source)
        self.assertTrue(result["ok"])
        self.assertTrue(source.is_file())
        self.assertEqual(page.seen_html, SAMPLE_HTML)
        copied = Path(url2pathname(urlparse(page.seen_url).path))
        self.assertEqual(copied.parent.resolve(), self.artifacts.resolve())
        self.assertEqual(list(self.artifacts.glob(".render-*.html")), [])

    async def test_html_path_inside_artifacts_is_reused_and_preserved(self):
        source = self.artifacts / "page.html"
        source.write_text(SAMPLE_HTML, encoding="utf-8")
        page = StubPage(heights=[1500], screenshot=png_bytes(750, 1500), read_file=True)
        result = await self.render(page, html_path=source)
        self.assertTrue(result["ok"])
        self.assertTrue(source.is_file())
        self.assertEqual(page.seen_url, source.resolve().as_uri())
        self.assertEqual(list(self.artifacts.glob(".render-*.html")), [])

    async def test_non_html_suffix_artifact_is_copied_to_html_temp(self):
        source = self.artifacts / "page.txt"
        source.write_text(SAMPLE_HTML, encoding="utf-8")
        page = StubPage(heights=[1500], screenshot=png_bytes(750, 1500), read_file=True)
        result = await self.render(page, html_path=source)
        self.assertTrue(result["ok"])
        self.assertTrue(source.is_file())
        self.assertNotEqual(page.seen_url, source.resolve().as_uri())
        self.assertTrue(page.seen_url.endswith(".html"))
        self.assertEqual(list(self.artifacts.glob(".render-*.html")), [])

    async def test_symlink_html_path_is_rejected(self):
        target = self.root / "target.html"
        target.write_text(SAMPLE_HTML, encoding="utf-8")
        link = self.root / "link.html"
        try:
            os.symlink(target, link)
        except (OSError, NotImplementedError):
            # Windows without symlink privileges: create a regular file and
            # simulate the symlink flag at the check boundary.
            link.write_text(SAMPLE_HTML, encoding="utf-8")
        page = StubPage()
        with patch.object(Path, "is_symlink", lambda self: self == link):
            with self.assertRaises(HR.HtmlRenderError):
                await self.render(page, html_path=link)
        self.assertEqual(page.goto_calls, [])

    async def test_html_path_validation_rejects_bad_files(self):
        binary = self.root / "binary.html"
        binary.write_bytes(b"\xff\xfe\x00")
        oversized = self.root / "oversized.html"
        oversized.write_bytes(b"a" * (HR.MAX_HTML_FILE_BYTES + 1))
        empty = self.root / "empty.html"
        empty.write_text("  ", encoding="utf-8")
        for path in (binary, oversized, empty, self.root / "missing.html"):
            with self.subTest(path=path.name), self.assertRaises(HR.HtmlRenderError):
                await self.render(StubPage(), html_path=path)

    async def test_slow_images_time_out_and_onerror_is_triggered(self):
        page = StubPage(
            heights=[1200],
            wait_result="timeout",
            pending=2,
            stats={"loaded": 1, "failed": 2, "total": 3},
            screenshot=png_bytes(750, 1200),
        )
        result = await self.render(
            page, resource_timeout_seconds=0.05, wait_ms=10)
        self.assertEqual(result["loaded_images"], 1)
        self.assertEqual(result["failed_images"], 2)
        self.assertEqual(result["timed_out_images"], 2)
        self.assertTrue(any("dispatchEvent" in script for script in page.evaluate_scripts))
        self.assertTrue(any("removeAttribute" in script for script in page.evaluate_scripts))

    async def test_dpr_is_reduced_to_one_when_physical_height_exceeds_limit(self):
        page = StubPage(
            heights=[9000, 9000],
            screenshot=png_bytes(750, 9000),
        )
        result = await self.render(
            page, width=750, full_page=True, device_scale_factor=2.0)
        self.assertEqual(result["device_scale_factor"], 1.0)
        self.assertIn("reduced to 1x", result["note"])
        self.assertEqual([item["deviceScaleFactor"] for item in page.viewports], [2.0, 1.0])

    async def test_dpr_stays_high_below_limits(self):
        page = StubPage(
            heights=[3000],
            screenshot=png_bytes(1500, 6000),
        )
        result = await self.render(
            page, width=750, full_page=True, device_scale_factor=2.0)
        self.assertEqual(result["device_scale_factor"], 2.0)
        self.assertEqual(result["note"], "")
        self.assertEqual((result["width"], result["height"]), (1500, 6000))

    async def test_empty_and_overlong_pages_are_reported(self):
        with self.assertRaises(HR.HtmlRenderError) as empty:
            await self.render(StubPage(heights=[0]))
        self.assertIn("empty", str(empty.exception))
        with self.assertRaises(HR.HtmlRenderError) as too_long:
            await self.render(StubPage(heights=[HR.MAX_FULL_PAGE_HEIGHT + 1]))
        self.assertIn("exceeds limit", str(too_long.exception))

    async def test_output_limits_are_enforced(self):
        with patch.object(HR, "MAX_OUTPUT_BYTES", 10):
            with self.assertRaises(HR.HtmlRenderError) as too_big:
                await self.render(StubPage(heights=[1000], screenshot=png_bytes(750, 1000)))
        self.assertIn("16 MiB", str(too_big.exception))
        # Estimated pixel check.
        with patch.object(HR, "MAX_OUTPUT_PIXELS", 100_000):
            with self.assertRaises(HR.HtmlRenderError) as pixels:
                await self.render(
                    StubPage(heights=[1000], screenshot=png_bytes(750, 1000)),
                    width=750, height=1000, full_page=False)
        self.assertIn("would exceed", str(pixels.exception))
        # Screenshot pixel check (pre-check passes, decoded PNG is larger).
        with patch.object(HR, "MAX_OUTPUT_PIXELS", 1_000_000):
            with self.assertRaises(HR.HtmlRenderError) as actual:
                await self.render(
                    StubPage(heights=[1000], screenshot=png_bytes(1500, 1000)),
                    width=750, height=1000, full_page=False)
        self.assertIn("Rendered PNG exceeds", str(actual.exception))

    async def test_invalid_png_and_disconnect_error_handling(self):
        with self.assertRaises(HR.HtmlRenderError):
            await self.render(StubPage(screenshot=b"not a png"))
        disconnect = ConnectionError("connection is closed")
        with self.assertRaises(ConnectionError):
            await self.render(StubPage(goto_error=disconnect))

    def test_source_never_uses_named_temporary_file(self):
        source = (REPO / "ai_runtime" / "html_render.py").read_text(encoding="utf-8")
        self.assertNotIn("NamedTemporaryFile", source)
        self.assertIn('write_text(source_html, encoding="utf-8")', source)


class _SandboxStub:
    def __init__(self, gateway, artifacts, source_root=None, files_root=None):
        self.gateway = gateway
        self.artifacts = Path(artifacts)
        self.artifacts.mkdir(parents=True, exist_ok=True)

    async def run(self, code):
        return {"exit_code": 0, "output": "", "artifacts": [], "deliver_images": []}


class _OpenBreaker:
    def acquire(self):
        return {"mode": "fallback", "reason_code": "SERVER",
                "remaining_cooldown_seconds": 10.0, "lease_id": None}

    def release_probe(self, lease):
        return None


class _RecordingImages:
    def __init__(self):
        self.calls = []

    async def __call__(self, values):
        self.calls.append([dict(item) for item in values])
        return [item["path"] for item in values]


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
        self.scope = "html-check"
        self.workspace = self.state_root / "scopes" / self.scope / "workspace"
        self.workspace.mkdir(parents=True, exist_ok=True)
        self.artifacts = self.workspace / "artifacts"
        self.artifacts.mkdir(parents=True, exist_ok=True)
        self.rendered = []

    async def fake_render(self, **kwargs):
        artifacts = Path(kwargs["artifacts_dir"])
        artifacts.mkdir(parents=True, exist_ok=True)
        index = len(self.rendered)
        path = artifacts / f"fake-{index}.png"
        data = png_bytes(750, 1200)
        path.write_bytes(data)
        self.rendered.append(kwargs)
        return {
            "ok": True, "delivered": False, "file_path": str(path.resolve()),
            "format": "PNG", "width": 750, "height": 1200, "bytes": len(data),
            "device_scale_factor": kwargs.get("device_scale_factor", 1.0),
            "loaded_images": 0, "failed_images": 0, "timed_out_images": 0,
            "note": "",
        }

    async def drive(self, *, on_images=None, read_paths=(), fallback=False,
                    html_enable="1", scenario=None):
        captured = {}

        async def fake_daemon(**kwargs):
            captured.update(kwargs)
            captured["request"] = None
            return {"messages": [], "tools": [], "reason": {"kind": "completed"}}

        async def fake_dispatch(request):
            return {}

        patches = [
            patch.object(runner, "RUNTIME", self.runtime),
            patch.object(runner, "resolve_dsh_mode", return_value="daemon"),
            patch.object(runner, "_run_daemon_turn", side_effect=fake_daemon),
            patch.object(runner, "source_snapshot",
                         lambda: nullcontext(SimpleNamespace(root=None, guide="", files=()))),
            patch.object(runner, "render_html_to_image", side_effect=self.fake_render),
            patch("ai_runtime.sandbox.ScriptSandbox", _SandboxStub),
            patch.dict(os.environ, {"CS_AI_HTML_RENDER_ENABLE": html_enable}),
        ]
        if fallback:
            patches.append(patch.object(runner, "resolve_openai_fallback", return_value={
                "provider": "deepseek-official",
                "base_url": "https://api.deepseek.com/v1",
                "api_key": "sk-fixture",
                "model": "deepseek-flash",
                "context_window": 65536,
            }))
        else:
            patches.append(patch.object(runner, "resolve_openai_fallback", return_value=None))
        with ExitStack() as stack:
            for item in patches:
                stack.enter_context(item)
            await runner.run_dsh(
                scope=self.scope, text="长图", context="", model="gpt-6.2-sol" if fallback else "deepseek-flash",
                endpoint="https://api.openai.com/v1" if fallback else "https://api.deepseek.com/v1",
                api_key="sk-fixture", dispatch=fake_dispatch, read_paths=read_paths,
                remember=False, state_root=self.state_root, on_images=on_images,
                circuit_breaker=_OpenBreaker() if fallback else None,
            )
            if scenario is not None:
                return await scenario(captured)
            return captured

    def event(self, identifier="render-1", **kwargs):
        payload = {"id": identifier, "method": "render_html_image"}
        payload.update(kwargs)
        return payload

    async def test_direct_html_registers_output_for_send_image(self):
        images = _RecordingImages()

        async def scenario(captured):
            rendered = await captured["dispatch_rpc"](
                self.event(html=SAMPLE_HTML, width=750, wait_ms=100))
            output = rendered["result"]["file_path"]
            sent = await captured["dispatch_rpc"]({
                "id": "send-1", "method": "send_image",
                "images": [{"path": output, "caption": "年度总结"}]})
            return rendered, sent, captured

        rendered, sent, captured = await self.drive(on_images=images, scenario=scenario)
        self.assertTrue(rendered["result"]["ok"])
        output = rendered["result"]["file_path"]
        self.assertIn(output, rendered["readPaths"])
        self.assertIn(output, rendered["imageReadPaths"])
        self.assertTrue(sent["result"]["ok"])
        self.assertEqual(sent["result"]["count"], 1)
        self.assertEqual(images.calls[0][0]["path"], output)
        self.assertEqual(self.rendered[0]["width"], 750)
        self.assertTrue(captured["html_render_enabled"])

    async def test_html_path_inside_or_authorized_outside_workspace(self):
        inside = self.workspace / "page.html"
        inside.write_text(SAMPLE_HTML, encoding="utf-8")
        outside = self.root / "authorized.html"
        outside.write_text(SAMPLE_HTML, encoding="utf-8")
        unauthorized = self.root / "unauthorized.html"
        unauthorized.write_text(SAMPLE_HTML, encoding="utf-8")

        async def scenario(captured):
            ok_inside = await captured["dispatch_rpc"](
                self.event("h1", html_path=str(inside)))
            ok_outside = await captured["dispatch_rpc"](
                self.event("h2", html_path=str(outside)))
            denied = await captured["dispatch_rpc"](
                self.event("h3", html_path=str(unauthorized)))
            return ok_inside, ok_outside, denied

        ok_inside, ok_outside, denied = await self.drive(
            read_paths=[outside], scenario=scenario)
        self.assertTrue(ok_inside.get("result", {}).get("ok"))
        self.assertTrue(ok_outside.get("result", {}).get("ok"))
        self.assertIn("outside the authorized workspace", denied["error"])
        self.assertEqual(Path(self.rendered[0]["html_path"]).resolve(), inside.resolve())
        self.assertEqual(Path(self.rendered[1]["html_path"]).resolve(), outside.resolve())

    async def test_html_path_url_and_symlink_are_rejected(self):
        target = self.workspace / "real.html"
        target.write_text(SAMPLE_HTML, encoding="utf-8")
        link = self.workspace / "link.html"
        try:
            os.symlink(target, link)
            real_symlink = True
        except (OSError, NotImplementedError):
            # Windows without symlink privileges: use a regular file and
            # simulate the platform link check without weakening the guard.
            link.write_text(SAMPLE_HTML, encoding="utf-8")
            real_symlink = False

        async def scenario(captured):
            url = await captured["dispatch_rpc"](
                self.event("u", html_path="https://example.com/a.html"))
            symlink = await captured["dispatch_rpc"](
                self.event("s", html_path="link.html"))
            return url, symlink

        if real_symlink:
            url, symlink = await self.drive(scenario=scenario)
        else:
            with patch.object(runner, "_is_link",
                              side_effect=lambda path: str(path).endswith("link.html")):
                url, symlink = await self.drive(scenario=scenario)
        self.assertIn("not a URL", url["error"])
        self.assertIn("symlink", symlink["error"])
        self.assertEqual(self.rendered, [])

    async def test_render_budget_is_six_and_invalid_calls_do_not_spend_it(self):
        async def scenario(captured):
            invalid = await captured["dispatch_rpc"](
                self.event("bad", html=SAMPLE_HTML, html_path="page.html"))
            replies = [await captured["dispatch_rpc"](
                self.event(f"h{index}", html=SAMPLE_HTML)) for index in range(6)]
            overflow = await captured["dispatch_rpc"](
                self.event("h6", html=SAMPLE_HTML))
            return invalid, replies, overflow

        invalid, replies, overflow = await self.drive(scenario=scenario)
        self.assertIn("exactly one", invalid["error"])
        self.assertTrue(all(reply.get("result", {}).get("ok") for reply in replies))
        self.assertIn("HTML render budget exhausted (at most 6 renders per turn).",
                      overflow["error"])
        self.assertEqual(len(self.rendered), 6)

    async def test_fallback_mode_still_renders_html(self):
        async def scenario(captured):
            reply = await captured["dispatch_rpc"](
                self.event(html=SAMPLE_HTML))
            return reply, captured

        reply, captured = await self.drive(fallback=True, scenario=scenario)
        self.assertTrue(reply["result"]["ok"])
        self.assertTrue(captured["html_render_enabled"])
        self.assertIn("render_html_image", captured["system_prompt"])

    async def test_operator_switch_disables_html_rendering(self):
        async def scenario(captured):
            reply = await captured["dispatch_rpc"](
                self.event(html=SAMPLE_HTML))
            return reply, captured

        reply, captured = await self.drive(html_enable="0", scenario=scenario)
        self.assertEqual(reply["error"], "HTML rendering is not enabled")
        self.assertFalse(captured["html_render_enabled"])
        self.assertEqual(self.rendered, [])

    def test_rpc_body_limit_is_two_megabytes(self):
        source = (REPO / "ai_runtime" / "runner.py").read_text(encoding="utf-8")
        self.assertIn("length>2_000_000", source)


class HtmlArtifactSupportTest(unittest.IsolatedAsyncioTestCase):
    async def test_sandbox_exports_html_but_refuses_send(self):
        with tempfile.TemporaryDirectory() as tmp:
            artifacts = Path(tmp) / "artifacts"
            box = SANDBOX.ScriptSandbox(lambda request: None, artifacts)
            payload = base64.b64encode(SAMPLE_HTML.encode("utf-8")).decode("ascii")
            line = "CSBOT_ARTIFACT:" + json.dumps(
                {"name": "page.html", "data": payload, "send": False})
            result = box._finalize(0, "hello\n" + line)
            self.assertEqual(len(result["artifacts"]), 1)
            self.assertTrue(result["artifacts"][0].endswith("-page.html"))
            self.assertEqual(Path(result["artifacts"][0]).read_text(encoding="utf-8"),
                             SAMPLE_HTML)
            self.assertEqual(result["deliver_images"], [])
            refused = "CSBOT_ARTIFACT:" + json.dumps(
                {"name": "page.html", "data": payload, "send": True})
            with self.assertRaises(ValueError):
                box._finalize(0, refused)

    def test_csdata_artifact_accepts_html_and_refuses_send(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "page.html"
            path.write_text(SAMPLE_HTML, encoding="utf-8")
            stdout = StringIO()
            with redirect_stdout(stdout):
                csdata.artifact(str(path))
            line = stdout.getvalue().strip()
            self.assertTrue(line.startswith("CSBOT_ARTIFACT:"))
            value = json.loads(line.removeprefix("CSBOT_ARTIFACT:"))
            self.assertEqual(value["name"], "page.html")
            self.assertFalse(value["send"])
            with self.assertRaises(ValueError):
                csdata.artifact(str(path), send=True)


class NodeSurfaceTest(unittest.TestCase):
    MODULES = ("html-render.mjs", "bridge.mjs", "daemon-bridge.mjs")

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
        for name in ("bridge.mjs", "daemon-bridge.mjs"):
            with self.subTest(import_module=name):
                url = (DSH / name).as_uri()
                script = f"import({json.dumps(url)}).then(m=>{{if(typeof m.apply!=='function')process.exit(2);}})"
                completed = subprocess.run(
                    ["node", "--input-type=module", "-e", script],
                    capture_output=True, text=True, timeout=90)
                self.assertEqual(completed.returncode, 0, completed.stderr[-1500:])

    def test_validator_and_definition(self):
        module_url = (DSH / "html-render.mjs").as_uri()
        script = f"""
import assert from 'node:assert/strict';
import {{
  HTML_RENDER_MAX_BYTES, HTML_RENDER_MAX_CALLS_PER_TURN,
  HTML_RENDER_TOOL_DEFINITION, validateHtmlRenderArgs,
}} from {json.dumps(module_url)};
assert.equal(HTML_RENDER_MAX_BYTES, 512 * 1024);
assert.equal(HTML_RENDER_MAX_CALLS_PER_TURN, 6);
const tool = HTML_RENDER_TOOL_DEFINITION;
assert.equal(tool.name, 'render_html_image');
assert.equal(tool.parameters.additionalProperties, false);
assert.ok(tool.description.includes('send_image'));
assert.ok(tool.description.includes('q1.qlogo.cn'));
assert.deepEqual(validateHtmlRenderArgs({{html: '<h1>hi</h1>'}}), {{html: '<h1>hi</h1>'}});
assert.deepEqual(validateHtmlRenderArgs({{html_path: '  artifacts/a.html  ', width: 750,
  full_page: true, device_scale_factor: 2, wait_ms: 0}}),
  {{html_path: 'artifacts/a.html', width: 750, full_page: true, device_scale_factor: 2, wait_ms: 0}});
assert.deepEqual(validateHtmlRenderArgs({{html: '<h1>hi</h1>', html_path: ''}}), {{html: '<h1>hi</h1>'}});
assert.deepEqual(validateHtmlRenderArgs({{html: '', html_path: 'a.html', width: null, height: null}}), {{html_path: 'a.html'}});
for (const bad of [null, [], {{}}, {{html: '', html_path: ''}}, {{html: '   '}},
  {{html: 'x'.repeat(512 * 1024 + 1)}}, {{html_path: 'https://example.com/a.html'}},
  {{html: 'x', width: 319}}, {{html: 'x', width: 2401}}, {{html: 'x', height: 199}},
  {{html: 'x', height: 4001}}, {{html: 'x', full_page: 'yes'}},
  {{html: 'x', device_scale_factor: 0.5}}, {{html: 'x', device_scale_factor: 2.5}},
  {{html: 'x', wait_ms: -1}}, {{html: 'x', wait_ms: 5001}}, {{html: 'x', extra: 1}},
  {{html: 'x', html_path: 'a.html'}}])
  assert.throws(() => validateHtmlRenderArgs(bad));
console.log('html-render-helpers-ok');
"""
        completed = subprocess.run(
            ["node", "--input-type=module", "-e", script],
            capture_output=True, text=True, timeout=120)
        self.assertEqual(completed.returncode, 0, completed.stderr[-2000:])
        self.assertIn("html-render-helpers-ok", completed.stdout)

    def test_bridge_wiring_and_text_tools(self):
        bridge = (DSH / "bridge.mjs").read_text(encoding="utf-8")
        daemon = (DSH / "daemon-bridge.mjs").read_text(encoding="utf-8")
        text_tools = next(line for line in daemon.splitlines()
                          if line.startswith("const TEXT_TOOLS"))
        self.assertNotIn("render_html_image", text_tools)
        for name, source in (("bridge.mjs", bridge), ("daemon-bridge.mjs", daemon)):
            with self.subTest(module=name):
                self.assertIn("./html-render.mjs", source)
                self.assertIn("HTML_RENDER_MAX_CALLS_PER_TURN", source)
                self.assertIn("render_html_image file_path", source)
                self.assertIn("HTML render budget exhausted (at most ${HTML_RENDER_MAX_CALLS_PER_TURN} renders per turn).", source)
                self.assertIn("CSBOT_HTML_RENDER_ENABLED", source)
                self.assertIn("HTML 渲染（render_html_image）与 send_image", source)
        self.assertIn("allow.add('render_html_image')", bridge)
        self.assertIn("allow.add('render_html_image')", daemon)
        self.assertIn("allow.has('render_html_image')", bridge)
        self.assertIn("turn.htmlRenderCount", daemon)
        self.assertIn("CSBOT_HTML_RENDER_ENABLED!=='0')allow.add('render_html_image')", bridge)


if __name__ == "__main__":
    unittest.main(verbosity=2)
