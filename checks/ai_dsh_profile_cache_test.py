"""Regression checks for the Windows DSH profile-cache self-heal.

The service tree was copied from Linux, so every pnpm symlink under
``<DSH_HOME>/profiles/node_modules`` became an ordinary directory.  dsh-app-boot
only accepts a junction/symlink or its own packaged proxy record there and
aborts the launch, which surfaced as a bare ``RuntimeError`` about two seconds
into every QQ turn.  These checks pin both halves of the fix: the cache repair
and the sanitized stderr diagnostics.
"""
import asyncio
import json
import os
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from ai_runtime import runner  # noqa: E402


def _runtime(root: Path) -> Path:
    runtime = root / "runtime"
    binary = runtime / "dsh" / "node_modules" / ".bin" / "dsh"
    binary.parent.mkdir(parents=True, exist_ok=True)
    binary.write_text("", encoding="utf-8")
    (runtime / "dsh" / "profile.json").write_text(
        (REPO / "ai_runtime" / "dsh" / "profile.json").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    return runtime


def _plain_entry(path: Path, record: dict | None = None) -> Path:
    """A dereferenced pnpm package: a real directory, no moduleFallback record."""
    path.mkdir(parents=True, exist_ok=True)
    if record is not None:
        (path / "package.json").write_text(json.dumps(record), encoding="utf-8")
    return path


def _managed_entry(path: Path) -> Path:
    """A packaged dsh module proxy: real directory carrying its fallback record."""
    return _plain_entry(path, {
        "name": "fixture",
        "dsh": {"moduleFallback": {"targets": {"entry-0.js": "fixture"}}},
    })


def _junction(link: Path, target: Path) -> bool:
    link.parent.mkdir(parents=True, exist_ok=True)
    target.mkdir(parents=True, exist_ok=True)
    if os.name == "nt":
        done = subprocess.run(["cmd", "/c", "mklink", "/J", str(link), str(target)],
                              capture_output=True, text=True)
        return done.returncode == 0
    try:
        link.symlink_to(target, target_is_directory=True)
        return True
    except (OSError, NotImplementedError):
        return False


class RepairProfileCacheTest(unittest.TestCase):
    def test_migrated_real_directories_are_quarantined(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "harness"
            modules = home / "profiles" / "node_modules"
            _plain_entry(modules / "@deepseek-ai" / "dsh")
            _plain_entry(modules / "@deepseek-ai" / "dsh-fs")
            _plain_entry(modules / "zod")

            note = runner.repair_profile_cache(home)

            self.assertIn("3/3", note)
            self.assertFalse((home / "profiles").exists())
            self.assertTrue((home / "profiles.incompatible" / "node_modules" / "zod").is_dir())

    def test_proxy_record_entries_are_kept(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "harness"
            modules = home / "profiles" / "node_modules"
            _managed_entry(modules / "@deepseek-ai" / "dsh")

            self.assertEqual(runner.repair_profile_cache(home), "")
            self.assertTrue((home / "profiles" / "node_modules" / "@deepseek-ai" / "dsh").is_dir())

    def test_junction_entries_are_kept(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "harness"
            modules = home / "profiles" / "node_modules"
            installed = Path(tmp) / "installed" / "dsh"
            if not _junction(modules / "@deepseek-ai" / "dsh", installed):
                self.skipTest("junctions unavailable on this host")

            self.assertEqual(runner.repair_profile_cache(home), "")
            self.assertTrue((home / "profiles" / "node_modules" / "@deepseek-ai" / "dsh").is_dir())

    def test_one_stray_directory_next_to_a_healthy_cache_is_ignored(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "harness"
            modules = home / "profiles" / "node_modules"
            _managed_entry(modules / "@deepseek-ai" / "dsh")
            _plain_entry(modules / "leftover-package")

            self.assertEqual(runner.repair_profile_cache(home), "")
            self.assertTrue((home / "profiles").is_dir())

    def test_absent_cache_is_a_noop(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(runner.repair_profile_cache(Path(tmp) / "harness"), "")


class _FakeStdin:
    def __init__(self) -> None:
        self.messages: list[dict] = []

    def write(self, data: bytes) -> None:
        self.messages.append(json.loads(data.decode()))

    async def drain(self) -> None:
        return None


class _FakeStdout:
    def __init__(self, events: list[dict]) -> None:
        self.lines = [b"CSBOT:" + json.dumps(event).encode() + b"\n" for event in events]

    async def readline(self) -> bytes:
        return self.lines.pop(0) if self.lines else b""


class _FakeStderr:
    def __init__(self, chunks: list[bytes] | None = None) -> None:
        self.chunks = list(chunks or [])

    async def read(self, size: int = -1) -> bytes:
        return self.chunks.pop(0) if self.chunks else b""


class _FakeProcess:
    def __init__(self, events: list[dict], *, exit_code: int | None = 0,
                 stderr: list[bytes] | None = None) -> None:
        self.stdin = _FakeStdin()
        self.stdout = _FakeStdout(events)
        self.stderr = _FakeStderr(stderr)
        self.returncode: int | None = None
        self._exit_code = exit_code

    async def wait(self) -> int:
        self.returncode = self._exit_code
        return self._exit_code

    def kill(self) -> None:
        self.returncode = -9


class RunDshWindowsProfileCacheTest(unittest.IsolatedAsyncioTestCase):
    async def _run(self, tmp: str, process: _FakeProcess, captured: dict):
        root = Path(tmp)
        runtime = _runtime(root)
        state = root / "state"
        scope = "windows-cache-check"

        async def fake_exec(*args, **kwargs):
            captured["args"] = args
            captured["env"] = dict(kwargs.get("env") or {})
            return process

        async def dispatch(request):
            raise AssertionError("no tool call expected")

        with patch.object(runner, "RUNTIME", runtime), \
                patch.object(runner, "source_snapshot",
                             lambda: nullcontext(SimpleNamespace(root=None, guide="", files=()))), \
                patch.object(runner.asyncio, "create_subprocess_exec", fake_exec):
            return await runner.run_dsh(
                scope=scope, text="ping", context="ctx", model="deepseek-chat",
                endpoint="https://api.deepseek.com/v1", api_key="sk-fixture-000000",
                dispatch=dispatch, remember=False, state_root=state,
                enable_image_gen=False,
            ), state / "scopes" / scope / "harness"

    async def test_migrated_cache_is_repaired_before_the_turn_completes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "state" / "scopes" / "windows-cache-check" / "harness"
            _plain_entry(home / "profiles" / "node_modules" / "@deepseek-ai" / "dsh")
            captured: dict = {}
            process = _FakeProcess([
                {"type": "ready"},
                {"type": "complete", "reason": {"kind": "completed"},
                 "messages": [{"content": "pong"}], "tools": []},
            ])
            result, _ = await self._run(tmp, process, captured)

            self.assertEqual(result["messages"], [{"content": "pong"}])
            self.assertFalse((home / "profiles").exists())
            self.assertTrue((home / "profiles.incompatible").is_dir())
            self.assertEqual(process.stdin.messages[0]["type"], "start")

    async def test_exit_without_result_surfaces_redacted_stderr(self) -> None:
        crash = (
            b"Error: dsh: C:\\state\\profiles\\node_modules\\@deepseek-ai\\dsh exists and is not "
            b"a symlink or dsh-managed module proxy; remove it so dsh can manage the installation fallback\n"
            b"Authorization: Bearer sk-live-shouldneverleak123456\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            captured: dict = {}
            process = _FakeProcess([], exit_code=1, stderr=[crash])
            with self.assertLogs("ai_runtime.runner", level="ERROR") as logs:
                with self.assertRaises(RuntimeError) as caught:
                    await self._run(tmp, process, captured)

            message = str(caught.exception)
            self.assertIn("exists and is not a symlink", message)
            self.assertIn("[REDACTED]", message)
            self.assertNotIn("sk-live-shouldneverleak123456", message)
            self.assertIn("DSH process exited without a durable result", "\n".join(logs.output))


class SanitizeErrorSummaryTest(unittest.TestCase):
    def test_redacts_credentials_and_collapses_lines(self) -> None:
        exc = RuntimeError("boom\napi_key=secret-value\nAuthorization: Bearer abcdefghijkl")
        summary = runner.sanitize_error_summary(exc)

        self.assertTrue(summary.startswith("RuntimeError: boom "))
        self.assertNotIn("\n", summary)
        self.assertNotIn("secret-value", summary)
        self.assertNotIn("abcdefghijkl", summary)
        self.assertIn("[REDACTED]", summary)

    def test_is_bounded(self) -> None:
        summary = runner.sanitize_error_summary(RuntimeError("x" * 5000))
        self.assertLessEqual(len(summary), 300)


if __name__ == "__main__":
    unittest.main()
