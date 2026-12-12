"""离线单测：运行时 ERROR -> Matrix 告警 Sink 与静默 warning 升格。

覆盖：指纹去重与冷却合并、有界队列防阻塞、投递失败不递归不抛异常、敏感
字段脱敏、长度截断、未配置 URL 静默跳过、``forward.py`` 升格 ``logger.error``。

全部使用本地 mock poster / 假日志对象，不发真实 HTTP、不发 QQ 消息、不读
生产凭据。
"""
from __future__ import annotations

import contextlib
import importlib.util
import io
import os
import sys
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(ROOT))


def load_module(name: str, relative_path: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / relative_path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


ALERT = load_module("csbot_error_alert_under_test", "plugins/utils/error_alert.py")
FORWARD = load_module("csbot_forward_error_upgrade_under_test", "plugins/utils/forward.py")


def loguru_message(message, *, name="plugins.demo", function="run", exc_type=""):
    exception = None
    if exc_type:
        cls = type(exc_type, (Exception,), {})
        exception = SimpleNamespace(type=cls, value=cls("boom"))
    return SimpleNamespace(
        record={
            "message": message,
            "name": name,
            "function": function,
            "exception": exception,
        }
    )


class Poster:
    def __init__(self, fail: bool = False):
        self.calls: list[tuple[str, dict, float]] = []
        self.fail = fail

    def __call__(self, url: str, payload: dict, timeout: float) -> None:
        self.calls.append((url, dict(payload), timeout))
        if self.fail:
            raise RuntimeError("hub down")


class Clock:
    def __init__(self, now: float = 1000.0):
        self.now = now

    def __call__(self) -> float:
        return self.now


def make_sink(poster=None, *, clock=None, cooldown=600.0, queue_size=64, start=True):
    sink = ALERT.ErrorAlertSink(
        "http://127.0.0.1:32120/notify",
        room="csbot",
        cooldown_sec=cooldown,
        mention="@csbot",
        poster=poster or Poster(),
        clock=clock or Clock(),
        queue_size=queue_size,
    )
    if start:
        sink.start()
    return sink


class SanitizeTest(unittest.TestCase):
    def test_bearer_token_masked(self):
        text = ALERT.sanitize_secrets("Authorization: Bearer abcDEF1234567890")
        self.assertNotIn("abcDEF1234567890", text)
        self.assertIn("Bearer ***", text)

    def test_key_value_secrets_masked(self):
        text = ALERT.sanitize_secrets(
            "login failed password=hunter2 token=abc.def api_key: sk-live-123456789"
        )
        self.assertNotIn("hunter2", text)
        self.assertNotIn("abc.def", text)
        self.assertNotIn("sk-live-123456789", text)
        self.assertEqual(text.count("***"), 3)

    def test_database_dsn_masked(self):
        text = ALERT.sanitize_secrets(
            "connect postgresql+asyncpg://csbot:SuperSecret@db.example:5432/csbot failed"
        )
        self.assertNotIn("SuperSecret", text)
        self.assertNotIn("csbot:SuperSecret", text)
        self.assertIn("postgresql+asyncpg://***", text)

    def test_url_credentials_masked(self):
        text = ALERT.sanitize_secrets("GET https://user:passwd@example.com/api failed")
        self.assertNotIn("passwd", text)
        self.assertIn("https://***@example.com/api", text)

    def test_plain_error_text_kept(self):
        text = "读取群 12345 消息超时（第 3 次）"
        self.assertEqual(ALERT.sanitize_secrets(text), text)


class FingerprintTest(unittest.TestCase):
    def test_dynamic_values_are_normalized(self):
        first = ALERT.build_fingerprint(
            "plugins.cs_ai", "handle", "TimeoutError",
            "request 8f14e45fceea167a failed for user 12345",
        )
        second = ALERT.build_fingerprint(
            "plugins.cs_ai", "handle", "TimeoutError",
            "request 9a0364b9e99bb480 failed for user 99999",
        )
        self.assertEqual(first, second)

    def test_location_and_type_change_fingerprint(self):
        base = ALERT.build_fingerprint("plugins.cs_ai", "handle", "TimeoutError", "boom")
        self.assertNotEqual(base, ALERT.build_fingerprint("plugins.cs_ai", "other", "TimeoutError", "boom"))
        self.assertNotEqual(base, ALERT.build_fingerprint("plugins.cs_ai", "handle", "ValueError", "boom"))
        self.assertNotEqual(base, ALERT.build_fingerprint("plugins.cs_db", "handle", "TimeoutError", "boom"))


class AlertTextTest(unittest.TestCase):
    def test_long_message_truncated_to_limit(self):
        text = ALERT.build_alert_text(
            "@csbot", "plugins.cs_ai.handler", "handle", "RuntimeError", "异常详情" * 1000
        )
        self.assertLessEqual(len(text), ALERT.MAX_ALERT_CHARS)
        self.assertTrue(text.startswith("@csbot **CSBot ERROR**"))
        self.assertIn("位置：", text)

    def test_custom_limit_respected(self):
        text = ALERT.build_alert_text(
            "@csbot", "m.f", "f", "E", "x" * 500, max_chars=120
        )
        self.assertLessEqual(len(text), 120)

    def test_merge_note_and_optional_mention(self):
        text = ALERT.build_alert_text("@csbot", "m", "f", "E", "boom", merged=3)
        self.assertIn("冷却期内合并 3 次", text)
        without = ALERT.build_alert_text("", "m", "f", "E", "boom")
        self.assertFalse(without.startswith("@csbot"))
        self.assertNotIn("合并 0 次", without)

    def test_multiline_message_compacted(self):
        text = ALERT.build_alert_text("@csbot", "m", "f", "", "第一行\n第二行\t第三行")
        self.assertEqual(text.count("\n"), 2)
        self.assertIn("第一行 第二行 第三行", text)

    def test_secret_masked_in_alert(self):
        text = ALERT.build_alert_text(
            "@csbot", "m", "f", "AuthError",
            "token=abcdef123456 rejected for postgres://u:p@db/x",
        )
        self.assertNotIn("abcdef123456", text)
        self.assertNotIn("u:p@db", text)


class QueueTest(unittest.TestCase):
    def test_bounded_queue_drops_without_blocking(self):
        sink = make_sink(start=False, queue_size=2)
        started = time.monotonic()
        for index in range(10):
            sink.handle(loguru_message(f"err {index}", function=f"f{index}"))
        elapsed = time.monotonic() - started
        self.assertLess(elapsed, 1.0)
        stats = sink.stats
        self.assertEqual(stats["queued"], 2)
        self.assertEqual(stats["dropped"], 8)

    def test_bad_record_ignored(self):
        sink = make_sink(start=False)
        sink.handle(object())
        sink.handle(SimpleNamespace(record=None))
        self.assertEqual(sink.stats["queued"], 0)
        self.assertEqual(sink.stats["dropped"], 0)

    def test_exception_type_and_empty_message(self):
        sink = make_sink(start=False)
        sink.handle(loguru_message("", function="f", exc_type="ConnectError"))
        event = sink._queue.get_nowait()
        sink._queue.task_done()
        self.assertEqual(event.exc_type, "ConnectError")
        self.assertEqual(event.message, "boom")


class CooldownTest(unittest.TestCase):
    def test_same_fingerprint_merged_then_reported(self):
        clock = Clock()
        poster = Poster()
        sink = make_sink(poster, clock=clock)
        try:
            sink.handle(loguru_message("上游超时", function="send"))
            self.assertTrue(sink.flush())
            self.assertEqual(len(poster.calls), 1)

            clock.now += 10
            sink.handle(loguru_message("上游超时", function="send"))
            self.assertTrue(sink.flush())
            self.assertEqual(len(poster.calls), 1)
            self.assertEqual(sink.stats["suppressed"], 1)

            clock.now += 601
            sink.handle(loguru_message("上游超时", function="send"))
            self.assertTrue(sink.flush())
            self.assertEqual(len(poster.calls), 2)
            self.assertIn("冷却期内合并 1 次", poster.calls[1][1]["text"])
        finally:
            sink.close()

    def test_different_fingerprints_both_sent(self):
        clock = Clock()
        poster = Poster()
        sink = make_sink(poster, clock=clock)
        try:
            sink.handle(loguru_message("超时", function="first"))
            sink.handle(loguru_message("超时", function="second"))
            self.assertTrue(sink.flush())
            self.assertEqual(len(poster.calls), 2)
            self.assertEqual(sink.stats["suppressed"], 0)
        finally:
            sink.close()

    def test_addresses_are_normalized_for_merging(self):
        clock = Clock()
        poster = Poster()
        sink = make_sink(poster, clock=clock)
        try:
            sink.handle(loguru_message("bot 12345 not found", function="send"))
            clock.now += 1
            sink.handle(loguru_message("bot 67890 not found", function="send"))
            self.assertTrue(sink.flush())
            self.assertEqual(len(poster.calls), 1)
        finally:
            sink.close()


class DeliveryTest(unittest.TestCase):
    def test_success_payload_contract(self):
        poster = Poster()
        sink = make_sink(poster)
        try:
            sink.handle(loguru_message("boom", name="plugins.cs_ai", function="run"))
            self.assertTrue(sink.flush())
            self.assertEqual(len(poster.calls), 1)
            url, payload, timeout = poster.calls[0]
            self.assertEqual(url, "http://127.0.0.1:32120/notify")
            self.assertEqual(set(payload), {"room", "text"})
            self.assertEqual(payload["room"], "csbot")
            self.assertTrue(payload["text"].startswith("@csbot"))
            self.assertLessEqual(timeout, 3.0)
            self.assertEqual(sink.stats["sent"], 1)
        finally:
            sink.close()

    def test_failure_swallowed_without_recursion(self):
        poster = Poster(fail=True)
        sink = make_sink(poster)
        stderr = io.StringIO()
        try:
            with contextlib.redirect_stderr(stderr):
                sink.handle(loguru_message("boom", function="run"))
                self.assertTrue(sink.flush())
            stats = sink.stats
            self.assertEqual(stats["delivery_failures"], 1)
            self.assertEqual(stats["sent"], 0)
            self.assertEqual(stats["queued"], 0)
            self.assertEqual(stats["suppressed"], 0)
            self.assertIn("delivery failed", stderr.getvalue())
            self.assertNotIn("hub down", stderr.getvalue())
        finally:
            sink.close()

    def test_module_does_not_use_loguru(self):
        # Sink 模块本身不导入 Loguru，投递失败不可能回到 logger.error 造成递归。
        self.assertFalse(hasattr(ALERT, "logger"))
        self.assertFalse(hasattr(ALERT, "loguru"))


class InstallTest(unittest.TestCase):
    def test_empty_url_is_silently_skipped(self):
        with patch.dict(os.environ, {"CSBOT_ERROR_ALERT_URL": ""}):
            self.assertIsNone(ALERT.install_error_alert_sink())

    def test_missing_url_is_silently_skipped(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("CSBOT_ERROR_ALERT_URL", None)
            self.assertIsNone(ALERT.install_error_alert_sink())
            self.assertIsNone(ALERT._installed_sink)


class _Recorder:
    def __init__(self):
        self.calls: list[tuple[str, str]] = []

    def warning(self, message, *args, **kwargs):
        self.calls.append(("warning", str(message)))

    def error(self, message, *args, **kwargs):
        self.calls.append(("error", str(message)))


class _FailForwardBot:
    self_id = "999"

    async def call_api(self, api, **kwargs):
        raise RuntimeError("qq upstream timeout")

    async def send_group_msg(self, *, group_id, message):
        return {"message_id": 4343}


class _OkForwardBot:
    self_id = "999"

    async def call_api(self, api, **kwargs):
        return {"message_id": 4242}

    async def send_group_msg(self, *, group_id, message):
        return {"message_id": 4343}


class ForwardUpgradeTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self._original_logger = FORWARD.logger
        self.recorder = _Recorder()
        FORWARD.logger = self.recorder

    def tearDown(self):
        FORWARD.logger = self._original_logger

    @staticmethod
    def _long_text():
        return "\n".join(f"第{i}行 " + "很长的内容" * 40 for i in range(8))

    async def test_forward_failure_logs_error_and_returns_false(self):
        ok, result = await FORWARD.send_long_group_text(
            _FailForwardBot(), "123", self._long_text(), title="CSBot 日报"
        )
        self.assertFalse(ok)
        self.assertIsNone(result)
        levels = [level for level, _ in self.recorder.calls]
        self.assertEqual(levels, ["error"])
        self.assertIn("合并转发发送失败", self.recorder.calls[0][1])

    async def test_fallback_still_sends_directly_after_error(self):
        result = await FORWARD.send_or_forward_group_text(
            _FailForwardBot(), "123", self._long_text(), title="CSBot 周报"
        )
        self.assertEqual(result["message_id"], 4343)
        levels = [level for level, _ in self.recorder.calls]
        self.assertEqual(levels, ["error"])
        self.assertNotIn("warning", levels)

    async def test_success_does_not_log_error(self):
        result = await FORWARD.send_or_forward_group_text(
            _OkForwardBot(), "123", self._long_text(), title="CSBot 日报"
        )
        self.assertEqual(result["message_id"], 4242)
        self.assertEqual(self.recorder.calls, [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
