"""离线单测：CSQAQ 通用工具（共享请求底座 + 双入口 + 文档可读性）。

不发真实外网请求、不连接数据库、不启动 NoneBot、不发 QQ 消息。
"""
from __future__ import annotations

import asyncio
import contextlib
import importlib.util
import json
import logging
import os
import shutil
import subprocess
import sys
import tempfile
import time
import types
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

try:
    import pytest
except ModuleNotFoundError:  # 允许直接 python checks/csqaq_tool_test.py
    pytest = None

ROOT = Path(__file__).parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ai_runtime import csdata, runner  # noqa: E402
from ai_runtime.data import DataBroker  # noqa: E402

TOKEN = "TEST-CSQAQ-TOKEN-7f3a9d"
OK_SEARCH = {"code": 200, "data": [{"id": "7310", "value": "M9 刺刀（★） | 多普勒 (崭新出厂)"}]}
OK_GOOD = {"code": 200, "data": {"goods_info": {"id": 7310, "name": "M9 刺刀（★） | 多普勒 (崭新出厂)"}}}
OK_BIND = {"code": 200, "msg": "success"}
OK_CHART = {"code": 200, "data": {"timestamp": [1, 2], "main_data": [100, 101], "num_data": [10, 9]}}
IP_MISMATCH = {
    "code": 400,
    "msg": "当前环境IP与账户所绑定的IP不符，你的环境IP:122.235.95.84",
}


class FakeContent:
    def __init__(self, body: bytes):
        self.body = body

    async def iter_chunked(self, size: int = 16384):
        for start in range(0, len(self.body), size):
            yield self.body[start : start + size]


class FakeResponse:
    def __init__(self, payload=None, *, status=200, text=None, body=None):
        self.status = status
        if body is not None:
            raw = body
        elif text is not None:
            raw = text.encode("utf-8")
        elif payload is not None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        else:
            raw = b""
        self.body = raw
        self._text = text if text is not None else raw.decode("utf-8", errors="replace")
        self.content = FakeContent(raw)

    async def text(self):
        return self._text

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class FakeSession:
    def __init__(self, router):
        self.router = router
        self.calls = []
        self.times = []

    def request(self, method, url, **kwargs):
        self.calls.append((method.upper(), url, kwargs))
        self.times.append(time.monotonic())
        return self.router(method.upper(), url, kwargs)


class Router:
    def __init__(self, *steps):
        self.steps = list(steps)

    def __call__(self, method, url, kwargs):
        assert self.steps, f"unexpected extra request {method} {url}"
        expect, response = self.steps.pop(0)
        assert expect in url, f"expected {expect!r} in {url!r}"
        if isinstance(response, Exception):
            raise response
        return response if isinstance(response, FakeResponse) else FakeResponse(response)


class FakeDriver:
    def __init__(self):
        self.startup = []

    def on_startup(self, fn):
        self.startup.append(fn)
        return fn


class FakeScheduler:
    def scheduled_job(self, *args, **kwargs):
        return lambda fn: fn


class FakeGoodsInfo:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)


class FakeMemberGoods:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)


def _stub_nonebot():
    class Matcher:
        def __init__(self):
            self.finish = AsyncMock()

        def handle(self):
            return lambda fn: fn

    class Message(list):
        pass

    class MessageEvent:
        pass

    class MessageSegment:
        pass

    nb = types.ModuleType("nonebot")
    nb.logger = logging.getLogger("market-csqaq-test")
    nb.get_plugin_config = lambda cls: SimpleNamespace(cs_group_list=[], csqaq_api=TOKEN)
    nb.get_driver = lambda: FakeDriver()
    nb.get_bot = lambda: None
    nb.on_command = lambda *a, **k: Matcher()
    nb.require = lambda name: (
        SimpleNamespace(scheduler=FakeScheduler())
        if name == "nonebot_plugin_apscheduler"
        else None
    )
    sys.modules["nonebot"] = nb

    plugin = types.ModuleType("nonebot.plugin")
    plugin.PluginMetadata = lambda **kwargs: None
    sys.modules["nonebot.plugin"] = plugin

    params = types.ModuleType("nonebot.params")
    params.CommandArg = object
    sys.modules["nonebot.params"] = params

    perm = types.ModuleType("nonebot.permission")
    perm.SUPERUSER = object()
    sys.modules["nonebot.permission"] = perm

    for name in ("nonebot.adapters", "nonebot.adapters.onebot"):
        sys.modules[name] = types.ModuleType(name)
    ob11 = types.ModuleType("nonebot.adapters.onebot.v11")
    ob11.Message = Message
    ob11.MessageEvent = MessageEvent
    ob11.MessageSegment = MessageSegment
    sys.modules["nonebot.adapters.onebot.v11"] = ob11


def _stub_plugins():
    plugins = types.ModuleType("plugins")
    plugins.__path__ = [str(ROOT / "plugins")]
    sys.modules["plugins"] = plugins

    utils = types.ModuleType("plugins.utils")
    utils.goods_dir = ROOT / "imgs"
    utils.async_session_factory = None
    utils.get_session = lambda: None
    utils.path_to_file_url = lambda path: Path(path).as_uri()
    utils.screenshot_html_content_to_png = AsyncMock()
    sys.modules["plugins.utils"] = utils

    models = types.ModuleType("plugins.models")
    models.GoodsInfo = FakeGoodsInfo
    models.MemberGoods = FakeMemberGoods
    sys.modules["plugins.models"] = models


def load_market():
    _stub_nonebot()
    _stub_plugins()
    spec = importlib.util.spec_from_file_location(
        "plugins.market",
        ROOT / "plugins/market/__init__.py",
        submodule_search_locations=[str(ROOT / "plugins/market")],
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules["plugins.market"] = module
    spec.loader.exec_module(module)
    return module


def _reset(module, session, *, interval=0.01, backoff=0.01, limit=256 * 1024):
    module.get_session = lambda: session
    module._last_auto_bind_at = None
    module._bind_lock = asyncio.Lock()
    module._last_csqaq_request_at = None
    module._csqaq_throttle_lock = asyncio.Lock()
    module.CSQAQ_REBIND_COOLDOWN = 30.0
    module.CSQAQ_MIN_REQUEST_INTERVAL = interval
    module.CSQAQ_429_BACKOFF = backoff
    module.CSQAQ_429_MAX_RETRIES = 1
    module.CSQAQ_API_TIMEOUT = 8.0
    module.CSQAQ_API_MAX_RESPONSE_BYTES = limit


@contextlib.contextmanager
def logs(module, level=logging.DEBUG):
    records = []

    class Handler(logging.Handler):
        def emit(self, record):
            records.append(record)

    handler = Handler()
    old_level = module.logger.level
    module.logger.addHandler(handler)
    module.logger.setLevel(level)
    try:
        yield records
    finally:
        module.logger.removeHandler(handler)
        module.logger.setLevel(old_level)


if pytest is not None:
    @pytest.fixture(scope="module")
    def module():
        cwd = Path.cwd()
        try:
            os.chdir(ROOT)
            return load_market()
        finally:
            os.chdir(cwd)


def test_get_and_post_auto_sign_and_fix_origin(module):
    session = FakeSession(Router(
        ("/search/suggest", OK_SEARCH),
        ("/info/chart", OK_CHART),
    ))
    _reset(module, session)

    async def run():
        first = await module.csqaq_api_call(
            "GET", "/api/v1/search/suggest", params={"text": "M9 Doppler"})
        second = await module.csqaq_api_call(
            "POST", "/api/v1/info/chart",
            body={"good_id": 7310, "key": "sell_price", "platform": 1,
                  "period": 30, "style": "all_style"})
        return first, second

    first, second = asyncio.run(run())
    assert first["code"] == 200 and second["data"]["main_data"] == [100, 101]
    assert [call[0] for call in session.calls] == ["GET", "POST"]
    assert session.calls[0][1] == "https://api.csqaq.com/api/v1/search/suggest"
    assert session.calls[1][1] == "https://api.csqaq.com/api/v1/info/chart"
    assert session.calls[0][2]["params"] == {"text": "M9 Doppler"}
    assert session.calls[0][2]["headers"] is module.headers
    assert session.calls[0][2]["headers"]["ApiToken"] == TOKEN
    assert session.calls[0][2]["timeout"] == module.CSQAQ_API_TIMEOUT
    assert json.loads(session.calls[1][2]["data"])["good_id"] == 7310
    assert json.loads(session.calls[1][2]["data"])["key"] == "sell_price"


def test_wrapper_and_market_share_the_same_throttle_lock(module):
    session = FakeSession(Router(
        ("/info/good", OK_GOOD),
        ("/search/suggest", OK_SEARCH),
    ))
    _reset(module, session, interval=0.06)

    async def run():
        # AI tool entry and market's own business entry both go through the
        # module-level throttle state, so they cannot burst past 1 QPS together.
        await module.csqaq_api_call("GET", "/api/v1/info/good", params={"id": 7310})
        await module._csqaq_request(
            "GET", module.CSQAQ_API_BASE + "/api/v1/search/suggest", params={"text": "ak"})

    asyncio.run(run())
    assert len(session.calls) == 2
    gap = session.times[1] - session.times[0]
    assert gap >= 0.05, gap


def test_wrapper_reuses_429_retry_core(module):
    session = FakeSession(Router(
        ("/search/suggest", FakeResponse(status=429, text="<html>429</html>")),
        ("/search/suggest", OK_SEARCH),
    ))
    _reset(module, session, backoff=0.05)

    payload = asyncio.run(module.csqaq_api_call(
        "GET", "/api/v1/search/suggest", params={"text": "ak"}))
    assert payload["code"] == 200
    assert len(session.calls) == 2
    assert session.times[1] - session.times[0] >= 0.04


def test_wrapper_reuses_ip_mismatch_rebind_and_retries(module):
    session = FakeSession(Router(
        ("/search/suggest", IP_MISMATCH),
        ("/sys/bind_local_ip", OK_BIND),
        ("/search/suggest", OK_SEARCH),
    ))
    _reset(module, session)

    payload = asyncio.run(module.csqaq_api_call(
        "GET", "/api/v1/search/suggest", params={"text": "ak"}))
    assert payload == OK_SEARCH
    assert [call[1].split("/api/v1")[1] for call in session.calls] == [
        "/search/suggest", "/sys/bind_local_ip", "/search/suggest"]
    assert session.calls[0][2]["headers"] is module.headers
    assert session.calls[1][2]["headers"] is module.headers


def test_path_guard_blocks_ssrf_and_allows_any_legal_api_path(module):
    session = FakeSession(Router(
        ("/api/v1/some/unlisted/endpoint", OK_SEARCH),
    ))
    _reset(module, session)
    invalid = [
        "",
        "api/v1/info/good",
        "/v1/info/good",
        "/api/../secret",
        "/api/v1/x?url=https://evil.example",
        "/api/v1/x@evil.example",
        "/api/v1/x\nX-Test: 1",
        "/api/v1/x%0d%0aX-Test:1",
        "/api/v1/\x00x",
    ]

    async def run():
        for path in invalid:
            try:
                await module.csqaq_api_call("GET", path)
            except ValueError:
                continue
            raise AssertionError(f"path accepted unexpectedly: {path!r}")
        for kwargs in ({"params": []}, {"body": []}):
            try:
                await module.csqaq_api_call("GET", "/api/v1/info/good", **kwargs)
            except ValueError:
                continue
            raise AssertionError(f"non-object payload accepted: {kwargs!r}")
        return await module.csqaq_api_call("GET", "/api/v1/some/unlisted/endpoint")

    payload = asyncio.run(run())
    assert payload == OK_SEARCH
    assert len(session.calls) == 1
    assert session.calls[0][1] == "https://api.csqaq.com/api/v1/some/unlisted/endpoint"


def test_response_and_errors_never_expose_api_token(module):
    leak = {
        "code": 200,
        "msg": f"upstream echoed {TOKEN}",
        "data": {"nested": [f"token={TOKEN}"]},
    }
    session = FakeSession(Router(
        ("/search/suggest", leak),
        ("/info/good", RuntimeError(f"transport failed with {TOKEN}")),
    ))
    _reset(module, session)

    async def run():
        first = await module.csqaq_api_call("GET", "/api/v1/search/suggest")
        second = await module.csqaq_api_call("GET", "/api/v1/info/good")
        return first, second

    with logs(module) as records:
        first, second = asyncio.run(run())
    combined = json.dumps([first, second], ensure_ascii=False)
    assert TOKEN not in combined
    assert first["data"]["nested"][0] == "token=[REDACTED]"
    assert second["ok"] is False and second["code"] is None
    assert not any(TOKEN in record.getMessage() for record in records)


def test_oversized_response_is_marked_truncated(module):
    huge = {"code": 200, "msg": "ok", "data": {"rows": ["x" * 200 for _ in range(5)]}}
    session = FakeSession(Router(("/search/suggest", huge)))
    _reset(module, session, limit=80)

    payload = asyncio.run(module.csqaq_api_call("GET", "/api/v1/search/suggest"))
    assert payload["truncated"] is True
    assert payload["hint"]
    assert len(json.dumps(payload, ensure_ascii=False).encode("utf-8")) < 1024
    assert "x" * 200 not in json.dumps(payload, ensure_ascii=False)


def test_csdata_sdk_and_host_broker_route_to_csqaq(module):
    captured = {}

    def fake_request(payload):
        captured.update(payload)
        return {"ok": True}

    with patch.object(csdata, "_request", side_effect=fake_request):
        sdk_result = csdata.call(
            "csqaq_api", method="POST", path="/api/v1/info/chart",
            body={"good_id": 7310, "key": "sell_price", "platform": 1,
                  "period": 30, "style": "all_style"})
    assert sdk_result == {"ok": True}
    assert captured == {
        "method": "call",
        "name": "csqaq_api",
        "params": {
            "method": "POST",
            "path": "/api/v1/info/chart",
            "body": {"good_id": 7310, "key": "sell_price", "platform": 1,
                     "period": 30, "style": "all_style"},
        },
    }

    session = FakeSession(Router(("/info/good", OK_GOOD)))
    _reset(module, session)
    broker = DataBroker(None, "832126798")
    result = asyncio.run(broker.call(
        "csqaq_api", {"method": "GET", "path": "/api/v1/info/good", "params": {"id": 7310}}))
    assert result == OK_GOOD
    assert session.calls[0][1] == "https://api.csqaq.com/api/v1/info/good"
    assert session.calls[0][2]["headers"]["ApiToken"] == TOKEN


def test_runner_rpc_calls_host_and_copies_csqaq_doc(module):
    async def run():
        captured = {}

        async def fake_daemon(**kwargs):
            captured.update(kwargs)
            return {"messages": [], "tools": [], "reason": {"kind": "completed"}}

        async def fake_dispatch(request):
            return {}

        class SandboxStub:
            def __init__(self, *args, **kwargs):
                pass

            async def run(self, code):
                return {"stdout": ""}

        with tempfile.TemporaryDirectory() as tmp:
            state_root = Path(tmp)
            with contextlib.ExitStack() as stack:
                stack.enter_context(
                    patch.object(runner, "resolve_dsh_mode", return_value="daemon"))
                stack.enter_context(
                    patch.object(runner, "_run_daemon_turn", side_effect=fake_daemon))
                stack.enter_context(
                    patch.object(runner, "source_snapshot",
                                 lambda: contextlib.nullcontext(
                                     SimpleNamespace(root=None, guide="", files=()))))
                stack.enter_context(
                    patch.object(runner, "resolve_openai_fallback", return_value=None))
                stack.enter_context(
                    patch("ai_runtime.sandbox.ScriptSandbox", SandboxStub))
                host = AsyncMock(return_value=OK_GOOD)
                stack.enter_context(patch.object(runner, "csqaq_api_call", host))
                await runner.run_dsh(
                    scope="rpc-check", text="hi", context="", model="gpt-6.2-sol",
                    endpoint="https://api.openai.com/v1", api_key="sk-fixture",
                    dispatch=fake_dispatch, remember=False, state_root=state_root,
                )
                result = await captured["dispatch_rpc"]({
                    "id": "csqaq-1", "method": "csqaq_api", "apiMethod": "GET",
                    "path": "/api/v1/info/good", "params": {"id": 7310},
                })
                workspace_doc = (state_root / "scopes" / "rpc-check"
                                 / "workspace" / "CSQAQ.md")
                assert workspace_doc.is_file()
                assert workspace_doc.read_text(encoding="utf-8") == (
                    ROOT / "ai_runtime" / "CSQAQ.md").read_text(encoding="utf-8")
                host.assert_awaited_once_with(
                    method="GET", path="/api/v1/info/good",
                    params={"id": 7310}, body=None)
                assert result["result"] == OK_GOOD

    asyncio.run(run())


def test_bridge_daemon_register_tool_and_runner_dispatches_it(module):
    bridge = (ROOT / "ai_runtime/dsh/bridge.mjs").read_text(encoding="utf-8")
    daemon = (ROOT / "ai_runtime/dsh/daemon-bridge.mjs").read_text(encoding="utf-8")
    runner = (ROOT / "ai_runtime/runner.py").read_text(encoding="utf-8")

    assert "name:'csqaq_api'" in bridge
    assert "rpc('csqaq_api'" in bridge
    assert "apiMethod: args.method ?? 'GET'" in bridge
    assert "if(!req.memoryOnly) allow.add('csqaq_api')" in bridge
    assert "Read CSQAQ.md first" in bridge

    assert "name: 'csqaq_api'" in daemon
    assert "rpc(turn, 'csqaq_api'" in daemon
    assert "apiMethod: args.method ?? 'GET'" in daemon
    assert "this.allow.add('csqaq_api')" in daemon
    assert "Read CSQAQ.md first" in daemon

    assert "elif event['method']=='csqaq_api':" in runner
    assert "method=event.get('apiMethod','GET')" in runner
    assert "value=await csqaq_api_call(" in runner
    assert "for filename in (\"DATA.md\",\"CSQAQ.md\"):" in runner

    node = shutil.which("node")
    assert node, "node is required to syntax-check the DSH bridges"
    for relative in ("ai_runtime/dsh/bridge.mjs", "ai_runtime/dsh/daemon-bridge.mjs"):
        completed = subprocess.run(
            [node, "--check", str(ROOT / relative)],
            cwd=ROOT, capture_output=True, text=True, timeout=30)
        assert completed.returncode == 0, completed.stderr


def test_csqa_doc_exists_and_is_copied_for_read(module):
    runtime = ROOT / "ai_runtime"
    doc_path = runtime / "CSQAQ.md"
    data_path = runtime / "DATA.md"
    runner = (runtime / "runner.py").read_text(encoding="utf-8")
    assert doc_path.is_file()
    doc = doc_path.read_text(encoding="utf-8")
    data = data_path.read_text(encoding="utf-8")
    assert doc_path.stat().st_size < 32 * 1024

    for needle in (
        "/api/v1/search/suggest",
        "/api/v1/info/good",
        "/api/v1/goods/getPriceByMarketHashName",
        "/api/v1/info/chart",
        "/api/v1/current_data",
        "/api/v1/sub_data",
        "/api/v1/sub/kline",
        "/api/v1/info/get_rank_list",
        "/api/v1/info/good/statistic",
        "/api/v1/info/exchange_detail",
        "/api/v1/info/vol_data_info",
        'csdata.call("csqaq_api"',
        "ApiToken",
        "truncated",
    ):
        assert needle in doc, needle

    assert "CSQAQ.md" in data
    assert 'csdata.call("csqaq_api"' in data
    # Every turn copies CSQAQ.md next to DATA.md; the borrowed birthday
    # workspace gets the same file, so the read guard sees it as in-workspace.
    assert 'for filename in ("DATA.md","CSQAQ.md"):' in runner
    assert 'for name in ("DATA.md","CSQAQ.md","SOURCE.md"):' in runner
    assert "shutil.copyfile(source,workspace/filename)" in runner


def main():
    cwd = Path.cwd()
    try:
        os.chdir(ROOT)
        module = load_market()
        tests = [
            test_get_and_post_auto_sign_and_fix_origin,
            test_wrapper_and_market_share_the_same_throttle_lock,
            test_wrapper_reuses_429_retry_core,
            test_wrapper_reuses_ip_mismatch_rebind_and_retries,
            test_path_guard_blocks_ssrf_and_allows_any_legal_api_path,
            test_response_and_errors_never_expose_api_token,
            test_oversized_response_is_marked_truncated,
            test_csdata_sdk_and_host_broker_route_to_csqaq,
            test_runner_rpc_calls_host_and_copies_csqaq_doc,
            test_bridge_daemon_register_tool_and_runner_dispatches_it,
            test_csqa_doc_exists_and_is_copied_for_read,
        ]
        for test in tests:
            test(module)
            print(f"ok {test.__name__}")
        print(f"PASS: {len(tests)} csqaq tool checks")
    finally:
        os.chdir(cwd)


if __name__ == "__main__":
    main()
