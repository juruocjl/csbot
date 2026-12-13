"""离线单测：market csqaq 统一 aiohttp 出口绑定 + “IP不符”自动重绑重试。

不发起任何真实网络请求、不连接数据库；nonebot 与插件依赖全部用内存桩替代。
"""
import asyncio
import contextlib
import importlib.util
import json
import logging
import os
import sys
import tempfile
import time
import types
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

try:
    import pytest
except ModuleNotFoundError:  # 允许不装 pytest 时直接 python 自跑 main()
    pytest = None

ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(ROOT))

IP_MISMATCH = {
    "code": 400,
    "msg": "当前环境IP与账户所绑定的IP不符，你的环境IP:122.235.95.84",
}
OK_SEARCH = {"code": 200, "data": [{"id": 1, "value": "AK-47 | Redline"}]}
OK_BIND = {"code": 200, "msg": "success"}


class FakeResponse:
    def __init__(self, payload=None, *, status=200, text="", body=b""):
        self.status = status
        self._payload = payload
        self._text = text
        self._body = body

    async def json(self, content_type=None):
        if isinstance(self._payload, Exception):
            raise self._payload
        return self._payload

    async def text(self):
        if self._text:
            return self._text
        if isinstance(self._payload, Exception):
            return ""
        if isinstance(self._payload, str):
            return self._payload
        return json.dumps(self._payload, ensure_ascii=False)

    async def read(self):
        return self._body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class FakeSession:
    """记录每一次请求的 session 替身，验证绑定与业务请求共用同一出口。"""

    def __init__(self, router):
        self.router = router
        self.calls = []
        self.times = []

    def request(self, method, url, **kwargs):
        self.calls.append((method.upper(), url, kwargs))
        self.times.append(time.monotonic())
        return self.router(method.upper(), url, kwargs)

    def post(self, url, **kwargs):
        return self.request("POST", url, **kwargs)

    def get(self, url, **kwargs):
        return self.request("GET", url, **kwargs)


class Router:
    """按序返回预置响应，并校验请求命中的 URL 片段。"""

    def __init__(self, *steps):
        self.steps = list(steps)

    def __call__(self, method, url, kwargs):
        assert self.steps, f"unexpected extra request {method} {url}"
        expect, response = self.steps.pop(0)
        assert expect in url, f"expected {expect!r} in {url!r}"
        return response if isinstance(response, FakeResponse) else FakeResponse(response)


def _bind_calls(session):
    return [call for call in session.calls if call[1].endswith("/sys/bind_local_ip")]


def _business_calls(session):
    return [call for call in session.calls if not call[1].endswith("/sys/bind_local_ip")]


def _reset(module, session, *, interval=0.01, backoff=0.01):
    module.get_session = lambda: session
    module._last_auto_bind_at = None
    module._bind_lock = asyncio.Lock()
    module._last_csqaq_request_at = None
    module._csqaq_throttle_lock = asyncio.Lock()
    module.CSQAQ_REBIND_COOLDOWN = 30.0
    module.CSQAQ_MIN_REQUEST_INTERVAL = interval
    module.CSQAQ_429_BACKOFF = backoff
    module.CSQAQ_429_MAX_RETRIES = 1


def _gaps(session):
    return [later - earlier for earlier, later in zip(session.times, session.times[1:])]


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


def _stub_nonebot(driver):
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
    nb.logger = logging.getLogger("market-test")
    nb.get_plugin_config = lambda cls: SimpleNamespace(
        cs_group_list=[], csqaq_api="TEST-TOKEN")
    nb.get_driver = lambda: driver
    nb.get_bot = lambda: None
    nb.on_command = lambda *a, **k: Matcher()
    nb.require = lambda name: (
        SimpleNamespace(scheduler=FakeScheduler())
        if name == "nonebot_plugin_apscheduler" else None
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

    ai_runtime = types.ModuleType("ai_runtime")
    ai_runtime.__path__ = []
    sys.modules["ai_runtime"] = ai_runtime
    image_archive = types.ModuleType("ai_runtime.image_archive")
    image_archive.image_segment = lambda image: image
    sys.modules["ai_runtime.image_archive"] = image_archive


def load_market():
    driver = FakeDriver()
    _stub_nonebot(driver)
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


if pytest is not None:
    @pytest.fixture(scope="module")
    def module():
        """供 pytest 收集；本文件同时保留 ``python market_ip_rebind_test.py`` 自跑入口。"""
        cwd = Path.cwd()
        try:
            os.chdir(ROOT)
            return load_market()
        finally:
            os.chdir(cwd)


# --------------------------------------------------------------------------- #
# 用例
# --------------------------------------------------------------------------- #

def test_csqaq_throttle_defaults_are_qps_safe(module):
    assert module.CSQAQ_MIN_REQUEST_INTERVAL >= 1.0
    assert module.CSQAQ_429_MAX_RETRIES >= 1
    assert module.CSQAQ_429_BACKOFF > 0


def test_ip_mismatch_detector(module):
    assert module._is_csqaq_ip_mismatch(IP_MISMATCH)
    assert module._is_csqaq_ip_mismatch({"code": 500, "msg": "IP不符"})
    assert module._is_csqaq_ip_mismatch({"code": 500, "msg": "登录IP与绑定不符"})
    assert not module._is_csqaq_ip_mismatch({"code": 400, "msg": "参数错误"})
    assert not module._is_csqaq_ip_mismatch({"code": 200, "msg": "IP不符"})
    assert not module._is_csqaq_ip_mismatch(None)
    assert not module._is_csqaq_ip_mismatch("不是字典")


def test_normal_request_does_not_rebind(module):
    session = FakeSession(Router(("/search/suggest", OK_SEARCH)))
    _reset(module, session)
    payload = asyncio.run(module._csqaq_request(
        "GET", module.CSQAQ_API_BASE + "/api/v1/search/suggest",
        params={"text": "ak"}))
    assert payload["code"] == 200
    assert _bind_calls(session) == []
    assert len(session.calls) == 1
    assert session.calls[0][2]["headers"] is module.headers


def test_ip_mismatch_rebinds_with_same_session_and_retries(module):
    session = FakeSession(Router(
        ("/search/suggest", IP_MISMATCH),
        ("/sys/bind_local_ip", OK_BIND),
        ("/search/suggest", OK_SEARCH),
    ))
    _reset(module, session)
    payload = asyncio.run(module._csqaq_request(
        "GET", module.CSQAQ_API_BASE + "/api/v1/search/suggest",
        params={"text": "ak"}))
    assert payload == OK_SEARCH
    assert [call[1].split("/api/v1")[1] for call in session.calls] == [
        "/search/suggest", "/sys/bind_local_ip", "/search/suggest"]
    bind = _bind_calls(session)[0]
    assert bind[2]["headers"] is module.headers
    assert bind[2]["timeout"] == 10


def test_ip_mismatch_waits_interval_before_bind_and_retry(module):
    """① 401 -> 等待 -> bind 200 -> 等待 -> 业务重试 200，相邻请求不踩 1 QPS。"""
    session = FakeSession(Router(
        ("/search/suggest", IP_MISMATCH),
        ("/sys/bind_local_ip", OK_BIND),
        ("/search/suggest", OK_SEARCH),
    ))
    _reset(module, session, interval=0.05)
    payload = asyncio.run(module._csqaq_request(
        "GET", module.CSQAQ_API_BASE + "/api/v1/search/suggest",
        params={"text": "ak"}))
    assert payload == OK_SEARCH
    assert len(session.calls) == 3
    gaps = _gaps(session)
    assert len(gaps) == 2
    assert all(gap >= 0.04 for gap in gaps), gaps


def test_bind_retries_once_after_429_html(module):
    """② bind_local_ip 首次 429 HTML -> 退避重试 200，且不抛 JSONDecodeError。"""
    html = "<html><body><h1>429 Too Many Requests</h1></body></html>"
    session = FakeSession(Router(
        ("/sys/bind_local_ip", FakeResponse(
            payload=ValueError("Expecting value: line 1 column 1 (char 0)"),
            status=429, text=html)),
        ("/sys/bind_local_ip", OK_BIND),
    ))
    _reset(module, session)
    with logs(module) as records:
        assert asyncio.run(module.bind_csqaq_local_ip(force=True)) is True
    assert len(_bind_calls(session)) == 2
    messages = [record.getMessage() for record in records]
    assert any(record.levelno == logging.WARNING and "429" in record.getMessage()
               for record in records)
    assert any("HTTP 429" in message for message in messages)
    assert not any("JSONDecodeError" in message for message in messages)


def test_csqaq_send_retries_once_after_429_html(module):
    """③ _csqaq_send 遇 429 HTML 退避后重试成功。"""
    session = FakeSession(Router(
        ("/search/suggest", FakeResponse(status=429, text="<html>429</html>")),
        ("/search/suggest", OK_SEARCH),
    ))
    _reset(module, session)
    with logs(module) as records:
        status, payload = asyncio.run(module._csqaq_send(
            "GET", module.CSQAQ_API_BASE + "/api/v1/search/suggest"))
    assert status == 200
    assert payload == OK_SEARCH
    assert len(session.calls) == 2
    assert any("429" in record.getMessage() and "重试" in record.getMessage()
               for record in records)


def test_csqaq_send_non_json_failure_is_observable(module):
    """③ HTML/空体最终失败时返回带 HTTP status 的载荷并记录清晰错误，不抛解析异常。"""
    session = FakeSession(Router(
        ("/search/suggest", FakeResponse(status=502,
                                         text="<html>502 Bad Gateway</html>")),
    ))
    _reset(module, session)
    with logs(module) as records:
        status, payload = asyncio.run(module._csqaq_send(
            "GET", module.CSQAQ_API_BASE + "/api/v1/search/suggest"))
    assert status == 502
    assert payload["code"] == 502
    assert "HTTP 502" in payload["msg"]
    errors = [record.getMessage() for record in records
              if record.levelno == logging.ERROR]
    assert any("HTTP 502" in message for message in errors)
    assert not any("JSONDecodeError" in message for message in errors)


def test_csqaq_send_429_retry_is_bounded(module):
    session = FakeSession(Router(
        ("/search/suggest", FakeResponse(status=429, text="<html>429</html>")),
        ("/search/suggest", FakeResponse(status=429, text="<html>429</html>")),
    ))
    _reset(module, session)
    with logs(module) as records:
        status, payload = asyncio.run(module._csqaq_send(
            "GET", module.CSQAQ_API_BASE + "/api/v1/search/suggest"))
    assert status == 429
    assert payload["code"] == 429
    assert len(session.calls) == 2  # 首次 + 1 次重试，不再无限重试
    assert any("429" in record.getMessage() and "仍失败" in record.getMessage()
               for record in records)


def test_retry_still_failing_logs_error_without_loop(module):
    session = FakeSession(Router(
        ("/search/suggest", IP_MISMATCH),
        ("/sys/bind_local_ip", OK_BIND),
        ("/search/suggest", IP_MISMATCH),
    ))
    _reset(module, session)
    with logs(module) as records:
        payload = asyncio.run(module._csqaq_request(
            "GET", module.CSQAQ_API_BASE + "/api/v1/search/suggest",
            params={"text": "ak"}))
    assert payload.get("code") != 200
    assert len(_business_calls(session)) == 2  # 原始 1 次 + 重试 1 次
    assert len(_bind_calls(session)) == 1
    assert any(record.levelno == logging.ERROR
               and "csqaq 请求失败" in record.getMessage() for record in records)


def test_rebind_failure_does_not_retry_and_logs_error(module):
    session = FakeSession(Router(
        ("/search/suggest", IP_MISMATCH),
        ("/sys/bind_local_ip", {"code": 500, "msg": "bind failed"}),
    ))
    _reset(module, session)
    with logs(module) as records:
        payload = asyncio.run(module._csqaq_request(
            "GET", module.CSQAQ_API_BASE + "/api/v1/search/suggest",
            params={"text": "ak"}))
    assert payload.get("code") != 200
    assert len(_business_calls(session)) == 1  # 绑定失败就不做无意义重试
    assert len(_bind_calls(session)) == 1
    messages = [record.getMessage() for record in records]
    assert any("Bind csqaq api fail" in message for message in messages)
    assert any("csqaq 请求失败" in message for message in messages)


def test_rebind_cooldown_prevents_stampede(module):
    session = FakeSession(Router(
        ("/search/suggest", IP_MISMATCH),
        ("/sys/bind_local_ip", OK_BIND),
        ("/search/suggest", OK_SEARCH),
        ("/search/suggest", IP_MISMATCH),  # 冷却期内的第二次报错
    ))
    _reset(module, session)
    first = asyncio.run(module._csqaq_request(
        "GET", module.CSQAQ_API_BASE + "/api/v1/search/suggest",
        params={"text": "ak"}))
    with logs(module) as records:
        second = asyncio.run(module._csqaq_request(
            "GET", module.CSQAQ_API_BASE + "/api/v1/search/suggest",
            params={"text": "ak"}))
    assert first["code"] == 200
    assert second.get("code") != 200
    assert len(_bind_calls(session)) == 1  # 冷却内不再刷 bind_local_ip
    assert len(_business_calls(session)) == 3
    assert any("冷却" in record.getMessage() for record in records)


def test_startup_binding_uses_shared_session(module):
    session = FakeSession(Router(
        ("/sys/bind_local_ip", OK_BIND),
        ("/sys/bind_local_ip", {"code": 200}),
        ("/sys/bind_local_ip", OK_BIND),
    ))
    _reset(module, session)
    assert module.driver.startup, "启动钩子应注册"
    asyncio.run(module.driver.startup[0]())
    assert len(_bind_calls(session)) == 1
    assert module._last_auto_bind_at is None  # 启动绑定不占用自动重绑冷却
    # 启动绑定是强制绑定，不受自动重绑冷却影响
    asyncio.run(module.driver.startup[0]())
    assert len(_bind_calls(session)) == 2
    # 启动后即便 30s 内首次报“IP不符”，仍允许一次自动重绑
    assert asyncio.run(module.bind_csqaq_local_ip(force=False))
    assert len(_bind_calls(session)) == 3


def test_update_goods_goes_through_helper_and_retries(module):
    success = {
        "code": 200,
        "data": {"success": {"AK-47 | Redline": {
            "goodId": 9,
            "name": "AK-47 | Redline",
            "buffSellPrice": 12.34,
            "buffSellNum": 10,
            "yyypSellPrice": 12.00,
            "yyypSellNum": 20,
            "steamSellPrice": 30.00,
            "steamSellNum": 5,
        }}},
    }
    session = FakeSession(Router(
        ("/goods/getPriceByMarketHashName", IP_MISMATCH),
        ("/sys/bind_local_ip", OK_BIND),
        ("/goods/getPriceByMarketHashName", success),
    ))
    _reset(module, session)
    created = []

    class Txn:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    class AsyncSession:
        def __init__(self):
            self.added = []
            created.append(self)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        def begin(self):
            return Txn()

        def add(self, item):
            self.added.append(item)

    old_factory = module.async_session_factory
    module.async_session_factory = AsyncSession
    try:
        asyncio.run(module.db.update_goods(["AK-47 | Redline"]))
    finally:
        module.async_session_factory = old_factory
    assert [call[1].split("/api/v1")[1] for call in session.calls] == [
        "/goods/getPriceByMarketHashName",
        "/sys/bind_local_ip",
        "/goods/getPriceByMarketHashName",
    ]
    rows = [item for session_obj in created for item in session_obj.added]
    assert len(rows) == 1
    row = rows[0]
    assert isinstance(row, FakeGoodsInfo)
    assert row.marketHashName == "AK-47 | Redline"
    assert row.buffSellPrice == 1234
    assert row.yyypSellPrice == 1200


def test_update_goods_batches_share_throttle(module):
    """④ 120 件拆成 3 批，批次请求之间同样保持最小间隔。"""
    success = {"code": 200, "data": {"success": {}}}
    session = FakeSession(Router(
        ("/goods/getPriceByMarketHashName", success),
        ("/goods/getPriceByMarketHashName", success),
        ("/goods/getPriceByMarketHashName", success),
    ))
    _reset(module, session, interval=0.05)

    class Txn:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    class AsyncSession:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        def begin(self):
            return Txn()

        def add(self, item):
            pass

    old_factory = module.async_session_factory
    module.async_session_factory = AsyncSession
    goods = [f"goods-{index}" for index in range(120)]
    try:
        asyncio.run(module.db.update_goods(goods))
    finally:
        module.async_session_factory = old_factory

    assert len(session.calls) == 3
    batches = [json.loads(call[2]["data"])["marketHashNameList"]
               for call in session.calls]
    assert [len(batch) for batch in batches] == [50, 50, 20]
    assert batches[0][0] == "goods-0"
    assert batches[-1][-1] == "goods-119"
    gaps = _gaps(session)
    assert len(gaps) == 2
    assert all(gap >= 0.04 for gap in gaps), gaps


def test_search_command_uses_unified_helper(module):
    requests = []

    async def fake_request(method, url, **kwargs):
        requests.append((method, url, kwargs))
        return {"code": 200, "data": [{"id": 7, "value": "AK-47 | Redline"}]}

    old_request = module._csqaq_request
    module._csqaq_request = fake_request
    module.search.finish = AsyncMock()
    try:
        asyncio.run(module.search_function(
            args=SimpleNamespace(extract_plain_text=lambda: "ak")))
    finally:
        module._csqaq_request = old_request
    assert requests[0][0] == "GET"
    assert requests[0][1].endswith("/api/v1/search/suggest")
    assert requests[0][2]["params"] == {"text": "ak"}
    module.search.finish.assert_awaited_once()
    assert "搜索结果" in module.search.finish.await_args.args[0]


def test_addgoods_command_uses_unified_helper(module):
    requests = []

    async def fake_request(method, url, **kwargs):
        requests.append((method, url, kwargs))
        return {"code": 200, "data": {"goods_info": {
            "id": 42,
            "market_hash_name": "AK-47 | Redline",
            "img": "https://cdn.example.test/42.jpg",
        }}}

    session = FakeSession(Router(
        ("https://cdn.example.test/42.jpg", FakeResponse(body=b"image-bytes"))))
    _reset(module, session)
    old_request = module._csqaq_request
    old_asyncio = module.asyncio
    old_db = module.db
    fake_db = SimpleNamespace(update_goods=AsyncMock(), addgoods=AsyncMock())
    module._csqaq_request = fake_request
    module.asyncio = SimpleNamespace(sleep=AsyncMock())
    module.db = fake_db
    module.addgoods.finish = AsyncMock()
    with tempfile.TemporaryDirectory(prefix="csbot-market-test-") as tmp:
        module.goods_dir = Path(tmp)
        try:
            asyncio.run(module.addgoods_function(
                message=SimpleNamespace(get_user_id=lambda: "10001"),
                args=SimpleNamespace(extract_plain_text=lambda: "42")))
        finally:
            module._csqaq_request = old_request
            module.asyncio = old_asyncio
            module.db = old_db
        assert (Path(tmp) / "42.jpg").read_bytes() == b"image-bytes"
    assert requests[0][0] == "GET"
    assert requests[0][1].endswith("/api/v1/info/good")
    assert requests[0][2]["params"] == {"id": "42"}
    fake_db.addgoods.assert_awaited_once_with("10001", "AK-47 | Redline")
    module.addgoods.finish.assert_awaited_once()
    assert module.addgoods.finish.await_args.args[0] == "成功加仓 AK-47 | Redline"


def main():
    cwd = Path.cwd()
    try:
        os.chdir(ROOT)
        module = load_market()
        assert module.headers["ApiToken"] == "TEST-TOKEN"

        host = logging.getLogger("market-test")
        records = []

        class Collector(logging.Handler):
            def emit(self, record):
                records.append(record)

        collector = Collector()
        host.addHandler(collector)
        try:
            tests = [
                test_csqaq_throttle_defaults_are_qps_safe,
                test_ip_mismatch_detector,
                test_normal_request_does_not_rebind,
                test_ip_mismatch_rebinds_with_same_session_and_retries,
                test_ip_mismatch_waits_interval_before_bind_and_retry,
                test_bind_retries_once_after_429_html,
                test_csqaq_send_retries_once_after_429_html,
                test_csqaq_send_non_json_failure_is_observable,
                test_csqaq_send_429_retry_is_bounded,
                test_retry_still_failing_logs_error_without_loop,
                test_rebind_failure_does_not_retry_and_logs_error,
                test_rebind_cooldown_prevents_stampede,
                test_startup_binding_uses_shared_session,
                test_update_goods_goes_through_helper_and_retries,
                test_update_goods_batches_share_throttle,
                test_search_command_uses_unified_helper,
                test_addgoods_command_uses_unified_helper,
            ]
            for test in tests:
                test(module)
                print(f"ok {test.__name__}")
        finally:
            host.removeHandler(collector)
        token_leaks = [r.getMessage() for r in records if "TEST-TOKEN" in r.getMessage()]
        assert not token_leaks, "日志不得回显 ApiToken"
        print(f"PASS: {len(tests)} market csqaq ip-rebind checks")
    finally:
        os.chdir(cwd)


if __name__ == "__main__":
    main()
