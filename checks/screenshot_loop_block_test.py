"""Offline checks for the 2026-12-13 screenshot / event-loop freeze fixes.

Covers three regressions, all of them observable without Chromium, NoneBot, a
database or the network:

1. ``ai_runtime.screenshot_browser`` launches Chromium without ever calling the
   blocking ``pyppeteer.launch`` wait (that ``urlopen``/``sleep`` loop froze the
   shared asyncio loop for up to 30 s per capture);
2. ``ai_runtime.events.prune`` computes its byte budget through the covering
   ``run_events_bytes`` index and only prunes when actually over budget;
3. ``ai_runtime.screenshot_nav`` degrades a ``networkidle0`` timeout into a
   DOM/data-ready capture and logs the requests that were still pending.
"""

import asyncio
import importlib.util
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def load_module(name, relative_path):
    spec = importlib.util.spec_from_file_location(name, ROOT / relative_path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


POOL = load_module('screenshot_browser_loop_test', 'ai_runtime/screenshot_browser.py')
NAV = load_module('screenshot_nav_loop_test', 'ai_runtime/screenshot_nav.py')

from ai_runtime import events as EVENTS  # noqa: E402
from ai_runtime.store import StateStore  # noqa: E402


class FakeProc:
    def __init__(self, returncode=None):
        self.returncode = returncode
        self.killed = False

    def kill(self):
        self.killed = True
        self.returncode = -9


class FakeStreamWriter:
    def __init__(self):
        self.written = b''
        self.closed = False

    def write(self, data):
        self.written += data

    async def drain(self):
        return None

    def close(self):
        self.closed = True

    async def wait_closed(self):
        return None


class FakeStreamReader:
    def __init__(self, payload):
        self.payload = payload

    async def read(self, _n=-1):
        return self.payload


class FakePage:
    def __init__(self, browser):
        self.context = SimpleNamespace(browser=browser)
        self.closed = False

    async def close(self):
        self.closed = True


class FakeContext:
    def __init__(self, browser):
        self.browser = browser
        self.closed = False

    async def newPage(self):
        return FakePage(self.browser)

    async def close(self):
        self.closed = True


class FakeBrowser:
    def __init__(self):
        self._connection = SimpleNamespace(_connected=True, _ws=SimpleNamespace(closed=False))
        self.closed = False

    async def createIncognitoBrowserContext(self):
        return FakeContext(self)

    async def close(self):
        self.closed = True


class FakeConnector:
    def __init__(self):
        self.kwargs = None

    async def __call__(self, **kwargs):
        self.kwargs = kwargs
        return FakeBrowser()


def spawned_profiles():
    return {path.name for path in Path(tempfile.gettempdir()).glob('csbot-shot-*')}


class NonBlockingLaunchTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.connector = FakeConnector()
        self.spawned = []

    async def _spawner(self, port, profile, executable):
        process = FakeProc()
        process.port = port
        process.profile = profile
        process.executable = executable
        self.spawned.append(process)
        return process

    async def test_default_pool_connects_to_its_own_spawned_devtools_port(self):
        async def endpoint(port, process, deadline):
            self.assertTrue(Path(process.profile).is_dir())
            return f'ws://127.0.0.1:{port}/devtools/browser/abc'

        async def legacy_launch(**kwargs):  # pragma: no cover - must never run
            raise AssertionError('the blocking pyppeteer launch must not be used')

        pool = POOL.ScreenshotBrowserPool(connector=self.connector, spawner=self._spawner)
        pool._launch = legacy_launch
        with patch.object(POOL, 'browser_executable', return_value='C:/fake/chrome.exe'), \
                patch.object(POOL, 'devtools_endpoint', endpoint), \
                patch.object(POOL, 'launch_args', return_value=['--no-sandbox', '--disable-gpu']):
            self.assertEqual(await pool.run(lambda page: self._ok()), 'ok')
            profile = Path(self.spawned[0].profile)
            self.assertTrue(profile.is_dir())
            self.assertEqual(self.connector.kwargs,
                             {'browserWSEndpoint': f'ws://127.0.0.1:{self.spawned[0].port}/devtools/browser/abc'})
            await pool.aclose()
        self.assertTrue(self.spawned[0].killed)
        self.assertFalse(profile.exists())

    async def _ok(self):
        return 'ok'

    async def test_launch_timeout_kills_the_browser_and_removes_the_profile(self):
        before = spawned_profiles()

        async def endpoint(port, process, deadline):
            raise TimeoutError('screenshot browser DevTools endpoint was not ready in time')

        pool = POOL.ScreenshotBrowserPool(connector=self.connector, spawner=self._spawner)
        with patch.object(POOL, 'browser_executable', return_value='C:/fake/chrome.exe'), \
                patch.object(POOL, 'devtools_endpoint', endpoint):
            with self.assertRaises(TimeoutError):
                await pool._launch_without_blocking()
        self.assertTrue(self.spawned[0].killed)
        self.assertEqual(spawned_profiles() - before, set())

    async def test_early_browser_exit_is_reported_without_waiting(self):
        async def spawner(port, profile, executable):
            return FakeProc(returncode=3)

        pool = POOL.ScreenshotBrowserPool(connector=self.connector, spawner=spawner)
        with patch.object(POOL, 'browser_executable', return_value='C:/fake/chrome.exe'):
            with self.assertRaises(RuntimeError) as caught:
                await pool._launch_without_blocking()
        self.assertIn('exited before its DevTools endpoint', str(caught.exception))

    async def test_missing_browser_falls_back_to_the_legacy_launcher(self):
        calls = []

        async def legacy_launch(**kwargs):
            calls.append(kwargs)
            return FakeBrowser()

        pool = POOL.ScreenshotBrowserPool(connector=self.connector, spawner=self._spawner)
        pool._launch = legacy_launch
        with patch.object(POOL, 'browser_executable', return_value=None):
            await pool._launch_browser()
        self.assertEqual(len(calls), 1)

    async def test_injected_launcher_keeps_full_control(self):
        calls = []

        async def launcher(**kwargs):
            calls.append(kwargs)
            return FakeBrowser()

        pool = POOL.ScreenshotBrowserPool(launcher=launcher, connector=self.connector,
                                          spawner=self._spawner)
        await pool._launch_browser()
        self.assertEqual(len(calls), 1)
        self.assertEqual(self.spawned, [])


class DevtoolsEndpointTest(unittest.IsolatedAsyncioTestCase):
    def test_websocket_url_is_parsed_from_the_http_response(self):
        raw = (b'HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n'
               b'{"Browser":"Chrome/120","webSocketDebuggerUrl":"ws://127.0.0.1:9/devtools/browser/x"}')
        self.assertEqual(POOL._devtools_websocket(raw), 'ws://127.0.0.1:9/devtools/browser/x')

    def test_malformed_or_foreign_responses_are_rejected(self):
        self.assertIsNone(POOL._devtools_websocket(b'HTTP/1.1 200 OK\r\n\r\nnot-json'))
        self.assertIsNone(POOL._devtools_websocket(
            b'HTTP/1.1 200 OK\r\n\r\n{"webSocketDebuggerUrl":42}'))
        self.assertIsNone(POOL._devtools_websocket(b''))

    async def test_slow_start_keeps_the_event_loop_responsive(self):
        ticks = []
        stopped = []

        async def ticker():
            while not stopped:
                ticks.append(1)
                await asyncio.sleep(0.01)

        async def slow_refused(host, port):
            await asyncio.sleep(0.3)
            raise ConnectionRefusedError('slow start')

        task = asyncio.create_task(ticker())
        try:
            with patch.object(POOL.asyncio, 'open_connection', slow_refused):
                with self.assertRaises(TimeoutError):
                    await POOL.devtools_endpoint(1234, FakeProc(), time.monotonic() + 0.5)
        finally:
            stopped.append(True)
            await task
        self.assertGreater(len(ticks), 10, 'the launch wait must not block the loop')

    async def test_endpoint_is_polled_until_the_port_answers(self):
        attempts = []

        async def open_connection(host, port):
            attempts.append((host, port))
            if len(attempts) == 1:
                raise ConnectionRefusedError('not listening yet')
            return (FakeStreamReader(b'HTTP/1.1 200 OK\r\n\r\n'
                                     b'{"webSocketDebuggerUrl":"ws://127.0.0.1:4321/devtools/browser/y"}'),
                    FakeStreamWriter())

        with patch.object(POOL.asyncio, 'open_connection', open_connection):
            endpoint = await POOL.devtools_endpoint(4321, FakeProc(), time.monotonic() + 5)
        self.assertEqual(endpoint, 'ws://127.0.0.1:4321/devtools/browser/y')
        self.assertGreaterEqual(len(attempts), 2)

    async def test_deadline_expires_with_a_clear_timeout(self):
        async def open_connection(host, port):
            raise ConnectionRefusedError('never ready')

        with patch.object(POOL.asyncio, 'open_connection', open_connection):
            with self.assertRaises(TimeoutError):
                await POOL.devtools_endpoint(4321, FakeProc(), time.monotonic() + 0.15)


class PruneBudgetTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix='csbot-prune-test-')
        self.addCleanup(self._tmp.cleanup)
        self.store = StateStore(Path(self._tmp.name) / 'state.sqlite3')
        self.addCleanup(self.store.close)
        self.patcher = patch.object(EVENTS, 'state_store', lambda: self.store)
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        EVENTS._last_prune = 0.0

    def add_run(self, run_id, status='completed', size=100, created_at=1):
        self.store.execute(
            "INSERT INTO runs(id,scope,group_id,user_id,channel,created_at,status,request) "
            "VALUES(?,?,?,?,?,?,?,?)", (run_id, 's', '1', '2', 'qq', created_at, status, 'p'))
        self.store.execute(
            "INSERT INTO run_events(run_id,payload,created_at,bytes) VALUES(?,?,?,?)",
            (run_id, 'x' * size, created_at, size))

    def test_byte_budget_uses_the_covering_index(self):
        plan = self.store.rows('EXPLAIN QUERY PLAN SELECT coalesce(sum(bytes),0) n FROM run_events')
        detail = ' '.join(row['detail'] for row in plan)
        self.assertIn('run_events_bytes', detail)
        self.assertIn('COVERING INDEX', detail)

    def test_under_budget_deletes_nothing(self):
        self.add_run('run-a')
        EVENTS.prune(force=True)
        self.assertEqual(self.store.rows('SELECT count(*) n FROM run_events')[0]['n'], 1)

    def test_repeated_checks_are_throttled(self):
        self.add_run('run-a')
        calls = []
        original = EVENTS.total_bytes

        def counted(store=None):
            calls.append(1)
            return original(store)

        with patch.object(EVENTS, 'total_bytes', counted):
            EVENTS.prune(force=True)
            EVENTS.prune()
            EVENTS.prune()
        self.assertEqual(len(calls), 1)
        EVENTS._last_prune = 0.0
        with patch.object(EVENTS, 'total_bytes', counted):
            EVENTS.prune()
        self.assertEqual(len(calls), 2)

    def test_over_budget_drops_the_oldest_finished_run_only(self):
        self.add_run('run-old', status='completed', created_at=1)
        self.add_run('run-new', status='completed', created_at=2)
        self.add_run('run-live', status='running', created_at=3)
        with patch.object(EVENTS, 'PRUNE_MAX_BYTES', 250), patch.object(EVENTS, 'PRUNE_TARGET_BYTES', 150):
            EVENTS._last_prune = 0.0
            EVENTS.prune()
        remaining = {row['run_id'] for row in self.store.rows('SELECT run_id FROM run_events')}
        self.assertNotIn('run-old', remaining)
        self.assertIn('run-live', remaining)
        self.assertLessEqual(EVENTS.total_bytes(self.store), 150)

    def test_large_event_table_is_measured_quickly(self):
        rows = [('run-big', 'y' * 200, time.time(), 200) for _ in range(40000)]
        with self.store.lock, self.store.db:
            self.store.db.executemany(
                'INSERT INTO run_events(run_id,payload,created_at,bytes) VALUES(?,?,?,?)', rows)
        started = time.perf_counter()
        total = EVENTS.total_bytes(self.store)
        elapsed = time.perf_counter() - started
        self.assertEqual(total, 40000 * 200)
        self.assertLess(elapsed, 0.5, f'byte budget took {elapsed:.3f}s on 40k rows')


class FakeNavPage:
    def __init__(self, timeout_on_networkidle=True):
        self.timeout_on_networkidle = timeout_on_networkidle
        self.handlers = {}
        self.gotos = []
        self.selectors = []
        self.wait_functions = []

    def on(self, event, handler):
        self.handlers[event] = handler

    async def goto(self, url, waitUntil='load', timeout=None):
        self.gotos.append((url, waitUntil, timeout))
        if waitUntil == 'networkidle0' and self.timeout_on_networkidle:
            self.handlers['request'](SimpleNamespace(url='http://127.0.0.1:8888/api/rank'))
            self.handlers['request'](SimpleNamespace(url='http://127.0.0.1:8888/api/config/time'))
            self.handlers['requestfinished'](SimpleNamespace(url='http://127.0.0.1:8888/api/config/time'))
            self.handlers['requestfailed'](SimpleNamespace(url='http://cdn.example/x.js', failure='net::ERR_TIMED_OUT'))
            raise NAV._timeout_error()('Navigation Timeout Exceeded: 30000 ms exceeded.')

    async def waitForSelector(self, selector, timeout=None):
        self.selectors.append((selector, timeout))

    async def waitForFunction(self, expression, timeout=None):
        self.wait_functions.append((expression, timeout))


class NavigationFallbackTest(unittest.IsolatedAsyncioTestCase):
    async def test_timeout_degrades_to_dom_and_logs_pending_requests(self):
        page = FakeNavPage()
        with self.assertLogs('screenshot-nav-test', level='WARNING') as captured:
            await NAV.navigate_for_capture(page, 'http://127.0.0.1:8888/rank', timeout_ms=12345,
                                           log=__import__('logging').getLogger('screenshot-nav-test'))
        self.assertEqual(page.gotos[0], ('http://127.0.0.1:8888/rank', 'networkidle0', 12345))
        self.assertEqual(page.gotos[1][1], 'domcontentloaded')
        self.assertEqual(page.selectors, [(NAV.READY_SELECTOR, 10000)])
        self.assertEqual(len(page.wait_functions), 1)
        joined = '\n'.join(captured.output)
        self.assertIn('networkidle0 超时', joined)
        self.assertIn('挂起请求 1 个', joined)
        self.assertIn('api/rank', joined)

    async def test_successful_navigation_keeps_the_previous_behaviour(self):
        page = FakeNavPage(timeout_on_networkidle=False)
        with patch.dict(os.environ, {'CS_SCREENSHOT_NAV_TIMEOUT_MS': '21000'}):
            await NAV.navigate_for_capture(page, 'http://127.0.0.1:8888/match',
                                           timeout_ms=NAV.nav_timeout_ms(os.environ))
        self.assertEqual(page.gotos, [('http://127.0.0.1:8888/match', 'networkidle0', 21000)])
        self.assertEqual(page.selectors, [])
        self.assertEqual(page.wait_functions, [])

    def test_timeout_setting_is_validated(self):
        self.assertEqual(NAV.nav_timeout_ms({}), NAV.DEFAULT_NAV_TIMEOUT_MS)
        self.assertEqual(NAV.nav_timeout_ms({'CS_SCREENSHOT_NAV_TIMEOUT_MS': '1500'}), 5000)
        self.assertEqual(NAV.nav_timeout_ms({'CS_SCREENSHOT_NAV_TIMEOUT_MS': '45000'}), 45000)
        self.assertEqual(NAV.nav_timeout_ms({'CS_SCREENSHOT_NAV_TIMEOUT_MS': 'abc'}), NAV.DEFAULT_NAV_TIMEOUT_MS)


if __name__ == '__main__':
    unittest.main()
