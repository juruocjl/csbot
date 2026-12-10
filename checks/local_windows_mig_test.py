"""Windows 本地化迁移综合离线测试（无网络、无数据库、无真实浏览器/容器）。

覆盖 ``spec.md`` 第 3 节要求：
1. ``StateStore`` 跨平台独占锁：冲突检测、释放后重入、幂等 ``close()``；
2. ``source_snapshot`` 与 ``GroupMedia._save_file`` 在 Windows 下创建/清理无
   ``PermissionError``；
3. ``path_to_file_url`` 产出合法 ``file:///`` URI（含空格与中文）；
4. ``ScreenshotBrowserPool``：CDP 借用只 disconnect 不杀宿主浏览器、不可达优雅
   降级、``idle_ttl`` 空闲回收；
5. ``local_static``：``/imgs`` 正常/穿越拦截/``/api`` 与 ``/onebot`` 不被拦截/
   SPA 回退；
6. ``sandbox_proxy`` + ``ScriptSandbox`` 远端协议回环（mock docker / mock socket）；
7. ``migrate_daemon_to_subprocess``：dry-run、apply、幂等、冲突中止与
   ``project_key`` / ``encode_segment`` 与 DSH 实现对齐。

所有用例都在仓库根目录以 ``.venv\\Scripts\\python.exe checks/local_windows_mig_test.py``
运行；任何一步都不连接生产库、不向真实群发消息、不启动真实 Chromium。
"""
import ast
import asyncio
import base64
import contextlib
import importlib.util
import io
import json
import os
import shutil
import sqlite3
import stat
import subprocess
import sys
import tarfile
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from ai_runtime import local_static  # noqa: E402
from ai_runtime import screenshot_browser as POOL  # noqa: E402
from ai_runtime import source  # noqa: E402
from ai_runtime import store as STORE  # noqa: E402
from ai_runtime.group_media import GroupMedia  # noqa: E402


def _load_function(path: Path, name: str, namespace: dict):
    """Load one function object from a module file without importing it.

    ``plugins/utils/__init__.py`` needs a running NoneBot driver, so the pure
    helpers are compiled straight from the checked-in source instead.
    """
    tree = ast.parse(Path(path).read_text(encoding='utf-8'))
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name == name:
            module = ast.Module(body=[node], type_ignores=[])
            scope = dict(namespace)
            exec(compile(module, str(path), 'exec'), scope)
            return scope[name]
    raise AssertionError(f'{name} not found in {path}')


# ---------------------------------------------------------------- 1. 状态锁

class StateStoreLockTest(unittest.TestCase):
    """Windows 走 msvcrt，POSIX 走 flock，语义必须完全一致。"""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'state.sqlite3'

    def test_second_instance_is_rejected_and_lock_survives_close(self):
        first = STORE.StateStore(self.path)
        try:
            with self.assertRaises(RuntimeError) as raised:
                STORE.StateStore(self.path)
            self.assertEqual(str(raised.exception),
                             'AI state is already owned by another backend process')
        finally:
            first.close()
        # Releasing the first owner must let the next process take over.
        second = STORE.StateStore(self.path)
        second.close()

    def test_close_is_idempotent(self):
        owner = STORE.StateStore(self.path)
        owner.close()
        owner.close()  # must not raise
        again = STORE.StateStore(self.path)
        again.close()

    def test_lock_file_is_never_empty(self):
        owner = STORE.StateStore(self.path)
        try:
            lock = self.path.with_suffix('.lock')
            self.assertTrue(lock.is_file())
            self.assertGreaterEqual(lock.stat().st_size, 1)
        finally:
            owner.close()


# ------------------------------------------------- 2/3. 只读目录、文件与 URI

class SnapshotAndMediaCleanupTest(unittest.TestCase):
    def test_source_snapshot_is_readonly_and_cleans_up(self):
        with source.source_snapshot(REPO) as view:
            root = Path(view.root)
            self.assertTrue((root / 'ai_runtime/source.py').is_file())
            self.assertEqual((root / 'ai_runtime/source.py').stat().st_mode & 0o222, 0)
        # Leaving the context must not raise PermissionError on Windows.
        self.assertFalse(root.exists())

    def test_group_media_saved_file_is_readonly_and_cleanable(self):
        with tempfile.TemporaryDirectory() as temp:
            host = types.SimpleNamespace(files_dir=temp)
            media = GroupMedia(host)
            result = media._save_file({'file_name': '简历.txt'}, b'hello world')
            path = Path(result['host_path'])
            self.assertTrue(path.is_file())
            self.assertEqual(path.stat().st_mode & 0o222, 0)
            self.assertTrue(result['container_path'].startswith('/files/'))
            self.assertEqual(result['container_path'], f'/files/{path.name}')
        self.assertFalse(Path(temp).exists())


class PathToFileUrlTest(unittest.TestCase):
    def setUp(self):
        self.func = _load_function(REPO / 'plugins/utils/__init__.py', 'path_to_file_url',
                                   {'Path': Path, 'os': os})
        self.pool = _load_function(REPO / 'plugins/utils/__init__.py', '_database_pool_options',
                                   {'os': os})

    def test_uri_is_a_real_file_url(self):
        with tempfile.TemporaryDirectory() as temp:
            target = Path(temp) / 'a b' / '卡片 1.png'
            target.parent.mkdir()
            target.write_bytes(b'png')
            url = self.func(str(target))
            self.assertTrue(url.startswith('file:///'), url)
            self.assertEqual(url, target.resolve().as_uri())
            self.assertIn('%20', url)
            self.assertNotIn('\\', url)

    def test_pool_options_only_read_valid_environment(self):
        with patch.dict(os.environ, {}, clear=False):
            for name in ('CS_DB_POOL_SIZE', 'CS_DB_MAX_OVERFLOW'):
                os.environ.pop(name, None)
            self.assertEqual(self.pool(), {})
            os.environ['CS_DB_POOL_SIZE'] = '6'
            os.environ['CS_DB_MAX_OVERFLOW'] = '0'
            self.assertEqual(self.pool(), {'pool_size': 6, 'max_overflow': 0})
            os.environ['CS_DB_POOL_SIZE'] = 'nope'
            os.environ['CS_DB_MAX_OVERFLOW'] = '-3'
            self.assertEqual(self.pool(), {})


# ------------------------------------------------------- 4. 截图浏览器池

class _FakeProcess:
    def __init__(self):
        self.returncode = None
        self.killed = False

    def poll(self):
        return self.returncode

    def kill(self):
        self.killed = True
        self.returncode = -9


class _FakePage:
    def __init__(self, context):
        self.context = context
        self.closed = False

    async def close(self):
        self.closed = True


class _FakeContext:
    def __init__(self, browser):
        self.browser = browser
        self.pages = []
        self.closed = False

    async def newPage(self):
        page = _FakePage(self)
        self.pages.append(page)
        return page

    async def close(self):
        self.closed = True


class _FakeConnection:
    def __init__(self):
        self._connected = True
        self._ws = None


class _FakeBrowser:
    def __init__(self):
        self.contexts = []
        self.closed = False
        self.disconnected = False
        self.process = _FakeProcess()
        self._connection = _FakeConnection()

    async def createIncognitoBrowserContext(self):
        context = _FakeContext(self)
        self.contexts.append(context)
        return context

    async def close(self):
        self.closed = True

    async def disconnect(self):
        self.disconnected = True


class _FakeLauncher:
    def __init__(self):
        self.calls = 0
        self.browsers = []
        self.kwargs = None

    async def __call__(self, **kwargs):
        self.calls += 1
        self.kwargs = kwargs
        browser = _FakeBrowser()
        self.browsers.append(browser)
        return browser


class _FakeConnector:
    def __init__(self, browser=None, error=None):
        self.calls = []
        self.browser = browser
        self.error = error

    async def __call__(self, **kwargs):
        self.calls.append(kwargs)
        if self.error is not None:
            raise self.error
        return self.browser


class ScreenshotBrowserWindowsTest(unittest.IsolatedAsyncioTestCase):
    async def _render(self, page):
        return 'ok'

    async def test_windows_launch_args_are_cheap_and_overrideable(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop('CS_SCREENSHOT_LAUNCH_ARGS', None)
            self.assertEqual(POOL.launch_args('posix'), ['--no-sandbox'])
            windows = POOL.launch_args('nt')
            self.assertEqual(windows[0], '--no-sandbox')
            for flag in ('--disable-extensions', '--disable-background-networking',
                         '--mute-audio', '--disable-gpu'):
                self.assertIn(flag, windows)
            os.environ['CS_SCREENSHOT_LAUNCH_ARGS'] = '--no-sandbox --single-process'
            self.assertEqual(POOL.launch_args('nt'), ['--no-sandbox', '--single-process'])

    async def test_borrowed_cdp_browser_is_only_disconnected(self):
        launcher = _FakeLauncher()
        borrowed = _FakeBrowser()
        connector = _FakeConnector(borrowed)
        pool = POOL.ScreenshotBrowserPool(launcher=launcher, connector=connector)
        environment = {'CS_SCREENSHOT_REUSE_BROWSER': '1',
                       'CS_SCREENSHOT_CDP_URL': 'http://127.0.0.1:9222'}
        with patch.dict(os.environ, environment):
            self.assertEqual(await pool.run(self._render), 'ok')
            self.assertEqual(await pool.run(self._render), 'ok')
            self.assertEqual(connector.calls,
                             [{'browserURL': 'http://127.0.0.1:9222'}] * 1)
            self.assertEqual(launcher.calls, 0)
            # Private incognito contexts are still created per capture.
            self.assertEqual(len(borrowed.contexts), 2)
            for context in borrowed.contexts:
                self.assertTrue(context.closed)
            await pool.aclose()
        self.assertTrue(borrowed.disconnected)
        self.assertFalse(borrowed.closed)
        self.assertFalse(borrowed.process.killed)

    # The user's Edge must survive the recycle path as well.
    async def test_stale_borrowed_browser_is_disconnected_not_killed(self):
        borrowed = _FakeBrowser()
        connector = _FakeConnector(borrowed)
        pool = POOL.ScreenshotBrowserPool(launcher=_FakeLauncher(), connector=connector)
        environment = {'CS_SCREENSHOT_REUSE_BROWSER': '1',
                       'CS_SCREENSHOT_CDP_URL': 'http://127.0.0.1:9222',
                       'CS_SCREENSHOT_BROWSER_MAX_USES': '1'}
        with patch.dict(os.environ, environment):
            self.assertEqual(await pool.run(self._render), 'ok')
            self.assertEqual(await pool.run(self._render), 'ok')
            self.assertEqual(connector.calls, [{'browserURL': 'http://127.0.0.1:9222'}] * 2)
            self.assertEqual(len(borrowed.contexts), 2)
        self.assertTrue(borrowed.disconnected)
        self.assertFalse(borrowed.closed)

    async def test_unreachable_cdp_falls_back_to_local_launch(self):
        launcher = _FakeLauncher()
        connector = _FakeConnector(error=ConnectionRefusedError('no devtools'))
        pool = POOL.ScreenshotBrowserPool(launcher=launcher, connector=connector)
        environment = {'CS_SCREENSHOT_REUSE_BROWSER': '1',
                       'CS_SCREENSHOT_CDP_URL': 'http://127.0.0.1:9222'}
        with patch.dict(os.environ, environment):
            self.assertEqual(await pool.run(self._render), 'ok')
            self.assertEqual(launcher.calls, 1)
            self.assertEqual(len(launcher.browsers), 1)
            self.assertFalse(launcher.browsers[0].closed)
            await pool.aclose()
        self.assertTrue(launcher.browsers[0].closed)

    async def test_unreachable_cdp_fails_closed_when_fallback_disabled(self):
        launcher = _FakeLauncher()
        connector = _FakeConnector(error=ConnectionRefusedError('no devtools'))
        pool = POOL.ScreenshotBrowserPool(launcher=launcher, connector=connector)
        environment = {'CS_SCREENSHOT_REUSE_BROWSER': '1',
                       'CS_SCREENSHOT_CDP_URL': 'http://127.0.0.1:9222',
                       'CS_SCREENSHOT_CDP_FALLBACK': '0'}
        with patch.dict(os.environ, environment):
            with self.assertRaises(ConnectionRefusedError):
                await pool.run(self._render)
            self.assertEqual(launcher.calls, 0)

    async def test_idle_ttl_releases_the_shared_browser(self):
        launcher = _FakeLauncher()
        pool = POOL.ScreenshotBrowserPool(launcher=launcher)
        environment = {'CS_SCREENSHOT_REUSE_BROWSER': '1',
                       'CS_SCREENSHOT_IDLE_TTL_SECONDS': '0.1'}
        with patch.dict(os.environ, environment):
            self.assertEqual(await pool.run(self._render), 'ok')
            browser = launcher.browsers[0]
            self.assertFalse(browser.closed)
            await asyncio.sleep(0.5)
            self.assertTrue(browser.closed, 'idle browser was not released')
            self.assertEqual(await pool.run(self._render), 'ok')
            self.assertEqual(launcher.calls, 2)
            await pool.aclose()
        self.assertTrue(launcher.browsers[1].closed)

    async def test_new_capture_cancels_the_idle_timer(self):
        launcher = _FakeLauncher()
        pool = POOL.ScreenshotBrowserPool(launcher=launcher)
        environment = {'CS_SCREENSHOT_REUSE_BROWSER': '1',
                       'CS_SCREENSHOT_IDLE_TTL_SECONDS': '0.3'}
        with patch.dict(os.environ, environment):
            await pool.run(self._render)
            browser = launcher.browsers[0]
            await asyncio.sleep(0.2)
            await pool.run(self._render)  # cancels the pending recycle
            await asyncio.sleep(0.2)
            self.assertFalse(browser.closed, 'idle timer fired despite a new capture')
            self.assertEqual(launcher.calls, 1)
            await pool.aclose()


# --------------------------------------------------------- 5. 内置静态托管

class _RouteRecorder:
    """Minimal stand-in for ``fastapi.FastAPI`` route registration."""

    def __init__(self):
        self.routes = {}

    def get(self, path):
        def decorate(function):
            self.routes[path] = function
            return function
        return decorate


class LocalStaticTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, True)
        self.imgs = self.root / 'imgs'
        self.dist = self.root / 'dist'
        (self.imgs / 'pic').mkdir(parents=True)
        (self.imgs / 'pic' / 'a.png').write_bytes(b'\x89PNG')
        (self.root / 'secret.txt').write_text('secret', encoding='utf-8')
        self.dist.mkdir()
        (self.dist / 'index.html').write_text('<html>spa</html>', encoding='utf-8')
        (self.dist / 'assets').mkdir()
        (self.dist / 'assets' / 'app.js').write_text('app', encoding='utf-8')
        self.app = _RouteRecorder()

    async def _spa(self, path):
        return await self.app.routes['/{full_path:path}'](path)

    async def _img(self, path):
        return await self.app.routes['/imgs/{subpath:path}'](path)

    def _register(self):
        with patch.dict(os.environ, {'CS_LOCAL_STATIC_ENABLE': '1'}):
            registered = local_static.register(self.app, imgs_root=self.imgs, dist_root=self.dist)
        self.assertTrue(registered)
        self.assertIn('/imgs/{subpath:path}', self.app.routes)
        self.assertIn('/{full_path:path}', self.app.routes)

    async def test_disabled_by_default_registers_nothing(self):
        with patch.dict(os.environ, {'CS_LOCAL_STATIC_ENABLE': '0'}):
            self.assertFalse(local_static.register(self.app, imgs_root=self.imgs,
                                                   dist_root=self.dist))
        self.assertEqual(self.app.routes, {})

    async def test_images_are_served_with_long_cache(self):
        self._register()
        response = await self._img('pic/a.png')
        self.assertEqual(response.status_code, 200)
        self.assertEqual(Path(response.path), (self.imgs / 'pic' / 'a.png').resolve())
        self.assertEqual(response.headers['cache-control'], local_static.IMMUTABLE_CACHE)

    async def test_traversal_and_hidden_paths_are_rejected(self):
        self._register()
        for path in ('../secret.txt', '..\\secret.txt', '.git/config', '.env',
                     'pic/../../secret.txt'):
            response = await self._img(path)
            self.assertEqual(response.status_code, 404, path)

    async def test_api_and_onebot_are_never_intercepted(self):
        self._register()
        for path in ('api/status', 'api/admin/runtime-config', 'onebot/v11', '/api'):
            response = await self._spa(path)
            self.assertEqual(response.status_code, 404, path)
            self.assertFalse(hasattr(response, 'path'), path)

    async def test_existing_asset_is_served_and_missing_asset_404(self):
        self._register()
        served = await self._spa('assets/app.js')
        self.assertEqual(Path(served.path), (self.dist / 'assets' / 'app.js').resolve())
        self.assertEqual(served.headers['cache-control'], local_static.SPA_CACHE)
        missing = await self._spa('assets/missing.js')
        self.assertEqual(missing.status_code, 404)

    async def test_spa_route_falls_back_to_index(self):
        self._register()
        response = await self._spa('major-homework')
        self.assertEqual(Path(response.path), (self.dist / 'index.html').resolve())
        self.assertEqual(response.headers['cache-control'], local_static.SPA_CACHE)

    async def test_missing_dist_directory_is_a_plain_404(self):
        self._register()
        shutil.rmtree(self.dist)
        self.assertEqual((await self._spa('major-homework')).status_code, 404)
        self.assertEqual((await self._spa('')).status_code, 404)

    async def test_symlink_escape_is_rejected(self):
        if os.name == 'nt':
            self.skipTest('creating symlinks needs Developer Mode on Windows')
        (self.imgs / 'link.txt').symlink_to(self.root / 'secret.txt')
        self._register()
        self.assertEqual((await self._img('link.txt')).status_code, 404)


# -------------------------------- 6. 远端 Docker 沙箱代理与客户端回环

def _load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, Path(path))
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


PROXY = _load_module('csbot_sandbox_proxy_under_test', REPO / 'scripts/sandbox_proxy.py')
SANDBOX = _load_module('csbot_sandbox_under_test', REPO / 'ai_runtime/sandbox.py')
PROXY_TOKEN = 'shared-secret-not-a-real-token'


def _png_bytes():
    from PIL import Image
    buffer = io.BytesIO()
    Image.new('RGB', (8, 8), (10, 20, 30)).save(buffer, format='PNG')
    return buffer.getvalue()


class _FakeDocker:
    """Stands in for the Docker CLI; ``spawn`` plays the container's role."""

    def __init__(self, spawn=None):
        self.images = {}
        self.containers = []
        self.removed = []
        self.spawned = []
        self._spawn = spawn

    async def image_id(self, image):
        return self.images.get(image)

    async def list_sandbox_containers(self):
        return list(self.containers)

    async def remove_containers(self, ids):
        self.removed.extend(ids)

    async def remove(self, name):
        self.removed.append(name)

    async def spawn(self, command, stdin, *, socket_path, workdir):
        self.spawned.append({'command': list(command), 'stdin': stdin,
                             'socket': str(socket_path), 'workdir': str(workdir)})
        if self._spawn is None:
            return 0, b''
        return await self._spawn(command, stdin, socket_path, workdir)


class _FakeBroker:
    """Broker injection: exposes the per-run handler and a fake socket path."""

    last = None

    def __init__(self, directory, handler, **kwargs):
        self.handler = handler
        self.socket_path = Path(directory) / 'data.sock'
        type(self).last = self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc_info):
        return False


class SandboxProxyServerTest(unittest.IsolatedAsyncioTestCase):
    def _proxy(self, docker=None, **kwargs):
        return PROXY.SandboxProxy(token=PROXY_TOKEN, image='csbot-ai-python:1',
                                  docker=docker or _FakeDocker(),
                                  broker_factory=_FakeBroker, **kwargs)

    async def test_only_token_holders_can_use_each_operation(self):
        docker = _FakeDocker()
        proxy = self._proxy(docker)
        for op in ('health', 'cleanup', 'run'):
            self.assertEqual(await proxy.handle_request({'op': op, 'token': 'wrong'}),
                             {'type': 'error', 'error': 'unauthorized'})
        self.assertEqual(await proxy.handle_request('not-a-dict'),
                         {'type': 'error', 'error': 'invalid request'})

        docker.images['csbot-ai-python:1'] = 'sha256:abc'
        self.assertEqual(await proxy.handle_request({'op': 'health', 'token': PROXY_TOKEN}),
                         {'type': 'ok', 'image': 'csbot-ai-python:1', 'image_id': 'sha256:abc'})
        docker.images.clear()
        self.assertEqual((await proxy.handle_request({'op': 'health', 'token': PROXY_TOKEN}))['error'],
                         'sandbox image unavailable')

        docker.containers = ['c1', 'c2']
        self.assertEqual(await proxy.handle_request({'op': 'cleanup', 'token': PROXY_TOKEN}),
                         {'type': 'ok', 'cleaned': 2})
        self.assertEqual(docker.removed, ['c1', 'c2'])
        self.assertEqual((await proxy.handle_request({'op': 'unknown', 'token': PROXY_TOKEN}))['error'],
                         'unknown operation')

    async def test_admission_accepts_loopback_and_tailnet_only(self):
        for peer in ('127.0.0.1', '127.8.9.10', '::1', '100.101.30.74',
                     '100.114.230.23', 'fd7a:115c:a1e0::5', '::ffff:100.64.0.9'):
            self.assertTrue(PROXY.check_peer_ip(peer), peer)
        for peer in ('8.8.8.8', '100.128.0.1', '192.168.1.5', 'example.com',
                     'fd7a:115c:a1e1::1', None, ''):
            self.assertFalse(PROXY.check_peer_ip(peer), peer)

    async def test_token_loading_is_fail_closed_and_constant_time(self):
        self.assertEqual(PROXY.load_token({}), '')
        self.assertEqual(PROXY.load_token({'CS_SANDBOX_PROXY_TOKEN': '   '}), '')
        with tempfile.NamedTemporaryFile('w', delete=False, suffix='.token') as handle:
            handle.write('file-secret\n')
            name = handle.name
        try:
            self.assertEqual(PROXY.load_token({'CS_SANDBOX_PROXY_TOKEN_FILE': name}),
                             'file-secret')
        finally:
            os.unlink(name)
        self.assertEqual(PROXY.load_token({'CS_SANDBOX_PROXY_TOKEN_FILE': name}), '')
        self.assertTrue(PROXY.verify_token('same', 'same'))
        self.assertFalse(PROXY.verify_token('same', 'other'))
        self.assertFalse(PROXY.verify_token(None, 'other'))
        with patch.dict(os.environ, {'CS_SANDBOX_PROXY_TOKEN': PROXY_TOKEN}):
            proxy = self._proxy()
            self.assertEqual(proxy.token, PROXY_TOKEN)

    def _tar(self, members):
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode='w:gz') as archive:
            for name, data, kind in members:
                info = tarfile.TarInfo(name)
                if kind == 'dir':
                    info.type = tarfile.DIRTYPE
                    archive.addfile(info)
                elif kind == 'sym':
                    info.type = tarfile.SYMTYPE
                    info.linkname = data
                    archive.addfile(info)
                elif kind == 'fifo':
                    info.type = tarfile.FIFOTYPE
                    archive.addfile(info)
                else:
                    info.size = len(data)
                    archive.addfile(info, io.BytesIO(data))
        return buffer.getvalue()

    def test_safe_tar_extracts_plain_files_read_only(self):
        with tempfile.TemporaryDirectory() as temp:
            data = self._tar([('a.txt', b'hi', 'file'), ('sub', b'', 'dir'),
                              ('sub/b.txt', b'x', 'file')])
            count = PROXY.safe_extract_tar(data, Path(temp) / 'out',
                                           max_bytes=1024, max_files=8)
            self.assertEqual(count, 2)
            self.assertEqual((Path(temp) / 'out' / 'a.txt').read_bytes(), b'hi')
            saved = Path(temp) / 'out' / 'sub' / 'b.txt'
            self.assertEqual(saved.read_bytes(), b'x')
            self.assertEqual(saved.stat().st_mode & 0o222, 0)

    def test_safe_tar_rejects_slip_links_and_special_files(self):
        cases = {
            '../escape.txt': [('../escape.txt', b'x', 'file')],
            'absolute': [('/etc/passwd', b'x', 'file')],
            'symlink': [('link', 'a.txt', 'sym')],
            'fifo': [('pipe', b'', 'fifo')],
            'duplicate': [('a.txt', b'1', 'file'), ('a.txt', b'2', 'file')],
            'too-many-bytes': [('big.bin', b'x' * 4096, 'file')],
        }
        for label, members in cases.items():
            with tempfile.TemporaryDirectory() as temp:
                with self.assertRaises(ValueError, msg=label):
                    PROXY.safe_extract_tar(self._tar(members), Path(temp) / 'out',
                                           max_bytes=1024, max_files=8)
        with tempfile.TemporaryDirectory() as temp:
            members = [(f'f{index}.txt', b'x', 'file') for index in range(9)]
            with self.assertRaises(ValueError):
                PROXY.safe_extract_tar(self._tar(members), Path(temp) / 'out',
                                       max_bytes=4096, max_files=8)

    async def test_full_run_round_trip_relays_queries_over_tcp(self):
        png = _png_bytes()
        brokered = {}

        async def spawn(command, stdin, socket_path, workdir):
            handler = _FakeBroker.last.handler
            brokered['reply'] = await handler({'op': 'csdata', 'sql': 'select 1'})
            artifact = base64.b64encode(png).decode('ascii')
            line = 'CSBOT_ARTIFACT:' + json.dumps(
                {'name': 'chart.png', 'data': artifact, 'send': False})
            body = json.dumps({'relayed': brokered['reply']}, ensure_ascii=False)
            return 0, (body + '\n' + line + '\n').encode()

        docker = _FakeDocker(spawn)
        proxy = self._proxy(docker)
        server = await asyncio.start_server(proxy.handle_client, '127.0.0.1', 0)
        port = server.sockets[0].getsockname()[1]
        writer = None
        try:
            reader, writer = await asyncio.open_connection('127.0.0.1', port)
            request = {'op': 'run', 'token': PROXY_TOKEN, 'code': 'print(1)'}
            writer.write(json.dumps(request).encode() + b'\n')
            await writer.drain()
            query = json.loads(await asyncio.wait_for(reader.readline(), 15))
            self.assertEqual(query['type'], 'query')
            self.assertEqual(query['request'], {'op': 'csdata', 'sql': 'select 1'})
            writer.write(json.dumps({'type': 'query_result', 'id': query['id'],
                                     'reply': {'result': 'row'}}).encode() + b'\n')
            await writer.drain()
            result = json.loads(await asyncio.wait_for(reader.readline(), 15))
        finally:
            if writer is not None:
                writer.close()
                with contextlib.suppress(Exception):
                    await writer.wait_closed()
            server.close()
            await server.wait_closed()

        self.assertEqual(result['type'], 'result')
        self.assertEqual(result['exit_code'], 0)
        self.assertIn('row', result['output'])
        self.assertIn('CSBOT_ARTIFACT:', result['output'])
        self.assertEqual(brokered['reply'], {'result': 'row'})
        command = docker.spawned[0]['command']
        self.assertEqual(command[:4], ['docker', 'run', '--rm', '-i'])
        for flag in ('--network', 'none', '--read-only', '--cap-drop', 'ALL',
                     '--security-opt', 'no-new-privileges', '--memory', '192m'):
            self.assertIn(flag, command)
        # The container is force-removed and the temp tree cleaned up.
        self.assertTrue(any(name.startswith('csbot-ai-') for name in docker.removed))
        self.assertFalse(Path(docker.spawned[0]['workdir']).exists())

    async def test_unauthorized_tcp_client_gets_an_error_frame(self):
        proxy = self._proxy()
        server = await asyncio.start_server(proxy.handle_client, '127.0.0.1', 0)
        port = server.sockets[0].getsockname()[1]
        writer = None
        try:
            reader, writer = await asyncio.open_connection('127.0.0.1', port)
            writer.write(json.dumps({'op': 'health', 'token': 'nope'}).encode() + b'\n')
            await writer.drain()
            frame = json.loads(await asyncio.wait_for(reader.readline(), 10))
        finally:
            if writer is not None:
                writer.close()
                with contextlib.suppress(Exception):
                    await writer.wait_closed()
            server.close()
            await server.wait_closed()
        self.assertEqual(frame, {'type': 'error', 'error': 'unauthorized'})


class RemoteScriptSandboxTest(unittest.IsolatedAsyncioTestCase):
    async def _start_proxy(self, respond):
        async def handle(reader, writer):
            try:
                request = json.loads(await reader.readline())
                await respond(request, reader, writer)
            finally:
                writer.close()
                with contextlib.suppress(Exception):
                    await writer.wait_closed()

        server = await asyncio.start_server(handle, '127.0.0.1', 0)
        self.addAsyncCleanup(server.wait_closed)
        self.addCleanup(server.close)
        return server.sockets[0].getsockname()[1]

    async def test_remote_run_relays_queries_and_saves_verified_images(self):
        seen = {}
        png = _png_bytes()

        async def respond(request, reader, writer):
            seen['request'] = request
            writer.write(json.dumps({'type': 'query', 'id': 7,
                                     'request': {'op': 'csdata', 'sql': 'select 1'}}).encode() + b'\n')
            await writer.drain()
            seen['answer'] = json.loads(await reader.readline())
            artifact = base64.b64encode(png).decode('ascii')
            output = 'hello\nCSBOT_ARTIFACT:' + json.dumps(
                {'name': 'chart.png', 'data': artifact, 'send': True, 'caption': '图表'})
            writer.write(json.dumps({'type': 'result', 'exit_code': 0,
                                     'output': output}).encode() + b'\n')
            await writer.drain()

        port = await self._start_proxy(respond)
        artifacts = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, artifacts, True)

        async def dispatch(request):
            self.assertEqual(request, {'op': 'csdata', 'sql': 'select 1'})
            return {'value': 42}

        box = SANDBOX.ScriptSandbox(dispatch, artifacts,
                                    proxy_url=f'tcp://127.0.0.1:{port}',
                                    proxy_token=PROXY_TOKEN)
        result = await box.run('print(1)')
        self.assertEqual(seen['request']['op'], 'run')
        self.assertEqual(seen['request']['token'], PROXY_TOKEN)
        self.assertEqual(seen['request']['code'], 'print(1)')
        self.assertEqual(seen['answer'],
                         {'type': 'query_result', 'id': 7, 'reply': {'result': {'value': 42}}})
        self.assertEqual(result['exit_code'], 0)
        self.assertEqual(result['output'], 'hello')
        self.assertFalse(result['truncated'])
        self.assertEqual(len(result['artifacts']), 1)
        self.assertEqual(len(result['deliver_images']), 1)
        delivered = Path(result['deliver_images'][0]['path'])
        self.assertTrue(delivered.is_file())
        self.assertEqual(delivered.read_bytes(), png)

    async def test_query_errors_are_sanitized_and_never_leak_details(self):
        seen = {}

        async def respond(request, reader, writer):
            writer.write(json.dumps({'type': 'query', 'id': 3, 'request': {'op': 'boom'}}).encode() + b'\n')
            await writer.drain()
            seen['answer'] = json.loads(await reader.readline())
            writer.write(json.dumps({'type': 'result', 'exit_code': 0, 'output': 'ok'}).encode() + b'\n')
            await writer.drain()

        port = await self._start_proxy(respond)
        artifacts = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, artifacts, True)

        async def dispatch(request):
            raise RuntimeError('dsn=postgres://secret-host/db token=abc')

        box = SANDBOX.ScriptSandbox(dispatch, artifacts,
                                    proxy_url=f'tcp://127.0.0.1:{port}',
                                    proxy_token=PROXY_TOKEN)
        result = await box.run('print(1)')
        self.assertEqual(result['output'], 'ok')
        self.assertEqual(seen['answer']['reply'], {'error': 'RuntimeError'})
        self.assertNotIn('secret', json.dumps(seen['answer']))

    async def test_non_image_artifact_cannot_be_delivered(self):
        async def respond(request, reader, writer):
            artifact = base64.b64encode(b'not-an-image').decode('ascii')
            output = 'CSBOT_ARTIFACT:' + json.dumps(
                {'name': 'fake.png', 'data': artifact, 'send': True})
            writer.write(json.dumps({'type': 'result', 'exit_code': 0,
                                     'output': output}).encode() + b'\n')
            await writer.drain()

        port = await self._start_proxy(respond)
        artifacts = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, artifacts, True)
        box = SANDBOX.ScriptSandbox(lambda request: None, artifacts,
                                    proxy_url=f'tcp://127.0.0.1:{port}',
                                    proxy_token=PROXY_TOKEN)
        with self.assertRaises(ValueError):
            await box.run('print(1)')

    async def test_proxy_error_frame_becomes_a_value_error(self):
        async def respond(request, reader, writer):
            writer.write(json.dumps({'type': 'error', 'error': 'sandbox image unavailable'}).encode() + b'\n')
            await writer.drain()

        port = await self._start_proxy(respond)
        artifacts = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, artifacts, True)
        box = SANDBOX.ScriptSandbox(lambda request: None, artifacts,
                                    proxy_url=f'tcp://127.0.0.1:{port}',
                                    proxy_token=PROXY_TOKEN)
        with self.assertRaisesRegex(ValueError, 'sandbox image unavailable'):
            await box.run('print(1)')

    async def test_health_and_cleanup_helpers(self):
        calls = []

        async def respond(request, reader, writer):
            calls.append(request['op'])
            payload = ({'type': 'ok', 'image': 'csbot-ai-python:1', 'image_id': 'sha256:abc'}
                       if request['op'] == 'health' else {'type': 'ok', 'cleaned': 3})
            writer.write(json.dumps(payload).encode() + b'\n')
            await writer.drain()

        port = await self._start_proxy(respond)
        url = f'tcp://127.0.0.1:{port}'
        health = await SANDBOX.probe_remote_sandbox(url, PROXY_TOKEN)
        self.assertEqual(health['image_id'], 'sha256:abc')
        cleaned = await SANDBOX.cleanup_remote_sandboxes(url, PROXY_TOKEN)
        self.assertEqual(cleaned, 3)
        self.assertEqual(calls, ['health', 'cleanup'])

    async def test_unconfigured_proxy_keeps_the_local_docker_path(self):
        with patch.dict(os.environ, {'CS_AI_SANDBOX_PROXY_URL': ''}, clear=False):
            box = SANDBOX.ScriptSandbox(lambda request: None, Path(tempfile.mkdtemp()))
        self.assertEqual(box.proxy_url, '')


# ------------------- 7. Daemon -> subprocess 记忆/会话逆向迁移

MIGRATE = _load_module('csbot_migrate_daemon_to_subprocess', REPO / 'scripts/migrate_daemon_to_subprocess.py')
SCOPE_A = 'a' * 64
SCOPE_B = 'b' * 64

# Golden vectors produced by the shipped DSH implementation
# (``ai_runtime/dsh/node_modules/@deepseek-ai/dsh-session-persistence-jsonl/lib/index.js``,
# ``//#region lib/types/format.js`` -> ``encodeSegment`` / ``projectKey``).
PROJECT_KEY_VECTORS = [
    (r'C:\Users\cjlqwq\Documents\csbot\csbot', '--C-Users-cjlqwq-Documents-csbot-csbot--'),
    ('C:/Users/cjlqwq/x', '--C-Users-cjlqwq-x--'),
    ('\\\\?\\C:\\a b\\c', '--~003F-C-a~0020b-c--'),
    (f'/home/dev/.csbot/data/ai/scopes/{SCOPE_A}/workspace',
     f'--home-dev-.csbot-data-ai-scopes-{SCOPE_A}-workspace--'),
    ('//server/share/../x', '--server-share-..-x--'),
    ('/data/ai/scopes//workspace', '--data-ai-scopes-workspace--'),
    ('D:\\中文 路径\\子目录', '--D-~4E2D~6587~0020~8DEF~5F84-~5B50~76EE~5F55--'),
    ('a~b/c:d', '--a~007Eb-c-d--'),
]
ENCODE_SEGMENT_VECTORS = [
    (f'csbot-{SCOPE_A}', f'csbot-{SCOPE_A}'),
    ('café', 'caf~00E9'),
    ('..', '~002E~002E'),
    ('.', '~002E'),
    ('a b', 'a~0020b'),
    ('~tilde', '~007Etilde'),
    ('C:\\x', 'C~003A~005Cx'),
    ('中文', '~4E2D~6587'),
    ('emoji-😀', 'emoji-~D83D~DE00'),
    ('a' * 260, 'a' * 260),
]


class PathEncodingParityTest(unittest.TestCase):
    """The split layout only works when the keys equal DSH's own keys."""

    def test_project_key_matches_dsh(self):
        for cwd, expected in PROJECT_KEY_VECTORS:
            self.assertEqual(MIGRATE.project_key(cwd), expected, cwd)

    def test_project_key_truncates_and_falls_back_to_root(self):
        key = MIGRATE.project_key('z' * 300)
        self.assertEqual(key, '--' + 'z' * 251 + '--')
        self.assertTrue(key.startswith('--') and key.endswith('--'))
        self.assertEqual(MIGRATE.project_key('/'), '--root--')
        self.assertEqual(MIGRATE.project_key('///'), '--root--')

    def test_encode_segment_matches_dsh(self):
        for raw, expected in ENCODE_SEGMENT_VECTORS:
            self.assertEqual(MIGRATE.encode_segment(raw), expected, raw)
        with self.assertRaises(MIGRATE.MigrationError):
            MIGRATE.encode_segment('')

    def test_session_target_uses_the_dsh_layout(self):
        state = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, state, True)
        target = MIGRATE.session_target(state, SCOPE_A)
        workspace = str((state / 'scopes' / SCOPE_A / 'workspace').resolve())
        self.assertEqual(
            target,
            state / 'scopes' / SCOPE_A / 'harness' / 'sessions'
            / MIGRATE.project_key(workspace) / f'csbot-{SCOPE_A}' / 'session.v3.jsonl')


class DaemonMigrationTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, True)
        self.state = self.root / 'data' / 'ai'
        self._build_source()

    def _build_source(self):
        memory = self.state / 'web-memory'
        memory.mkdir(parents=True)
        database = sqlite3.connect(memory / 'memory.db')
        try:
            database.execute('PRAGMA journal_mode=WAL')
            database.executescript("""
                CREATE TABLE memories(id TEXT PRIMARY KEY, type TEXT, title TEXT,
                                      content TEXT, tags TEXT, source TEXT,
                                      workspace_scope TEXT, workspace_scope_source TEXT);
                CREATE INDEX memories_scope ON memories(workspace_scope);
            """)
            rows = [
                ('m1', 'note', '标题一', '内容一', '[]', 'chat',
                 f'/srv/remote/scopes/{SCOPE_A}/workspace', 'daemon'),
                ('m2', 'note', '标题二', '内容二', '[]', 'chat',
                 f'/srv/remote/scopes/{SCOPE_A}/workspace', 'daemon'),
                ('m3', 'note', '标题三', '内容三', '[]', 'chat',
                 f'/srv/remote/scopes/{SCOPE_B}/workspace', 'daemon'),
                ('m4', 'note', '标题四', '内容四', '[]', 'chat',
                 '/srv/remote/unscoped/workspace', 'daemon'),
            ]
            database.executemany('INSERT INTO memories VALUES (?,?,?,?,?,?,?,?)', rows)
            database.commit()
        finally:
            database.close()
        session = self.state / 'web-sessions' / f'scopes-{SCOPE_A}-workspace' / f'csbot-{SCOPE_A}'
        session.mkdir(parents=True)
        (session / 'session.v3.jsonl').write_text('{"kind":"user"}\n', encoding='utf-8')

    def _run(self, *args):
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer):
            code = MIGRATE.main(list(args))
        return code, json.loads(buffer.getvalue())

    def _tree(self):
        snapshot = {}
        for path in sorted(self.state.rglob('*')):
            info = path.stat()
            snapshot[str(path.relative_to(self.state))] = (path.is_dir(), info.st_size,
                                                           info.st_mtime_ns)
        return snapshot

    def test_dry_run_writes_nothing_and_reports_counts(self):
        before = self._tree()
        code, report = self._run('--state-dir', str(self.state))
        self.assertEqual(code, 0)
        self.assertEqual(report['mode'], 'dry-run')
        self.assertEqual(report['scopes'], 2)
        self.assertEqual(report['memory']['rows'], 4)
        self.assertEqual(report['memory']['unscoped'], 1)
        self.assertEqual(report['memory']['inserted'], 3)
        self.assertEqual(report['memory']['skipped'], 0)
        self.assertEqual(report['memory']['conflict'], 0)
        self.assertEqual(report['sessions'], {'migrated': 1, 'skipped': 0, 'replaced': 0})
        self.assertTrue(report['integrity']['allOk'])
        self.assertEqual(self._tree(), before)
        self.assertFalse((self.state / 'scopes').exists())
        # No memory body is ever printed.
        self.assertNotIn('内容一', json.dumps(report, ensure_ascii=False))

    def test_apply_splits_memory_and_moves_sessions(self):
        backup = self.root / 'backup'
        code, report = self._run('--state-dir', str(self.state), '--apply',
                                 '--backup-dir', str(backup))
        self.assertEqual(code, 0, report)
        self.assertTrue(report['ok'])
        self.assertEqual(report['memory']['inserted'], 3)
        self.assertEqual(report['sessions']['migrated'], 1)
        self.assertTrue((backup / 'source-web-memory.db').is_file())
        for scope, expected_rows in ((SCOPE_A, 2), (SCOPE_B, 1)):
            target = self.state / 'scopes' / scope / 'memory' / 'memory.db'
            self.assertTrue(target.is_file(), scope)
            self.assertEqual(MIGRATE.integrity_check(target), 'ok')
            connection = sqlite3.connect(target)
            try:
                rows = connection.execute(
                    'SELECT id, workspace_scope FROM memories ORDER BY id').fetchall()
            finally:
                connection.close()
            self.assertEqual(len(rows), expected_rows)
            local = str((self.state / 'scopes' / scope / 'workspace').resolve())
            self.assertEqual({row[1] for row in rows}, {local})
        session = MIGRATE.session_target(
            self.state, SCOPE_A, project_dir_name=f'scopes-{SCOPE_A}-workspace')
        self.assertTrue(session.is_file())
        self.assertEqual(session.read_text(encoding='utf-8'), '{"kind":"user"}\n')

    def test_rerun_is_idempotent(self):
        code, _ = self._run('--state-dir', str(self.state), '--apply',
                            '--backup-dir', str(self.root / 'backup-1'))
        self.assertEqual(code, 0)
        code, report = self._run('--state-dir', str(self.state), '--apply',
                                 '--backup-dir', str(self.root / 'backup-2'))
        self.assertEqual(code, 0, report)
        self.assertEqual(report['memory']['inserted'], 0)
        self.assertEqual(report['memory']['skipped'], 3)
        self.assertEqual(report['memory']['conflict'], 0)
        self.assertEqual(report['sessions']['migrated'], 0)
        self.assertEqual(report['sessions']['skipped'], 1)
        self.assertTrue(report['integrity']['allOk'])

    def test_conflict_aborts_without_overwriting(self):
        code, _ = self._run('--state-dir', str(self.state), '--apply',
                            '--backup-dir', str(self.root / 'backup-1'))
        self.assertEqual(code, 0)
        target = self.state / 'scopes' / SCOPE_A / 'memory' / 'memory.db'
        connection = sqlite3.connect(target)
        try:
            connection.execute("UPDATE memories SET content='被本地改过' WHERE id='m1'")
            connection.commit()
        finally:
            connection.close()
        before = MIGRATE.integrity_check(target)
        code, report = self._run('--state-dir', str(self.state), '--apply',
                                 '--backup-dir', str(self.root / 'backup-2'))
        self.assertEqual(code, 1)
        self.assertFalse(report['ok'])
        self.assertIn('conflict', report['error'])
        self.assertEqual(report['sessions'], {'migrated': 0, 'skipped': 0, 'replaced': 0})
        connection = sqlite3.connect(target)
        try:
            content = connection.execute(
                "SELECT content FROM memories WHERE id='m1'").fetchone()[0]
        finally:
            connection.close()
        self.assertEqual(content, '被本地改过')
        self.assertEqual(MIGRATE.integrity_check(target), before)

    def test_apply_requires_a_new_backup_directory(self):
        code, report = self._run('--state-dir', str(self.state), '--apply')
        self.assertEqual(code, 1)
        self.assertIn('--backup-dir', report['error'])
        existing = self.root / 'existing'
        existing.mkdir()
        code, report = self._run('--state-dir', str(self.state), '--apply',
                                 '--backup-dir', str(existing))
        self.assertEqual(code, 1)
        self.assertIn('already exists', report['error'])

    async def test_missing_state_directory_fails_closed(self):
        code, report = self._run('--state-dir', str(self.root / 'absent'))
        self.assertEqual(code, 1)
        self.assertIn('state directory not found', report['error'])


if __name__ == '__main__':
    unittest.main(verbosity=2)
