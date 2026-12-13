"""Windows 临时 HTML 共享锁回归测试（离线，不连库、不发消息、不开浏览器）。

背景：``12-12`` / ``12-13`` 10:00 的 ``send_baojia`` 都因
``plugins/market/__init__.py`` 在 ``with tempfile.NamedTemporaryFile(...)`` 块内把
``file:///.../tmp*.html`` 交给 Chromium，而 Windows 上该句柄带独占删除锁，浏览器
读到 ``net::ERR_FAILED`` 而失败。本文件锁死四条约束：

1. 旧写法在 Windows 上确实读不到（复现 PermissionError），新辅助
   ``temp_html_file`` 写出的文件可被外部独立子进程正常读取；
2. 正常退出、异常退出、截图抛错都会清理临时文件，不留残留；
3. ``screenshot_html_content_to_png`` 的 URL 指向真实可读文件、关键字参数与返回值
   原样透传；
4. 全仓 ``plugins/`` 与 ``ai_runtime/`` 不再有未闭句柄的 ``NamedTemporaryFile``，
   也不再存在绕过安全辅助直接调 ``screenshot_html_to_png`` 的插件代码。

运行：``.venv\\Scripts\\python.exe checks/windows_temp_html_screenshot_test.py``
或 ``uv run --with pytest pytest checks/windows_temp_html_screenshot_test.py``。
（文件名不以 ``temp`` 开头，避免被仓库 ``.gitignore`` 的 ``temp*`` 规则忽略。）
"""
import ast
import collections.abc
import contextlib
import logging
import os
import subprocess
import sys
import tempfile
import types
import unittest
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import url2pathname

REPO = Path(__file__).resolve().parents[1]
UTILS_SOURCE = REPO / "plugins/utils/__init__.py"
SAMPLE_HTML = (
    "<!doctype html><html><head><meta charset='utf-8'>"
    "<title>报价样例</title></head><body><h1>价格 1234.5</h1></body></html>"
)


class HelperNamespace(types.SimpleNamespace):
    """被 exec 出来的函数以原 dict 为 ``__globals__``，赋值必须写回同一个 dict。"""

    def __init__(self, namespace):
        object.__setattr__(self, "_globals_dict", namespace)
        super().__init__(**namespace)

    def __setattr__(self, name, value):
        super().__setattr__(name, value)
        self._globals_dict[name] = value


def load_utils_helpers():
    """从 ``plugins/utils/__init__.py`` 里取出纯函数，避免启动 NoneBot 驱动。"""
    tree = ast.parse(UTILS_SOURCE.read_text(encoding="utf-8"))
    wanted = ("path_to_file_url", "temp_html_file", "screenshot_html_content_to_png")
    nodes = [
        node for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in wanted
    ]
    missing = set(wanted) - {node.name for node in nodes}
    if missing:
        raise AssertionError(f"插件 utils 缺少安全辅助: {sorted(missing)}")
    namespace = {
        "Path": Path,
        "tempfile": tempfile,
        "contextlib": contextlib,
        "Iterator": collections.abc.Iterator,
        "logger": logging.getLogger("temp-html-test"),
        "os": os,
    }
    module = ast.Module(body=nodes, type_ignores=[])
    exec(compile(module, str(UTILS_SOURCE), "exec"), namespace)
    return HelperNamespace(namespace)


def read_in_new_process(path: str) -> subprocess.CompletedProcess:
    """用独立子进程读取文件，模拟浏览器/外部程序打开临时文件。"""
    script = (
        "import pathlib,sys;"
        "data=pathlib.Path(sys.argv[1]).read_text(encoding='utf-8');"
        "print(data)"
    )
    return subprocess.run(
        [sys.executable, "-c", script, path],
        capture_output=True, text=True, timeout=60,
    )


def url_to_path(url: str) -> Path:
    return Path(url2pathname(urlparse(url).path))


class LegacyNamedTemporaryFileLockTest(unittest.TestCase):
    """旧写法必须被证明有坑，否则这条回归没有意义。"""

    def test_legacy_pattern_is_unreadable_while_open_on_windows(self):
        legacy = tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", suffix=".html")
        self.addCleanup(legacy.close)
        legacy.write(SAMPLE_HTML)
        legacy.flush()
        if sys.platform != "win32":
            # POSIX 允许按路径重开，这里只记录提示，不做断言。
            self.skipTest("POSIX 无独占删除锁，旧写法在本平台不报错")
        with self.assertRaises(PermissionError):
            Path(legacy.name).read_text(encoding="utf-8")
        result = read_in_new_process(legacy.name)
        self.assertNotEqual(result.returncode, 0, "外部进程竟然读到了未闭句柄的临时文件")
        self.assertIn("Permission denied", result.stderr)

    def test_helper_file_is_readable_by_external_process(self):
        helpers = load_utils_helpers()
        with helpers.temp_html_file(SAMPLE_HTML) as html_path:
            self.assertTrue(html_path.is_file())
            url = helpers.path_to_file_url(html_path)
            self.assertTrue(url.startswith("file:///"), url)
            self.assertEqual(url_to_path(url).resolve(), html_path.resolve())
            result = read_in_new_process(str(html_path))
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.strip(), SAMPLE_HTML)
            self.assertEqual(html_path.read_text(encoding="utf-8"), SAMPLE_HTML)


class TempHtmlCleanupTest(unittest.TestCase):
    def setUp(self):
        self.helpers = load_utils_helpers()

    def test_normal_exit_removes_the_file(self):
        with self.helpers.temp_html_file(SAMPLE_HTML) as html_path:
            self.assertTrue(html_path.exists())
        self.assertFalse(html_path.exists())

    def test_exception_inside_block_still_removes_the_file(self):
        with self.assertRaises(RuntimeError):
            with self.helpers.temp_html_file(SAMPLE_HTML) as html_path:
                self.assertTrue(html_path.exists())
                raise RuntimeError("截图失败")
        self.assertFalse(html_path.exists())

    def test_repeated_uses_leave_no_residue(self):
        paths = []
        for _ in range(5):
            with self.helpers.temp_html_file(SAMPLE_HTML) as html_path:
                paths.append(html_path)
        self.assertEqual([path.exists() for path in paths], [False] * 5)


class ScreenshotContentWrapperTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.helpers = load_utils_helpers()
        self.calls = []
        self.captured_path = None

    def install_capture(self, error=None):
        async def capture(url, width, height, **kwargs):
            self.calls.append((url, width, height, kwargs))
            # 截图进行中，临时文件必须仍然存在且可读（浏览器此刻正在读它）。
            path = url_to_path(url)
            self.assertTrue(path.is_file(), f"截图时临时文件不存在: {path}")
            self.assertEqual(path.read_text(encoding="utf-8"), SAMPLE_HTML)
            self.captured_path = path
            if error is not None:
                raise error
            return b"\x89PNG\r\n\x1a\n" + b"pixels"

        self.helpers.screenshot_html_to_png = capture

    async def test_kwargs_and_return_value_pass_through_and_file_is_cleaned(self):
        self.install_capture()
        result = await self.helpers.screenshot_html_content_to_png(
            SAMPLE_HTML, 850, 300,
            archive_title="市场报价 测试",
            archive_source={"steamid": "s1"},
            archive_snapshot={"rows": [("g1", "箱子", 1234, None, None)]},
        )
        self.assertTrue(result.startswith(b"\x89PNG"))
        url, width, height, kwargs = self.calls[0]
        self.assertTrue(url.startswith("file:///") and url.endswith(".html"), url)
        self.assertEqual((width, height), (850, 300))
        self.assertEqual(kwargs["archive_title"], "市场报价 测试")
        self.assertEqual(kwargs["archive_source"], {"steamid": "s1"})
        self.assertEqual(kwargs["archive_snapshot"]["rows"][0][1], "箱子")
        self.assertFalse(self.captured_path.exists(), "截图结束后临时文件必须删除")

    async def test_screenshot_error_propagates_and_file_is_cleaned(self):
        self.install_capture(error=RuntimeError("net::ERR_FAILED"))
        with self.assertRaises(RuntimeError) as raised:
            await self.helpers.screenshot_html_content_to_png(SAMPLE_HTML, 480, 200)
        self.assertIn("net::ERR_FAILED", str(raised.exception))
        self.assertFalse(self.captured_path.exists())

    async def test_non_string_payload_is_rejected_loudly(self):
        # 辅助只吃字符串；传文件对象会立刻暴露误用，而不是生成空卡片。
        self.install_capture()
        with self.assertRaises(TypeError):
            await self.helpers.screenshot_html_content_to_png(object(), 100, 100)


class RepositoryScanTest(unittest.TestCase):
    """静态守住：全仓插件里不能再出现未闭句柄的临时文件交给浏览器。"""

    ROOTS = (REPO / "plugins", REPO / "ai_runtime")

    def _sources(self):
        for root in self.ROOTS:
            for path in sorted(root.rglob("*.py")):
                if ".venv" in path.parts:
                    continue
                yield path, path.read_text(encoding="utf-8")

    def test_no_named_temporary_file_outside_the_safe_helper(self):
        offenders = []
        for path, source in self._sources():
            for node in ast.walk(ast.parse(source)):
                if not isinstance(node, ast.Call):
                    continue
                func = node.func
                name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
                if name != "NamedTemporaryFile":
                    continue
                keywords = {kw.arg: kw.value for kw in node.keywords if kw.arg}
                delete = keywords.get("delete")
                safe = isinstance(delete, ast.Constant) and delete.value is False
                if not (path == UTILS_SOURCE and safe):
                    offenders.append(f"{path.relative_to(REPO)}:{node.lineno}")
        self.assertEqual(offenders, [], f"发现未闭句柄的 NamedTemporaryFile: {offenders}")

    def test_plugins_never_call_screenshot_html_to_png_directly(self):
        offenders = []
        for path, source in self._sources():
            if path == UTILS_SOURCE:
                continue
            if "screenshot_html_to_png" in source:
                offenders.append(str(path.relative_to(REPO)))
        self.assertEqual(offenders, [], f"插件仍有绕过安全辅助的截图调用: {offenders}")

    def test_market_and_cs_img_use_the_safe_wrapper(self):
        for relative in ("plugins/market/__init__.py", "plugins/cs_img/__init__.py"):
            source = (REPO / relative).read_text(encoding="utf-8")
            self.assertIn("screenshot_html_content_to_png", source, relative)
            self.assertNotIn('suffix=".html"', source, relative)
            self.assertNotIn("import tempfile", source, relative)

    def test_safe_helper_closes_handle_before_yield(self):
        tree = ast.parse(UTILS_SOURCE.read_text(encoding="utf-8"))
        node = next(
            item for item in tree.body
            if isinstance(item, ast.FunctionDef) and item.name == "temp_html_file"
        )
        # delete=False 且 yield 之前必须 close()，否则句柄会一路带锁到截图。
        rendered = ast.unparse(node)
        self.assertIn("delete=False", rendered)
        self.assertLess(rendered.index("handle.close()"), rendered.index("yield path"))
        self.assertIn("unlink(missing_ok=True)", rendered)


if __name__ == "__main__":
    unittest.main(verbosity=2)
