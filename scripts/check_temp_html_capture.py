"""真实 Chromium 端到端：安全临时 HTML + 截图必须产出有效 PNG 且不残留。

只使用合成 HTML，不连生产库、不发群消息、不读写业务数据；跑完关闭共享浏览器。
用法：``.venv\\Scripts\\python.exe scripts/check_temp_html_capture.py``
"""
import ast
import asyncio
import collections.abc
import contextlib
import logging
import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ai_runtime.image_archive import ArchiveImage  # noqa: E402
from ai_runtime.screenshot_browser import screenshot_browser  # noqa: E402

REPO = Path(__file__).resolve().parents[1]
UTILS = REPO / 'plugins/utils/__init__.py'
PAGE = '''<!doctype html><html><head><meta charset="utf-8"><style>
body{font-family:sans-serif;background:#101418;color:#e8e8e8;margin:0;padding:24px}
h1{font-size:28px;color:#4CAF50}table{border-collapse:collapse;margin-top:16px}
td,th{border:1px solid #333;padding:8px 16px}</style></head><body>
<h1>市场报价 · 合成样例</h1><table><tr><th>饰品</th><th>价格</th></tr>
<tr><td>合成箱子甲</td><td>1234.50</td></tr>
<tr><td>合成箱子乙</td><td>987.00</td></tr></table>
<div id="tile" style="width:120px;height:120px;background:#4CAF50;margin-top:16px"></div>
</body></html>'''


def load_utils(namespace_extra=None):
    """按名字抽取 plugins/utils 里的函数，避免启动 NoneBot 驱动。"""
    tree = ast.parse(UTILS.read_text(encoding='utf-8'))
    wanted = {
        'path_to_file_url', 'temp_html_file',
        'screenshot_html_to_png', '_render_html_page', 'screenshot_html_content_to_png',
    }
    nodes = [
        node for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in wanted
    ]
    found = {node.name for node in nodes}
    missing = wanted - found
    if missing:
        raise SystemExit(f'plugins/utils 缺少函数: {sorted(missing)}')
    namespace = {
        'Path': Path,
        'tempfile': tempfile,
        'contextlib': contextlib,
        'Iterator': collections.abc.Iterator,
        'logger': logging.getLogger('temp-html-capture'),
        'os': os,
        'asyncio': asyncio,
        'screenshot_browser': screenshot_browser,
    }
    namespace.update(namespace_extra or {})
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(UTILS), 'exec'), namespace)
    return namespace


async def main():
    namespace = load_utils()
    temp_html_file = namespace['temp_html_file']
    path_to_file_url = namespace['path_to_file_url']
    screenshot_html_to_png = namespace['screenshot_html_to_png']
    content_to_png = namespace['screenshot_html_content_to_png']

    before = {path.name for path in Path(tempfile.gettempdir()).glob('tmp*.html')}
    try:
        # 1) 生产包装路径：market / cs_img 现在走的就是它。
        image = await content_to_png(
            PAGE, 600, 420,
            archive_title='市场报价 合成样例',
            archive_snapshot={'rows': [['g1', '合成箱子甲', 123450, None, None]]},
        )
        assert isinstance(image, ArchiveImage), 'archive_snapshot 应返回 ArchiveImage'
        pixels = bytes(image)
        assert pixels.startswith(b'\x89PNG\r\n\x1a\n'), '返回内容不是 PNG'
        assert len(pixels) > 2000, f'PNG 过小，疑似空白页: {len(pixels)} 字节'
        snapshot = str(image.metadata.get('snapshot'))
        assert '合成箱子甲' in snapshot, '截图归档丢失了合成数据'

        # 2) 裸函数路径：显式验证 file:/// 临时文件确实被 Chromium 打开。
        with temp_html_file(PAGE) as html_path:
            url = path_to_file_url(html_path)
            assert url.startswith('file:///'), url
            raw = await screenshot_html_to_png(url, 480, 320)
            assert isinstance(raw, bytes) and raw.startswith(b'\x89PNG'), '裸截图不是 PNG'
            captured = html_path
        assert not captured.exists(), '截图结束后临时文件必须被删除'

        after = {path.name for path in Path(tempfile.gettempdir()).glob('tmp*.html')}
        leaked = after - before
        assert not leaked, f'临时 HTML 残留: {sorted(leaked)}'

        png_path = REPO / 'logs/temp_html_capture_proof.png'
        png_path.parent.mkdir(exist_ok=True)
        png_path.write_bytes(pixels)
        print(f'PASS: Chromium 真实渲染合成报价页 -> PNG {len(pixels)} 字节, '
              f'归档快照含合成数据, 临时文件已清理; 证据图 {png_path}')
    finally:
        await screenshot_browser.aclose()


if __name__ == '__main__':
    asyncio.run(main())
