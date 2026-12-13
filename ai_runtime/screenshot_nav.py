"""Navigation helper for page screenshots.

Kept free of NoneBot imports so the offline checks can exercise it directly.

``waitUntil='networkidle0'`` requires 500 ms with zero in-flight connections.
The bot shares one asyncio loop with the uvicorn that serves these pages, so a
loop stall (a synchronous call elsewhere) or one slow data API kept the
navigation waiting until its 30 s deadline and threw the whole screenshot away
with ``Navigation Timeout Exceeded``.  Two things change here:

* the pending/failed requests are logged when the deadline is hit, which is the
  evidence that was missing during the incident;
* the capture degrades to DOM + business-data readiness instead of failing, so a
  single hung resource cannot cost the image.
"""
import logging

DEFAULT_NAV_TIMEOUT_MS = 30000
READY_SELECTOR = '.content'
BUSINESS_READY_TIMEOUT_MS = 8000


def nav_timeout_ms(env, default=DEFAULT_NAV_TIMEOUT_MS):
    """Navigation budget in ms from ``CS_SCREENSHOT_NAV_TIMEOUT_MS``."""
    try:
        return max(5000, int(str(env.get('CS_SCREENSHOT_NAV_TIMEOUT_MS', default)).strip()))
    except (TypeError, ValueError):
        return default


def _timeout_error():
    from pyppeteer.errors import TimeoutError as browser_timeout_error
    return browser_timeout_error


async def navigate_for_capture(page, url, *, timeout_ms=None, log=None):
    """Open ``url`` on ``page`` and wait until the screenshot is meaningful.

    Raises the browser's ``TimeoutError`` only when even the degraded path
    cannot reach a rendered page.
    """
    log = log or logging.getLogger(__name__)
    timeout = DEFAULT_NAV_TIMEOUT_MS if timeout_ms is None else timeout_ms
    browser_timeout_error = _timeout_error()
    pending = {}
    failed = []

    def on_request(request):
        pending[str(request.url)] = None

    def on_finished(request):
        pending.pop(str(request.url), None)

    def on_failed(request):
        pending.pop(str(request.url), None)
        failed.append(f"{request.url} ({getattr(request, 'failure', None)})")

    for event, handler in (('request', on_request),
                           ('requestfinished', on_finished),
                           ('requestfailed', on_failed)):
        try:
            page.on(event, handler)
        except Exception:  # pragma: no cover - a page stub may not emit events
            pass

    try:
        await page.goto(url, waitUntil='networkidle0', timeout=timeout)
        return
    except browser_timeout_error:
        log.warning(
            f"截图导航 networkidle0 超时 {url}；挂起请求 {len(pending)} 个 "
            f"{list(pending)[:5]}；失败请求 {failed[:5]}"
        )
    await page.goto(url, waitUntil='domcontentloaded', timeout=timeout)
    await page.waitForSelector(READY_SELECTOR, timeout=10000)
    try:
        await page.waitForFunction(
            "() => { const s = window.__CSBOT_PAGE_METADATA__;"
            " return !!s && !s.pending && s.responses.length > 0; }",
            timeout=BUSINESS_READY_TIMEOUT_MS,
        )
    except browser_timeout_error:
        log.warning(f"截图页面业务数据未在 {BUSINESS_READY_TIMEOUT_MS // 1000}s 内就绪，按当前 DOM 继续截图: {url}")
