"""Render self-contained HTML to a tall PNG with the resident Chromium pool.

The tool is deliberately orthogonal to ``send_image``: rendering only writes a
PNG into this turn's ``artifacts`` directory and returns its metadata.  The
model reviews it with ``read_image`` and decides whether to deliver it with an
explicit ``send_image`` call.

There is no domain allowlist: Chromium loads public avatars, images, fonts and
static assets normally, and ``data:`` URIs and this turn's local artifacts also
work.  The browser is the shared :mod:`ai_runtime.screenshot_browser` pool, so
every render gets a private incognito context and Chrome never leaks between
renders.  Only slow or broken image requests are bounded, so one dead URL cannot
stall the whole page; their ``onerror`` handlers still run so content can fall
back gracefully.

The module never depends on NoneBot: the DSH runner imports it directly and the
offline unit tests exercise it with stub browser pages.
"""

from __future__ import annotations

import asyncio
from io import BytesIO
import math
import os
from pathlib import Path
import re
import uuid
import weakref

from PIL import Image

from .screenshot_browser import is_disconnect_error, screenshot_browser

DEFAULT_WIDTH = 750
MIN_WIDTH = 320
MAX_WIDTH = 2400
DEFAULT_HEIGHT = 1000
MIN_HEIGHT = 200
MAX_HEIGHT = 4000
MAX_FULL_PAGE_HEIGHT = 24000
DEFAULT_DEVICE_SCALE_FACTOR = 1.0
MIN_DEVICE_SCALE_FACTOR = 1.0
MAX_DEVICE_SCALE_FACTOR = 2.0
MAX_PHYSICAL_DIMENSION = 16000
MAX_HTML_BYTES = 512 * 1024
MAX_HTML_FILE_BYTES = 1024 * 1024
MAX_OUTPUT_BYTES = 16 * 1024 * 1024
MAX_OUTPUT_PIXELS = 64_000_000
DEFAULT_TIMEOUT_SECONDS = 30.0
MIN_TIMEOUT_SECONDS = 5.0
MAX_TIMEOUT_SECONDS = 90.0
DEFAULT_RESOURCE_TIMEOUT_SECONDS = 12.0
MIN_RESOURCE_TIMEOUT_SECONDS = 1.0
MAX_RESOURCE_TIMEOUT_SECONDS = 30.0
DEFAULT_WAIT_MS = 500
MAX_WAIT_MS = 5000
DEFAULT_MAX_CONCURRENCY = 2
MAX_HTML_RENDERS_PER_TURN = 6

_URL_RE = re.compile(r"^https?://", re.IGNORECASE)
_SEMAPHORES = weakref.WeakKeyDictionary()


class HtmlRenderError(ValueError):
    """Safe, model-facing render error; never treated as a browser crash."""

    retryable_browser_disconnect = False


def _float_env(name, default, low, high):
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        value = float(str(raw).strip())
    except (TypeError, ValueError):
        return default
    if value != value:  # NaN
        return default
    return min(high, max(low, value))


def _int_env(name, default, low, high):
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        return default
    return min(high, max(low, value))


def _effective_timeout(timeout_seconds=None):
    if timeout_seconds is None:
        return _float_env(
            "CS_AI_HTML_RENDER_TIMEOUT_SECONDS",
            DEFAULT_TIMEOUT_SECONDS,
            MIN_TIMEOUT_SECONDS,
            MAX_TIMEOUT_SECONDS,
        )
    try:
        value = float(timeout_seconds)
    except (TypeError, ValueError):
        value = DEFAULT_TIMEOUT_SECONDS
    if value != value or value <= 0:
        value = DEFAULT_TIMEOUT_SECONDS
    return min(MAX_TIMEOUT_SECONDS, value)


def _effective_resource_timeout(resource_timeout_seconds=None):
    if resource_timeout_seconds is None:
        return _float_env(
            "CS_AI_HTML_RENDER_RESOURCE_TIMEOUT_SECONDS",
            DEFAULT_RESOURCE_TIMEOUT_SECONDS,
            MIN_RESOURCE_TIMEOUT_SECONDS,
            MAX_RESOURCE_TIMEOUT_SECONDS,
        )
    try:
        value = float(resource_timeout_seconds)
    except (TypeError, ValueError):
        value = DEFAULT_RESOURCE_TIMEOUT_SECONDS
    if value != value or value <= 0:
        value = DEFAULT_RESOURCE_TIMEOUT_SECONDS
    return min(MAX_RESOURCE_TIMEOUT_SECONDS, value)


def _effective_max_concurrency(max_concurrency=None):
    if max_concurrency is None:
        return _int_env(
            "CS_AI_HTML_RENDER_MAX_CONCURRENCY",
            DEFAULT_MAX_CONCURRENCY,
            1,
            4,
        )
    try:
        value = int(max_concurrency)
    except (TypeError, ValueError):
        value = DEFAULT_MAX_CONCURRENCY
    return min(4, max(1, value))


def _semaphore_for(limit):
    """One low-concurrency gate per (event loop, limit) so tests stay isolated."""
    loop = asyncio.get_running_loop()
    per_loop = _SEMAPHORES.get(loop)
    if per_loop is None:
        per_loop = {}
        try:
            _SEMAPHORES[loop] = per_loop
        except TypeError:  # pragma: no cover - non weak-referenceable loop
            pass
    semaphore = per_loop.get(limit)
    if semaphore is None:
        semaphore = asyncio.Semaphore(limit)
        per_loop[limit] = semaphore
    return semaphore


def _validate_int(value, name, low, high):
    if isinstance(value, bool) or not isinstance(value, int):
        raise HtmlRenderError(f"{name} must be an integer")
    if not low <= value <= high:
        raise HtmlRenderError(f"{name} must be between {low} and {high}")
    return value


def _validate_dpr(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise HtmlRenderError("device_scale_factor must be a number")
    value = float(value)
    if value != value or not (
        MIN_DEVICE_SCALE_FACTOR <= value <= MAX_DEVICE_SCALE_FACTOR
    ):
        raise HtmlRenderError(
            "device_scale_factor must be between "
            f"{MIN_DEVICE_SCALE_FACTOR:g} and {MAX_DEVICE_SCALE_FACTOR:g}"
        )
    return value


def validate_html_render_request(*, html=None, html_path=None, width=DEFAULT_WIDTH,
                                 height=None, full_page=True,
                                 device_scale_factor=DEFAULT_DEVICE_SCALE_FACTOR,
                                 wait_ms=DEFAULT_WAIT_MS):
    """Validate model-facing render arguments and return normalized values.

    Used by both :func:`render_html_to_image` and the runner's RPC dispatcher,
    so an invalid call never spends the per-turn budget.  File bytes are checked
    here only for ``html``; reading ``html_path`` stays in the renderer.
    """
    if html is not None and not isinstance(html, str):
        raise HtmlRenderError("html must be a non-empty string")
    if html_path is not None and not isinstance(html_path, (str, Path)):
        raise HtmlRenderError("html_path must be a local file path")
    # Treat blank strings on the unused branch as omitted so OpenAI strict-schema
    # callers (which emit html_path="" alongside html) pass cleanly.
    has_html = isinstance(html, str) and bool(html.strip())
    raw_path = (str(html_path) if isinstance(html_path, Path) else (html_path or "")).strip()
    has_path = bool(raw_path)
    if has_html == has_path:
        raise HtmlRenderError("Provide exactly one of html or html_path")
    normalized_html = None
    normalized_path = None
    if has_html:
        if len(html.encode("utf-8")) > MAX_HTML_BYTES:
            raise HtmlRenderError(f"html exceeds {MAX_HTML_BYTES // 1024} KiB")
        normalized_html = html
    else:
        if "\x00" in raw_path:
            raise HtmlRenderError("html_path must be a non-empty local file path")
        if _URL_RE.match(raw_path):
            raise HtmlRenderError("html_path must be a local file path, not a URL")
        normalized_path = raw_path

    normalized_width = _validate_int(width, "width", MIN_WIDTH, MAX_WIDTH)
    if height is None:
        normalized_height = DEFAULT_HEIGHT
    else:
        normalized_height = _validate_int(height, "height", MIN_HEIGHT, MAX_HEIGHT)
    if not isinstance(full_page, bool):
        raise HtmlRenderError("full_page must be a boolean")
    normalized_dpr = _validate_dpr(device_scale_factor)
    normalized_wait = _validate_int(wait_ms, "wait_ms", 0, MAX_WAIT_MS)
    return {
        "html": normalized_html,
        "html_path": normalized_path,
        "width": normalized_width,
        "height": normalized_height,
        "full_page": full_page,
        "device_scale_factor": normalized_dpr,
        "wait_ms": normalized_wait,
    }


_FONT_WAIT_JS = r"""
(ms) => {
  const ready = (document.fonts && document.fonts.ready)
    ? document.fonts.ready.catch(() => undefined)
    : Promise.resolve();
  return Promise.race([
    ready,
    new Promise(resolve => setTimeout(resolve, Math.max(0, Number(ms) || 0))),
  ]);
}
"""

_WAIT_IMAGES_JS = r"""
(ms) => new Promise(resolve => {
  const complete = () => Array.from(document.images).every(img => img.complete);
  if (complete()) { resolve('done'); return; }
  let finished = false;
  const finish = value => {
    if (finished) return;
    finished = true;
    resolve(value);
  };
  const timer = setTimeout(() => finish('timeout'), Math.max(0, Number(ms) || 0));
  const poll = () => {
    if (finished) return;
    if (complete()) {
      clearTimeout(timer);
      finish('done');
    } else {
      setTimeout(poll, 100);
    }
  };
  setTimeout(poll, 100);
})
"""

_FORCE_IMAGES_JS = r"""
() => {
  const images = Array.from(document.images);
  const pending = images.filter(img => !img.complete);
  for (const img of pending) {
    try { img.dataset.renderTimedOut = '1'; } catch (error) {}
    try { img.dispatchEvent(new Event('error')); } catch (error) {}
    try { img.removeAttribute('src'); } catch (error) {}
  }
  return pending.length;
}
"""

_IMAGE_STATS_JS = r"""
() => {
  const images = Array.from(document.images);
  return {
    loaded: images.filter(img => img.complete && img.naturalWidth > 0).length,
    failed: images.filter(img =>
      img.dataset.renderTimedOut === '1'
      || (img.complete && img.naturalWidth === 0)
    ).length,
    total: images.length,
  };
}
"""

_HEIGHT_JS = r"""
() => Math.ceil(Math.max(
  document.documentElement.scrollHeight,
  document.body ? document.body.scrollHeight : 0
))
"""


async def _dismiss_quietly(dialog):
    try:
        dismiss = getattr(dialog, "dismiss", None)
        if dismiss is not None:
            await dismiss()
    except Exception:
        pass


async def _measure_height(page):
    try:
        raw = await page.evaluate(_HEIGHT_JS)
    except Exception as exc:
        if is_disconnect_error(exc):
            raise
        raise HtmlRenderError("Could not measure the rendered HTML page") from None
    try:
        value = float(raw)
    except (TypeError, ValueError):
        raise HtmlRenderError("Could not measure the rendered HTML page") from None
    if value != value or value <= 0:
        raise HtmlRenderError("Rendered HTML page is empty")
    return int(math.ceil(value))


async def _render_page(page, *, file_url, width, height, full_page, dpr, wait_ms,
                       resource_timeout_seconds, timeout_seconds, artifacts_dir):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_seconds

    def remaining():
        return max(0.0, deadline - loop.time())

    if hasattr(page, "on"):
        def _on_dialog(dialog):
            asyncio.ensure_future(_dismiss_quietly(dialog))
        page.on("dialog", _on_dialog)

    if hasattr(page, "setViewport"):
        await page.setViewport({
            "width": width,
            "height": height,
            "deviceScaleFactor": dpr,
        })

    nav_budget = min(remaining(), max(1.0, timeout_seconds * 0.7))
    nav_timeout_ms = max(100, int(nav_budget * 1000))
    try:
        await page.goto(
            file_url,
            {"waitUntil": "domcontentloaded", "timeout": nav_timeout_ms},
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        if is_disconnect_error(exc):
            raise
        if isinstance(exc, (asyncio.TimeoutError, TimeoutError)):
            raise HtmlRenderError("HTML render timed out while loading the page") from None
        raise HtmlRenderError(f"HTML navigation failed: {type(exc).__name__}") from None

    # Fonts: bounded at 3 s; a page that never resolves its font promise still
    # renders with the fallback font stack instead of hanging the screenshot.
    font_budget = min(3.0, remaining())
    if font_budget > 0:
        try:
            await asyncio.wait_for(
                page.evaluate(_FONT_WAIT_JS, int(font_budget * 1000)),
                timeout=font_budget + 0.05,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if is_disconnect_error(exc):
                raise

    resource_budget = min(resource_timeout_seconds, remaining())
    timed_out_images = 0
    state = "timeout"
    if resource_budget > 0:
        try:
            state = await asyncio.wait_for(
                page.evaluate(_WAIT_IMAGES_JS, int(resource_budget * 1000)),
                timeout=resource_budget + 0.25,
            )
        except asyncio.CancelledError:
            raise
        except asyncio.TimeoutError:
            state = "timeout"
        except Exception as exc:
            if is_disconnect_error(exc):
                raise
            state = "timeout"
    if state != "done":
        try:
            pending = await page.evaluate(_FORCE_IMAGES_JS)
            try:
                timed_out_images = max(0, int(pending or 0))
            except (TypeError, ValueError):
                timed_out_images = 0
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if is_disconnect_error(exc):
                raise

    settle_budget = min(wait_ms / 1000.0, remaining()) if wait_ms > 0 else 0.0
    if settle_budget > 0:
        await asyncio.sleep(settle_budget)

    loaded_images = 0
    failed_images = timed_out_images
    try:
        stats = await page.evaluate(_IMAGE_STATS_JS)
        if isinstance(stats, dict):
            try:
                loaded_images = max(0, int(stats.get("loaded") or 0))
            except (TypeError, ValueError):
                loaded_images = 0
            try:
                failed_images = max(0, int(stats.get("failed") or 0))
            except (TypeError, ValueError):
                failed_images = timed_out_images
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        if is_disconnect_error(exc):
            raise

    if full_page:
        content_height = await _measure_height(page)
        if content_height > MAX_FULL_PAGE_HEIGHT:
            raise HtmlRenderError(
                f"Rendered page height ({content_height}px) exceeds limit "
                f"({MAX_FULL_PAGE_HEIGHT}px); shorten content or split into multiple images"
            )
    else:
        content_height = height

    note = ""
    if dpr > 1.0 and (
        content_height * dpr > MAX_PHYSICAL_DIMENSION
        or width * content_height * dpr * dpr > MAX_OUTPUT_PIXELS
    ):
        dpr = 1.0
        note = (
            "device_scale_factor was automatically reduced to 1x to stay within "
            "the output height/pixel limits"
        )
        if hasattr(page, "setViewport"):
            await page.setViewport({
                "width": width,
                "height": height,
                "deviceScaleFactor": dpr,
            })
        if full_page:
            content_height = await _measure_height(page)
            if content_height > MAX_FULL_PAGE_HEIGHT:
                raise HtmlRenderError(
                    f"Rendered page height ({content_height}px) exceeds limit "
                    f"({MAX_FULL_PAGE_HEIGHT}px); shorten content or split into multiple images"
                )

    estimated_pixels = int(width * content_height * dpr * dpr)
    if estimated_pixels > MAX_OUTPUT_PIXELS:
        raise HtmlRenderError(
            f"Rendered image would exceed {MAX_OUTPUT_PIXELS} pixels "
            f"({width}x{content_height} at {dpr:g}x); shorten content or lower device_scale_factor"
        )

    try:
        raw = await page.screenshot({"type": "png", "fullPage": bool(full_page)})
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        if is_disconnect_error(exc):
            raise
        raise HtmlRenderError(f"HTML screenshot failed: {type(exc).__name__}") from None
    if isinstance(raw, bytearray):
        raw = bytes(raw)
    if not isinstance(raw, bytes) or not raw:
        raise HtmlRenderError("Chromium returned no PNG data")
    if len(raw) > MAX_OUTPUT_BYTES:
        raise HtmlRenderError(
            "Rendered PNG exceeds the 16 MiB output limit; shorten content or "
            "reduce device_scale_factor"
        )
    try:
        with Image.open(BytesIO(raw)) as probe:
            fmt = str(probe.format or "").upper()
            out_width, out_height = probe.size
            if fmt != "PNG":
                raise HtmlRenderError("Chromium returned a non-PNG image")
            if not 1 <= out_width * out_height <= MAX_OUTPUT_PIXELS:
                raise HtmlRenderError(
                    f"Rendered PNG exceeds {MAX_OUTPUT_PIXELS} pixels "
                    f"({out_width}x{out_height})"
                )
            probe.verify()
    except HtmlRenderError:
        raise
    except Exception:
        raise HtmlRenderError("Chromium returned an invalid PNG image") from None

    output_path = artifacts_dir / f"html-{uuid.uuid4().hex[:12]}.png"
    try:
        output_path.write_bytes(raw)
    except OSError:
        raise HtmlRenderError("Could not save the rendered PNG") from None
    return {
        "ok": True,
        "delivered": False,
        "file_path": str(output_path.resolve()),
        "format": "PNG",
        "width": out_width,
        "height": out_height,
        "bytes": len(raw),
        "device_scale_factor": dpr,
        "loaded_images": loaded_images,
        "failed_images": failed_images,
        "timed_out_images": timed_out_images,
        "note": note,
    }


async def render_html_to_image(
    *,
    artifacts_dir: Path,
    html: str | None = None,
    html_path: str | Path | None = None,
    width: int = DEFAULT_WIDTH,
    height: int | None = None,
    full_page: bool = True,
    device_scale_factor: float = DEFAULT_DEVICE_SCALE_FACTOR,
    wait_ms: int = DEFAULT_WAIT_MS,
    pool=None,
    timeout_seconds: float | None = None,
    resource_timeout_seconds: float | None = None,
    max_concurrency: int | None = None,
) -> dict:
    """Render one HTML document to PNG and return metadata without sending it."""
    validated = validate_html_render_request(
        html=html,
        html_path=html_path,
        width=width,
        height=height,
        full_page=full_page,
        device_scale_factor=device_scale_factor,
        wait_ms=wait_ms,
    )
    effective_timeout = _effective_timeout(timeout_seconds)
    effective_resource = _effective_resource_timeout(resource_timeout_seconds)
    limit = _effective_max_concurrency(max_concurrency)
    artifacts = Path(artifacts_dir)
    try:
        artifacts.mkdir(parents=True, exist_ok=True)
    except OSError:
        raise HtmlRenderError("Could not prepare the artifacts directory") from None

    source_html = validated["html"]
    temp_html = None
    created_temp = False
    try:
        if validated["html_path"] is not None:
            source_path = Path(validated["html_path"])
            try:
                if source_path.is_symlink() or not source_path.is_file():
                    raise HtmlRenderError("html_path must be a regular file")
                raw_source = source_path.read_bytes()
            except HtmlRenderError:
                raise
            except OSError:
                raise HtmlRenderError("html_path is unavailable") from None
            if len(raw_source) > MAX_HTML_FILE_BYTES:
                raise HtmlRenderError(
                    f"html_path exceeds {MAX_HTML_FILE_BYTES // (1024 * 1024)} MiB"
                )
            try:
                source_html = raw_source.decode("utf-8")
            except UnicodeDecodeError:
                raise HtmlRenderError("html_path must be UTF-8 encoded HTML") from None
            if not source_html.strip():
                raise HtmlRenderError("HTML file is empty")
            try:
                inside_artifacts = source_path.resolve().is_relative_to(
                    artifacts.resolve()
                )
            except (OSError, ValueError):
                inside_artifacts = False
            if inside_artifacts and source_path.suffix.lower() in {".html", ".htm"}:
                # Authorized local HTML artifact: reuse it directly and never delete it.
                temp_html = source_path.resolve()
            else:
                # Copy into artifacts under a .html filename so Chromium always
                # parses it as text/html (even if the source was .txt) and relative
                # assets resolve from a stable directory; the original is untouched.
                temp_html = artifacts / f".render-{uuid.uuid4().hex}.html"
                created_temp = True
                temp_html.write_text(source_html, encoding="utf-8")
        else:
            temp_html = artifacts / f".render-{uuid.uuid4().hex}.html"
            created_temp = True
            temp_html.write_text(source_html, encoding="utf-8")

        file_url = temp_html.resolve().as_uri()
        initial_height = validated["height"]

        async def _run():
            async def render(page):
                return await _render_page(
                    page,
                    file_url=file_url,
                    width=validated["width"],
                    height=initial_height,
                    full_page=validated["full_page"],
                    dpr=validated["device_scale_factor"],
                    wait_ms=validated["wait_ms"],
                    resource_timeout_seconds=effective_resource,
                    timeout_seconds=effective_timeout,
                    artifacts_dir=artifacts,
                )
            return await (pool or screenshot_browser).run(render)

        async with _semaphore_for(limit):
            try:
                return await asyncio.wait_for(_run(), timeout=effective_timeout)
            except asyncio.TimeoutError:
                raise HtmlRenderError(
                    f"HTML render timed out after {effective_timeout:g}s"
                ) from None
    finally:
        if created_temp and temp_html is not None:
            try:
                temp_html.unlink(missing_ok=True)
            except OSError:
                pass
