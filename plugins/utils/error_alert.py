"""运行时 ``ERROR`` 日志 -> Matrix 告警 Sink（配置驱动、默认关闭）。

设计约束（对应 ``AGENTS.md`` 的要求）：

* **默认安全关闭**：只有设置了 ``CSBOT_ERROR_ALERT_URL`` 才注册 Sink 并启动
  后台线程；离线单测/无 hub 环境完全零副作用。
* **完全非阻塞**：Loguru Sink 只做字段提取与 ``queue.put_nowait``，有界队列
  （默认 64）满时丢弃并累计数量，绝不在日志线程里做 HTTP。
* **防递归**：本模块不导入、不调用 Loguru；投递异常只写 ``sys.stderr``。
* **去重冷却**：``(module, function, 异常类型/规范化首行)`` 生成指纹，冷却期
  内只累计次数，恢复推送时标注“冷却期内合并 N 次”。
* **脱敏与窄屏**：Bearer/token/password/api_key/数据库 DSN 等自动打码，单条
  Markdown 不超过 260 字。

``install_error_alert_sink()`` 由 ``bot.py`` 在插件加载前调用；独立函数与类
均可离线单测。
"""
from __future__ import annotations

import json
import os
import queue
import re
import sys
import threading
import time
import urllib.request
from typing import Any, Callable, NamedTuple

DEFAULT_ROOM = "csbot"
DEFAULT_COOLDOWN_SEC = 600.0
DEFAULT_MENTION = "@csbot"
DEFAULT_TIMEOUT_SEC = 3.0
DEFAULT_QUEUE_SIZE = 64
MAX_ALERT_CHARS = 260

_ENV_URL = "CSBOT_ERROR_ALERT_URL"
_ENV_ROOM = "CSBOT_ERROR_ALERT_ROOM"
_ENV_COOLDOWN = "CSBOT_ERROR_ALERT_COOLDOWN_SEC"
_ENV_MENTION = "CSBOT_ERROR_ALERT_MENTION"

_WS_RE = re.compile(r"\s+")
_UUID_RE = re.compile(
    r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b",
    re.IGNORECASE,
)
_HEX_RE = re.compile(r"\b(?:0x)?[0-9a-f]{8,}\b", re.IGNORECASE)
_DIGITS_RE = re.compile(r"\d+")

# 脱敏：顺序很重要（先整体 DSN/URL，再 key=value，最后裸 key）。
_BEARER_RE = re.compile(r"(?i)\b(bearer)\s+[A-Za-z0-9._~+/=-]{4,}")
_API_KEY_RE = re.compile(
    r"\b(?:sk|pk|ghp|gho|github_pat|xox[baprs])[-_][A-Za-z0-9_-]{8,}"
)
_DSN_RE = re.compile(
    r"(?i)\b(postgres(?:ql)?(?:\+[a-z0-9]+)?|mysql(?:\+[a-z0-9]+)?|mariadb|"
    r"redis|mongodb(?:\+srv)?|amqp)://[^\s\"'<>()\[\]{}，。；、]+"
)
_URL_AUTH_RE = re.compile(r"(?i)\b(https?://)([^/\s:@]+):([^/\s@]+)@")
_SECRET_KV_RE = re.compile(
    r"(?i)\b(token|password|passwd|pwd|secret|api[_-]?key|access[_-]?key|"
    r"access[_-]?token|refresh[_-]?token|client[_-]?secret)"
    r"(\s*[:=]\s*)(['\"]?)([^\s'\"，,;；&]+)"
)
_AUTH_HEADER_RE = re.compile(
    r"(?i)\b(authorization)(\s*[:=]\s*)(bearer|basic|token)?\s*([^\r\n]+)"
)


def _mask_auth_header(match: re.Match) -> str:
    prefix = f"{match.group(1)}{match.group(2)}"
    scheme = match.group(3)
    return f"{prefix}{scheme} ***" if scheme else f"{prefix}***"


def sanitize_secrets(text: Any) -> str:
    """把常见凭据形态替换为 ``***``，不影响正常报错文本。"""
    value = str(text or "")
    value = _BEARER_RE.sub(lambda match: f"{match.group(1)} ***", value)
    value = _AUTH_HEADER_RE.sub(_mask_auth_header, value)
    value = _DSN_RE.sub(lambda match: f"{match.group(1)}://***", value)
    value = _URL_AUTH_RE.sub(lambda match: f"{match.group(1)}***@", value)
    value = _SECRET_KV_RE.sub(
        lambda match: f"{match.group(1)}{match.group(2)}{match.group(3)}***",
        value,
    )
    value = _API_KEY_RE.sub("***", value)
    return value


def _normalize_message(message: Any) -> str:
    value = sanitize_secrets(message)
    value = value.splitlines()[0] if value else ""
    value = _UUID_RE.sub("<id>", value)
    value = _HEX_RE.sub("<id>", value)
    value = _DIGITS_RE.sub("<n>", value)
    value = _WS_RE.sub(" ", value).strip()
    return value[:160]


def build_fingerprint(module: Any, function: Any, exc_type: Any, message: Any) -> str:
    """稳定指纹：``module:function:异常类型:规范化首行``（数字/ID 归一）。"""
    detail = _normalize_message(message)
    kind = str(exc_type or "").strip()
    if kind:
        detail = f"{kind}: {detail}" if detail else kind
    return f"{module or 'unknown'}:{function or '?'}:{detail[:140]}"


def build_alert_text(
    mention: str,
    module: Any,
    function: Any,
    exc_type: Any,
    message: Any,
    merged: int = 0,
    *,
    max_chars: int = MAX_ALERT_CHARS,
) -> str:
    """生成窄屏 Markdown；任何输入都不会超过 ``max_chars`` 个字符。"""
    summary = _WS_RE.sub(" ", sanitize_secrets(message)).strip()
    kind = str(exc_type or "").strip()
    if kind:
        if not summary:
            summary = kind
        elif not summary.lower().startswith(kind.lower()):
            summary = f"{kind}: {summary}"
    if not summary:
        summary = "未提供错误详情"

    location = f"{module or 'unknown'}.{function or '?'}"
    if len(location) > 48:
        location = location[:47] + "…"

    header = f"{mention} **CSBot ERROR**" if str(mention or "").strip() else "**CSBot ERROR**"
    merge_note = f"（冷却期内合并 {int(merged)} 次）" if merged and int(merged) > 0 else ""

    fixed = len(header) + 1 + len("位置：") + len(location) + 1 + len("摘要：") + len(merge_note)
    available = int(max_chars) - fixed
    if available < 8:
        # 位置过长时先压缩位置，把空间让给报错摘要。
        keep = max(8, len(location) + available - 8)
        location = location[:keep] + "…"
        fixed = len(header) + 1 + len("位置：") + len(location) + 1 + len("摘要：") + len(merge_note)
        available = int(max_chars) - fixed
    available = max(4, available)
    if len(summary) > available:
        summary = summary[: available - 1] + "…"

    text = f"{header}\n位置：{location}\n摘要：{summary}{merge_note}"
    if len(text) > int(max_chars):
        text = text[: int(max_chars) - 1] + "…"
    return text


def _post_json(url: str, payload: dict[str, str], timeout_sec: float) -> None:
    """最小 HTTP POST；失败异常交给调用方统一吞掉。"""
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    request = urllib.request.Request(
        url,
        data=data,
        method="POST",
        headers={"Content-Type": "application/json; charset=utf-8"},
    )
    # 本机 hub 走回环，显式禁用环境代理，避免代理变量把它带偏。
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(request, timeout=max(0.5, float(timeout_sec))) as response:
        response.read(2048)


class _Event(NamedTuple):
    module: str
    function: str
    message: str
    exc_type: str


class ErrorAlertSink:
    """Loguru Sink + 有界队列 + 冷却去重 + 后台投递线程。"""

    def __init__(
        self,
        url: str,
        *,
        room: str = DEFAULT_ROOM,
        cooldown_sec: float = DEFAULT_COOLDOWN_SEC,
        mention: str = DEFAULT_MENTION,
        timeout_sec: float = DEFAULT_TIMEOUT_SEC,
        queue_size: int = DEFAULT_QUEUE_SIZE,
        poster: Callable[[str, dict[str, str], float], None] | None = None,
        clock: Callable[[], float] = time.monotonic,
        max_chars: int = MAX_ALERT_CHARS,
    ) -> None:
        self.url = str(url or "").strip()
        self.room = str(room or DEFAULT_ROOM)
        self.cooldown_sec = max(0.0, float(cooldown_sec))
        self.mention = str(mention or "")
        self.timeout_sec = max(0.5, float(timeout_sec))
        self.max_chars = int(max_chars)
        self._poster = poster or _post_json
        self._clock = clock
        self._queue: queue.Queue[_Event | None] = queue.Queue(maxsize=max(1, int(queue_size)))
        self._lock = threading.Lock()
        self._cooldowns: dict[str, dict[str, float]] = {}
        self._dropped = 0
        self._suppressed = 0
        self._sent = 0
        self._delivery_failures = 0
        self._worker: threading.Thread | None = None

    @property
    def enabled(self) -> bool:
        return bool(self.url)

    @property
    def stats(self) -> dict[str, int]:
        with self._lock:
            return {
                "queued": self._queue.qsize(),
                "dropped": self._dropped,
                "suppressed": self._suppressed,
                "sent": self._sent,
                "delivery_failures": self._delivery_failures,
                "fingerprints": len(self._cooldowns),
            }

    def start(self) -> "ErrorAlertSink":
        if not self.enabled:
            return self
        with self._lock:
            if self._worker is None:
                worker = threading.Thread(
                    target=self._run,
                    name="csbot-error-alert",
                    daemon=True,
                )
                worker.start()
                self._worker = worker
        return self

    def handle(self, message: Any) -> None:
        """Loguru sink 入口：只入队，绝不阻塞/抛异常/再次记日志。"""
        try:
            record = getattr(message, "record", None)
            if record is None:
                return
            text = str(record.get("message") or "")
            exception = record.get("exception")
            exc_type = ""
            if exception is not None:
                exc_type = str(getattr(getattr(exception, "type", None), "__name__", "") or "")
                if not text:
                    value = getattr(exception, "value", None)
                    text = str(value or exc_type)
            event = _Event(
                module=str(record.get("name") or record.get("module") or "unknown"),
                function=str(record.get("function") or "?"),
                message=text,
                exc_type=exc_type,
            )
        except Exception:
            return
        try:
            self._queue.put_nowait(event)
        except queue.Full:
            with self._lock:
                self._dropped += 1
        except Exception:
            pass

    def flush(self, timeout: float = 2.0) -> bool:
        """等待队列清空（主要给离线单测用）；超时返回 False。"""
        deadline = time.monotonic() + max(0.0, float(timeout))
        while time.monotonic() < deadline:
            if self._queue.unfinished_tasks == 0:
                return True
            time.sleep(0.01)
        return self._queue.unfinished_tasks == 0

    def close(self, timeout: float = 2.0) -> None:
        worker = self._worker
        if worker is None:
            return
        while True:
            try:
                self._queue.put_nowait(None)
                break
            except queue.Full:
                try:
                    self._queue.get_nowait()
                    self._queue.task_done()
                except queue.Empty:
                    break
        worker.join(max(0.0, float(timeout)))
        self._worker = None

    # -- internals ---------------------------------------------------------
    def _run(self) -> None:
        while True:
            event = self._queue.get()
            try:
                if event is None:
                    return
                self._process(event)
            except Exception:
                pass
            finally:
                self._queue.task_done()

    def _process(self, event: _Event) -> None:
        fingerprint = build_fingerprint(
            event.module, event.function, event.exc_type, event.message
        )
        now = self._clock()
        with self._lock:
            state = self._cooldowns.get(fingerprint)
            if state is not None and now - state["last"] < self.cooldown_sec:
                state["merged"] += 1
                self._suppressed += 1
                return
            merged = int(state["merged"]) if state is not None else 0
            # 先占冷却位再投递：hub 故障时也不会在冷却期内反复重试。
            self._cooldowns[fingerprint] = {"last": now, "merged": 0}
            if len(self._cooldowns) > 1024:
                oldest = sorted(self._cooldowns, key=lambda key: self._cooldowns[key]["last"])
                for key in oldest[:256]:
                    self._cooldowns.pop(key, None)

        text = build_alert_text(
            self.mention,
            event.module,
            event.function,
            event.exc_type,
            event.message,
            merged,
            max_chars=self.max_chars,
        )
        try:
            self._poster(self.url, {"room": self.room, "text": text}, self.timeout_sec)
            with self._lock:
                self._sent += 1
        except Exception as exc:  # 只写 stderr，严禁回到 Loguru 造成递归风暴。
            with self._lock:
                self._delivery_failures += 1
            try:
                print(
                    f"[csbot-error-alert] delivery failed: {type(exc).__name__}",
                    file=sys.stderr,
                )
            except Exception:
                pass


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or not str(raw).strip():
        return float(default)
    try:
        value = float(str(raw).strip())
    except (TypeError, ValueError):
        return float(default)
    return value if value >= 0 else float(default)


_installed_sink: ErrorAlertSink | None = None
_install_lock = threading.Lock()


def install_error_alert_sink(logger: Any = None) -> ErrorAlertSink | None:
    """读取环境变量并注册 ``ERROR`` Sink；未配置 URL 时返回 ``None``。"""
    global _installed_sink
    url = str(os.getenv(_ENV_URL, "") or "").strip()
    if not url:
        return None
    with _install_lock:
        if _installed_sink is not None:
            return _installed_sink
        sink = ErrorAlertSink(
            url,
            room=os.getenv(_ENV_ROOM, DEFAULT_ROOM) or DEFAULT_ROOM,
            cooldown_sec=_env_float(_ENV_COOLDOWN, DEFAULT_COOLDOWN_SEC),
            mention=os.getenv(_ENV_MENTION, DEFAULT_MENTION),
        )
        if logger is None:
            from loguru import logger as _logger  # 仅此处需要，Sink 本身不依赖

            logger = _logger
        if not sink.enabled:  # pragma: no cover - url 已判空，保留防御
            return None
        logger.add(sink.handle, level="ERROR", backtrace=False, diagnose=False)
        sink.start()
        _installed_sink = sink
        return sink
