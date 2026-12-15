"""Asynchronous maintainer issue reporting for the group AI.

The model calls ``report_issue`` when a tool keeps failing for reasons that are
not its own argument mistakes, or when data/environment problems block the
task.  The report is delivered through the same Matrix ``/notify`` channel and
configuration already used by ``plugins/utils/error_alert.py``, then returns
immediately so the conversation can continue honestly instead of burning
tokens retrying.

Only the model-provided summary/details/tool/severity fields are accepted;
group scope and run id are always supplied by the server-side runner.  Every
message is sanitized, capped at 1000 characters and posted with an 8 second
HTTP timeout.  A missing channel or delivery failure returns
``{"ok": False, "error": ...}`` and never raises into the conversation.
"""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path
import re
import sys
import threading

DEFAULT_ROOM = "csbot"
DEFAULT_MENTION = "@csbot"
DEFAULT_SEVERITY = "normal"
SEVERITIES = ("normal", "urgent")

MAX_ISSUE_REPORTS_PER_TURN = 2
MAX_SUMMARY_CHARS = 200
MAX_DETAILS_CHARS = 2000
MAX_TOOL_NAME_CHARS = 80
MAX_MESSAGE_CHARS = 1000
MAX_HTTP_TIMEOUT_SEC = 8.0
MIN_HTTP_TIMEOUT_SEC = 0.5

ENV_URL = "CSBOT_ERROR_ALERT_URL"
ENV_ROOM = "CSBOT_ERROR_ALERT_ROOM"
ENV_MENTION = "CSBOT_ERROR_ALERT_MENTION"

_CONFIGURED_ERROR = "maintainer notify channel is not configured"
_NOTIFY_MODULE_ERROR = "maintainer notify module is unavailable"
_ERROR_ALERT_PATH = (
    Path(__file__).resolve().parent.parent / "plugins" / "utils" / "error_alert.py"
)

_WS_RE = re.compile(r"\s+")
_error_alert_module = None
_error_alert_lock = threading.Lock()


def _load_error_alert():
    """Load the existing alert module by path without importing NoneBot plugins.

    ``bot.py`` installs the same file under ``csbot_error_alert``, so reuse the
    already-loaded module when present.  Keeping this lazy also means offline
    checks can import this module without a configured channel or bot startup.
    """
    global _error_alert_module
    if _error_alert_module is not None:
        return _error_alert_module
    with _error_alert_lock:
        if _error_alert_module is not None:
            return _error_alert_module
        existing = sys.modules.get("csbot_error_alert")
        if (existing is not None and hasattr(existing, "sanitize_secrets")
                and hasattr(existing, "_post_json")):
            _error_alert_module = existing
            return existing
        spec = importlib.util.spec_from_file_location(
            "csbot_error_alert", _ERROR_ALERT_PATH)
        if spec is None or spec.loader is None:
            raise RuntimeError("cannot load error_alert module")
        module = importlib.util.module_from_spec(spec)
        sys.modules.setdefault("csbot_error_alert", module)
        spec.loader.exec_module(module)
        _error_alert_module = module
        return module


def _clip(text: str, limit: int) -> str:
    """Bound ``text`` to ``limit`` characters, marking real truncation."""
    value = str(text or "")
    limit = int(limit)
    if limit <= 0:
        return ""
    if len(value) <= limit:
        return value
    if limit == 1:
        return "…"
    return value[: limit - 1] + "…"


def _optional_text(value, name: str, max_chars: int) -> str:
    # OpenAI strict-schema calls populate every optional parameter, often as
    # "" or null.  Both mean "not provided" for this tool.
    if value is None:
        return ""
    if not isinstance(value, str):
        raise ValueError(f"report_issue {name} must be a string.")
    text = value.strip()
    if len(text) > max_chars:
        raise ValueError(
            f"report_issue {name} must be at most {max_chars} characters.")
    return text


def validate_issue_report_request(*, summary=None, details=None,
                                  tool_name=None, severity=None) -> dict[str, str]:
    """Normalize model arguments, treating blank/null optional fields as absent."""
    if not isinstance(summary, str) or not summary.strip():
        raise ValueError(
            "report_issue summary is required and must be a non-empty string.")
    summary_value = summary.strip()
    if len(summary_value) > MAX_SUMMARY_CHARS:
        raise ValueError(
            f"report_issue summary must be at most {MAX_SUMMARY_CHARS} characters.")
    details_value = _optional_text(details, "details", MAX_DETAILS_CHARS)
    tool_value = _optional_text(tool_name, "tool_name", MAX_TOOL_NAME_CHARS)
    severity_value = _optional_text(severity, "severity", 16)
    if severity_value:
        severity_value = severity_value.lower()
        if severity_value not in SEVERITIES:
            raise ValueError("report_issue severity must be 'normal' or 'urgent'.")
    else:
        severity_value = DEFAULT_SEVERITY
    return {
        "summary": summary_value,
        "details": details_value,
        "tool_name": tool_value,
        "severity": severity_value,
    }


def build_issue_message(*, mention: str, summary: str, details: str,
                        tool_name: str, severity: str, scope: str,
                        run_id: str, sanitizer, max_chars: int = MAX_MESSAGE_CHARS) -> str:
    """Build the maintainer-facing report; the result never exceeds ``max_chars``."""
    def clean(value, limit: int) -> str:
        return _clip(sanitizer(str(value or "")), limit)

    header = f"{mention} **CSBot 报修**"
    severity_label = "紧急" if severity == "urgent" else "普通"
    lines = [
        header,
        f"问题：{clean(summary, MAX_SUMMARY_CHARS)}",
        f"级别：{severity_label}",
    ]
    tool_value = clean(tool_name, MAX_TOOL_NAME_CHARS)
    if tool_value:
        lines.append(f"工具：{tool_value}")
    lines.append(
        f"群：{clean(scope, 160) or '未知'} | "
        f"run_id：{clean(run_id, 160) or '未知'}")
    prefix = "\n".join(lines)
    if len(prefix) > max_chars:
        prefix = _clip(prefix, max_chars)
    details_value = sanitizer(str(details or ""))
    if details_value:
        marker = "\n细节：\n"
        room = max_chars - len(prefix) - len(marker)
        if room > 0:
            return prefix + marker + _clip(details_value, room)
    return prefix


def _resolve_timeout(value) -> float:
    if value is None:
        return MAX_HTTP_TIMEOUT_SEC
    try:
        number = float(value)
    except (TypeError, ValueError):
        return MAX_HTTP_TIMEOUT_SEC
    return min(MAX_HTTP_TIMEOUT_SEC, max(MIN_HTTP_TIMEOUT_SEC, number))


def _safe_error(exc: BaseException, sanitizer) -> str:
    text = sanitizer(f"{type(exc).__name__}: {exc}")
    return _clip(_WS_RE.sub(" ", text).strip(), 200)


def report_issue(*, summary, details="", tool_name="", severity="",
                 scope="", run_id="", url=None, room=None, mention=None,
                 timeout_sec=None, poster=None,
                 max_chars: int = MAX_MESSAGE_CHARS) -> dict:
    """Send one asynchronous maintainer report; never raises to the caller."""
    try:
        normalized = validate_issue_report_request(
            summary=summary, details=details, tool_name=tool_name,
            severity=severity)
    except ValueError as exc:
        return {"ok": False, "error": str(exc)}

    try:
        alert = _load_error_alert()
    except Exception as exc:
        return {"ok": False, "error": f"{_NOTIFY_MODULE_ERROR}: {type(exc).__name__}"}
    sanitizer = alert.sanitize_secrets

    url_value = (os.getenv(ENV_URL) if url is None else url) or ""
    url_value = str(url_value).strip()
    if not url_value:
        return {"ok": False, "error": _CONFIGURED_ERROR}
    room_value = (os.getenv(ENV_ROOM) if room is None else room) or ""
    room_value = str(room_value).strip() or DEFAULT_ROOM
    mention_value = (os.getenv(ENV_MENTION) if mention is None else mention) or ""
    mention_value = str(mention_value).strip() or DEFAULT_MENTION

    text = build_issue_message(
        mention=mention_value, summary=normalized["summary"],
        details=normalized["details"], tool_name=normalized["tool_name"],
        severity=normalized["severity"], scope=scope, run_id=run_id,
        sanitizer=sanitizer, max_chars=max_chars)
    post = poster if poster is not None else alert._post_json
    try:
        post(url_value, {"room": room_value, "text": text},
             _resolve_timeout(timeout_sec))
    except Exception as exc:
        return {
            "ok": False,
            "error": "maintainer notify delivery failed: "
                     + _safe_error(exc, sanitizer),
        }
    return {
        "ok": True,
        "room": room_value,
        "severity": normalized["severity"],
    }
