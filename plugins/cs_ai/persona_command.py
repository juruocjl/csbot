"""Group command helpers for ``/ai人设``.

Kept free of NoneBot imports so the wording, permission rule and switch flow
can be unit-tested without booting the bot or touching the database.  The
plugin entry only supplies runtime-config readers/writers and the SUPERUSER
result.
"""
from __future__ import annotations

from typing import Awaitable, Callable

from ai_runtime.persona import (
    DISPLAY_NAMES,
    PERSONA_MODE_LABELS,
    normalize_persona_setting,
    resolve_base_persona,
)

SWITCH_USAGE = "切换用法：/ai人设 自动|白龙娘|大肥鱼（仅管理员或超级用户可执行）"


def _model_name(model: str | None) -> str:
    return str(model or "").strip() or "未配置"


def format_persona_status(mode: str, model: str | None, provider: str | None) -> str:
    """Current config, current model and the persona actually in effect."""
    effective = resolve_base_persona(mode, provider=provider, model=model)
    return (
        f"当前 AI 基础人设配置：{PERSONA_MODE_LABELS.get(mode, mode)}\n"
        f"当前 AI 模型：{_model_name(model)}\n"
        f"当前实际生效：{DISPLAY_NAMES[effective]}\n"
        "可选：自动（auto，随模型自动切换）、GPT白龙娘（dragon）、大肥鱼（fish）\n"
        f"{SWITCH_USAGE}"
    )


def format_persona_switched(mode: str, model: str | None, provider: str | None) -> str:
    effective = resolve_base_persona(mode, provider=provider, model=model)
    return (
        f"已切换 AI 基础人设：{PERSONA_MODE_LABELS.get(mode, mode)}。\n"
        f"当前 AI 模型：{_model_name(model)}；当前实际生效：{DISPLAY_NAMES[effective]}。\n"
        "保存后无需重启，下一轮 AI 对话立即生效。"
    )


def format_persona_denied() -> str:
    return "只有管理员或超级用户才能切换 AI 基础人设；当前可直接使用 /ai人设 查看。"


def format_persona_unknown(raw: str) -> str:
    shown = str(raw or "").strip()
    if len(shown) > 40:
        shown = shown[:40] + "…"
    return (
        f"无法识别人设：{shown or '（空）'}\n"
        "可选：自动（auto）、GPT白龙娘（dragon）、大肥鱼（fish）\n"
        f"{SWITCH_USAGE}"
    )


async def handle_persona_command(
    raw_args: str,
    *,
    read_mode: Callable[[], Awaitable[str]],
    read_model: Callable[[], Awaitable[str]],
    provider: str | None,
    is_admin: bool,
    write_mode: Callable[[str, str], Awaitable[object]] | None = None,
    updated_by: str = "",
) -> str:
    """Render status for everyone; apply a validated switch only for admins."""
    mode = await read_mode()
    model = await read_model()
    argument = str(raw_args or "").strip()
    if not argument:
        return format_persona_status(mode, model, provider)
    if not is_admin:
        return format_persona_denied()
    try:
        normalized = normalize_persona_setting(argument)
    except ValueError:
        return format_persona_unknown(argument)
    if write_mode is None:
        raise ValueError("persona switch writer is not configured")
    await write_mode(normalized, updated_by)
    return format_persona_switched(normalized, model, provider)


async def is_persona_admin(event, *, superuser: bool = False, storage=None) -> bool:
    """SUPERUSER or the bot-maintained elected group admin, matching fudu.

    QQ owner/admin roles are intentionally *not* consulted: the rest of the
    repository authorises bot management through ``adminqq``/``adminqqalive``.
    """
    if superuser:
        return True
    try:
        session_id = str(event.get_session_id())
    except Exception:
        return False
    if not session_id.startswith("group_"):
        return False
    parts = session_id.split("_")
    if len(parts) < 2 or not parts[1]:
        return False
    gid = parts[1]
    try:
        uid = str(event.get_user_id()).strip()
    except Exception:
        return False
    if not uid:
        return False
    if storage is None:
        from plugins.utils import local_storage as storage
    try:
        admin = str(await storage.get(f"adminqq{gid}") or "").strip()
        alive = str(await storage.get(f"adminqqalive{gid}", "0") or "0").strip()
    except Exception:
        return False
    return bool(admin) and admin == uid and alive not in ("", "0", "false", "False")
