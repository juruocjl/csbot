"""纯逻辑：从完美 ``detailStats/v2`` 的 ``ladderScoreList`` 推断当前赛季。

``startTime`` 是 UTC 时间（例如 ``2026-12-01 16:00:00`` 表示北京时间
``2026-12-02 00:00:00``）。本模块不访问网络、数据库或 NoneBot，仅做解析与
决策，便于离线单测。
"""

from __future__ import annotations

from datetime import datetime, timezone
import re
from typing import Any


SEASON_PATTERN = re.compile(r"^S([1-9]\d*)$")
START_TIME_FORMAT = "%Y-%m-%d %H:%M:%S"


def parse_season_number(value: Any) -> int | None:
    """把 ``S26`` 解析为 ``26``；非法值返回 ``None``。"""
    if not isinstance(value, str):
        return None
    match = SEASON_PATTERN.fullmatch(value.strip())
    if match is None:
        return None
    try:
        return int(match.group(1))
    except ValueError:  # pragma: no cover - 正则已保证可转换
        return None


def parse_start_time_utc(value: Any) -> datetime | None:
    """解析完美下发的 UTC ``startTime``；格式异常返回 ``None``。"""
    if not isinstance(value, str):
        return None
    try:
        return datetime.strptime(value.strip(), START_TIME_FORMAT)
    except (TypeError, ValueError):
        return None


def _normalize_now_utc(now_utc: datetime | None) -> datetime:
    if now_utc is None:
        return datetime.now(timezone.utc).replace(tzinfo=None)
    if now_utc.tzinfo is not None:
        return now_utc.astimezone(timezone.utc).replace(tzinfo=None)
    return now_utc


def detect_active_season_pair(
    ladder_score_list: Any, *, now_utc: datetime | None = None
) -> tuple[str, str] | None:
    """返回 ``(当前赛季, 上赛季)``；没有已开赛的有效条目时返回 ``None``。

    规则：
    - 只接受 ``season`` 匹配 ``^S[1-9]\\d*$`` 且 ``startTime`` 合法的字典条目；
    - 只保留 ``startTime <= now_utc`` 的已开赛赛季，过滤未来占位条；
    - 按赛季号去重、升序，最大者为当前赛季；
    - 上赛季取次大者，缺失时仅在 ``n >= 2`` 时回退到 ``S{n-1}``。
    """
    if not isinstance(ladder_score_list, list):
        return None

    now = _normalize_now_utc(now_utc)
    started: dict[int, str] = {}
    for item in ladder_score_list:
        if not isinstance(item, dict):
            continue
        number = parse_season_number(item.get("season"))
        start_time = parse_start_time_utc(item.get("startTime"))
        if number is None or start_time is None or start_time > now:
            continue
        started[number] = f"S{number}"

    if not started:
        return None

    numbers = sorted(started)
    current_number = numbers[-1]
    previous_number = numbers[-2] if len(numbers) >= 2 else current_number - 1
    if previous_number < 1:
        return None
    return started[current_number], f"S{previous_number}"


def should_advance_season(current_season: Any, detected_current: Any) -> bool:
    """仅在检测赛季号严格大于当前配置时返回 ``True``，防止回退/覆写。"""
    current_number = parse_season_number(current_season)
    detected_number = parse_season_number(detected_current)
    if current_number is None or detected_number is None:
        return False
    return detected_number > current_number
