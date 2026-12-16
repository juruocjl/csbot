"""5EPlay tournament API client used by the event watcher."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from typing import Any, Mapping

import aiohttp
from nonebot import logger, require

from .logic import (
    SHANGHAI,
    EventInfo,
    discovery_time_windows,
    parse_event_list,
    parse_finished_matches,
    event_from_api,
)

get_session = require("utils").get_session


EVENT_LIST_URL = "https://app.5eplay.com/api/csgo/tournament/csgo_event_list_v1"
EVENT_SESSION_URL = "https://app.5eplay.com/api/tournament/event_session_list"

REQUEST_TIMEOUT_SECONDS = 20
MAX_DISCOVERY_PAGES = 2
_request_lock = asyncio.Lock()
_last_request = 0.0

REQUEST_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "zh-CN,zh;q=0.9",
    "Origin": "https://event.5eplay.com",
    "Referer": "https://event.5eplay.com/",
}


class FiveEApiError(RuntimeError):
    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


async def _request_json(
    method: str, url: str, **kwargs,
) -> Mapping[str, Any]:
    # Discovery and match polling share one request budget, including page turns.
    global _last_request
    async with _request_lock:
        loop = asyncio.get_running_loop()
        await asyncio.sleep(max(0.0, 2.0 - (loop.time() - _last_request)))
        _last_request = loop.time()
        return await _request_json_unthrottled(method, url, **kwargs)


async def _request_json_unthrottled(
    method: str,
    url: str,
    *,
    params: Mapping[str, Any] | None = None,
    data: Mapping[str, Any] | None = None,
) -> Mapping[str, Any]:
    session = get_session()
    try:
        async with session.request(
            method,
            url,
            params=params,
            json=data,
            headers=REQUEST_HEADERS,
            timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT_SECONDS),
        ) as response:
            if response.status != 200:
                raise FiveEApiError(
                    f"5E API 返回 HTTP {response.status}: {url}", response.status
                )
            raw = await response.read()
            try:
                payload = await asyncio.to_thread(json.loads, raw)
            except (UnicodeDecodeError, ValueError) as exc:
                raise FiveEApiError(f"5E API 返回了非 JSON 内容: {url}") from exc
    except asyncio.TimeoutError as exc:
        raise FiveEApiError(f"5E API 请求超时: {url}") from exc
    except aiohttp.ClientError as exc:
        raise FiveEApiError(f"5E API 网络错误: {url}: {exc}") from exc

    if not isinstance(payload, Mapping):
        raise FiveEApiError(f"5E API 返回结构异常: {url}")
    if payload.get("success") is False or payload.get("status") is False:
        message = payload.get("message") or payload.get("error") or "未知错误"
        raise FiveEApiError(f"5E API 返回失败: {url}: {message}")
    return payload


def _discovery_payload(
    page_token: str, window: tuple[str, str], team_id: str = ""
) -> dict[str, Any]:
    start, end = window
    return {
        "tournaments_options": {
            "cursor": "",
            "player_id": "",
            "time_value": f"{start}_{end}",
            "team_id": team_id,
            "time_type": "self",
            "tt_series": [],
            "grade": [],
            "tt_bonus": [],
            "page_token": page_token,
        }
    }


async def fetch_events(now: datetime | None = None, *, team_id: str = "") -> list[EventInfo]:
    """Discover events in a bounded window around now.

    The API is only asked for the current/upcoming window (one day back and 30
    days ahead), not the full event history.  At most two pages are read.
    """
    now = now or datetime.now(SHANGHAI)
    events: dict[int, EventInfo] = {}
    for window in discovery_time_windows(now):
        page_token = ""
        for page in range(MAX_DISCOVERY_PAGES):
            payload = await _request_json(
                "POST",
                EVENT_LIST_URL,
                data=_discovery_payload(page_token, window, team_id),
            )
            for event in await asyncio.to_thread(parse_event_list, payload):
                events[event.event_id] = event

            data = payload.get("data")
            next_token = data.get("page_token") if isinstance(data, Mapping) else None
            if not next_token:
                break
            if page + 1 == MAX_DISCOVERY_PAGES:
                logger.warning(
                    f"5E 赛事列表还有更多分页，本轮窗口只读取前 {MAX_DISCOVERY_PAGES} 页"
                )
                break
            page_token = str(next_token)

    if not events and not team_id:
        raise FiveEApiError("5E 赛事列表为空，保留上一轮监视列表")
    return list(events.values())


def _parse_event_schedule(event_id: int, raw_matches: list) -> tuple[EventInfo | None, list[dict]]:
    """Filter and decode one event-session payload off the event loop."""
    from .schedule_logic import parse_schedule_matches
    matching = [m for m in raw_matches if isinstance(m, Mapping)
                and isinstance(m.get("tt_info"), Mapping) and m["tt_info"].get("id") == f"csgo_tt_{event_id}"]
    teams = [team for m in matching if isinstance(m.get("mc_info"), Mapping)
             for team in (m["mc_info"].get("t1_info"),
                                                (m.get("mc_info") or {}).get("t2_info")) if isinstance(team, Mapping)]
    event = event_from_api({"basic_info": matching[0]["tt_info"], "teams": teams}) if matching else None
    return event, parse_schedule_matches(event_id, raw_matches)


async def get_event_schedule(event_id: int) -> tuple[EventInfo | None, list[dict]]:
    payload = await _request_json("GET", EVENT_SESSION_URL,
        params={"tt_id": f"csgo_tt_{event_id}", "game_type": 1})
    data = payload.get("data")
    if not isinstance(data, Mapping) or not isinstance(data.get("matches"), list):
        raise FiveEApiError("5E 比赛列表结构异常，保留缓存")
    return await asyncio.to_thread(_parse_event_schedule, event_id, data["matches"])


async def get_matches(
    event_id: int, fallback_title: str = ""
) -> tuple[str, list[tuple[str, str, str, str]]]:
    """Return finished matches for one event, oldest first.

    The endpoint can return featured matches from other events when the
    requested event has no sessions yet.  Those rows are filtered out by
    ``tt_info.id`` so a result cannot be filed under the wrong event.
    """
    payload = await _request_json(
        "GET",
        EVENT_SESSION_URL,
        params={"tt_id": f"csgo_tt_{event_id}", "game_type": 1},
    )
    data = payload.get("data")
    raw_matches = data.get("matches") if isinstance(data, Mapping) else None
    title, results = await asyncio.to_thread(parse_finished_matches, event_id, raw_matches)
    return title or fallback_title, results
