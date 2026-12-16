"""Pure helpers for the persistent 5E schedule catalogue.

The schedule tables grow with every discovered event.  Filtering them is
CPU-only work over plain tuples, so the async store can hand these functions to
``asyncio.to_thread`` instead of parsing/scanning the whole catalogue on the
event loop every minute.  Keeping them free of ORM/NoneBot imports also makes
the selection rules directly testable.
"""
from __future__ import annotations

import json
from typing import Any, Iterable, Sequence

from .logic import EventInfo, compact, event_is_active


def search_team_catalog(
    teams: Sequence[tuple[str, str, str]],
    sources: Sequence[tuple[str, str]],
    aliases: Sequence[tuple[str, str]],
    term: str,
) -> list[dict[str, Any]]:
    """Search ``(id, name, logo)`` rows with the original matching rules."""
    term = str(term or "").strip()
    normalized = compact(term)
    exact_ids = {team_id for team_id, alias in aliases if alias == normalized}
    exact_ids |= {team_id for team_id, external_id in sources if external_id == term}
    exact_ids |= {team_id for team_id, _name, _logo in teams if team_id == term}
    if not term:
        return []
    if exact_ids:
        matched = [team for team in teams if team[0] in exact_ids]
    else:
        matched = [team for team in teams if normalized in compact(team[1])]

    external_ids: dict[str, list[str]] = {}
    for team_id, external_id in sources:
        external_ids.setdefault(team_id, []).append(external_id)
    return [
        {
            "id": team_id,
            "name": name,
            "logo": logo,
            "external_ids": external_ids.get(team_id, []),
            "exact": team_id in exact_ids,
        }
        for team_id, name, logo in matched[:20]
    ]


def default_team_ids(
    teams: Sequence[tuple[str, str, str]],
    sources: Sequence[tuple[str, str]],
    aliases: Sequence[tuple[str, str]],
    names: Iterable[str],
) -> set[str]:
    """Resolve followed team names to exactly one known team each.

    This mirrors ``default_ids`` from the old ``search()`` implementation while
    avoiding one full catalogue scan per followed team.
    """
    alias_map: dict[str, set[str]] = {}
    for team_id, alias in aliases:
        alias_map.setdefault(alias, set()).add(team_id)
    source_map = {external_id: team_id for team_id, external_id in sources}
    team_ids = {team_id for team_id, _name, _logo in teams}

    resolved: set[str] = set()
    for name in names:
        term = str(name or "").strip()
        if not term:
            continue
        exact: set[str] = set(alias_map.get(compact(term), ()))
        if term in source_map:
            exact.add(source_map[term])
        if term in team_ids:
            exact.add(term)
        exact &= team_ids
        if len(exact) == 1:
            resolved.update(exact)
    return resolved


def parse_event_payloads(payloads: Iterable[str]) -> tuple[EventInfo, ...]:
    """Decode all persisted event payloads outside the event loop."""
    return tuple(EventInfo.from_dict(json.loads(payload)) for payload in payloads)


def select_watched_events(
    events: Sequence[EventInfo],
    sources: Sequence[tuple[str, str]],
    team_ids: set[str],
    manual_ids: Iterable[Any],
    now_ts: int,
) -> list[EventInfo]:
    """Apply the watch rules to an already-decoded event catalogue."""
    manual = list(manual_ids)
    refs = {external_id: team_id for team_id, external_id in sources}
    selected: list[EventInfo] = []
    for event in events:
        followed = any(refs.get(ref.get("external_id")) in team_ids for ref in event.team_refs)
        if event_is_active(event, now_ts) and (event.is_major_tier or event.event_id in manual or followed):
            selected.append(event)
    known = {event.event_id for event in selected}
    catalog_ids = {event.event_id for event in events}
    selected += [
        EventInfo(event_id=event_id, name=f"赛事 {event_id}", status="live")
        for event_id in manual
        if event_id not in known and event_id not in catalog_ids
    ]
    selected.sort(key=lambda event: (event.start_ts, event.event_id))
    return selected
