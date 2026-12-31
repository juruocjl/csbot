"""Parsing for AI-requested QQ reply targets.

This module is deliberately free of NoneBot, database and network imports so
the outbound planning rules can be unit-tested offline and shared by the QQ
plugin without booting the bot runtime.
"""
from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Awaitable, Callable


INT32_MIN = -2147483648
INT32_MAX = 2147483647

LEADING_REPLY_PATTERN = re.compile(
    r"^\s*\[(?:reply|REPLY)\s*[:：]\s*(-?\d+)\][ \t]*\r?\n?"
)


@dataclass(frozen=True)
class ParsedOutboundReply:
    target_ids: tuple[int, ...]
    body: str
    raw_text: str


@dataclass(frozen=True)
class OutboundReplyPlan:
    explicit_reply: bool
    reply_mid: int | None
    include_requester_at: bool
    allow_forward: bool
    body: str
    invalid_targets: tuple[int, ...] = ()


def is_valid_int32(value: int) -> bool:
    """Return whether *value* is a real int that fits a signed 32-bit column."""
    return (
        isinstance(value, int)
        and not isinstance(value, bool)
        and INT32_MIN <= value <= INT32_MAX
    )


def extract_leading_reply(text: str) -> ParsedOutboundReply:
    """Strip only consecutive ``[reply:<id>]`` markers at the very beginning."""
    raw_text = text
    target_ids: list[int] = []
    remaining = text
    while True:
        match = LEADING_REPLY_PATTERN.match(remaining)
        if match is None:
            break
        target_ids.append(int(match.group(1)))
        remaining = remaining[match.end():]
    if target_ids:
        body = remaining.lstrip(" \t\r\n")
    else:
        body = raw_text
    return ParsedOutboundReply(tuple(target_ids), body, raw_text)


async def resolve_outbound_reply(
    ai_text: str,
    *,
    group_id: str,
    default_reply_mid: int | None,
    has_images: bool,
    has_image_notes: bool,
    lookup_mid: Callable[[str, int], Awaitable[int | None]] | None,
) -> OutboundReplyPlan:
    """Build the outbound plan for an AI reply, validating targets per group."""
    parsed = extract_leading_reply(ai_text)
    if not parsed.target_ids:
        return OutboundReplyPlan(
            explicit_reply=False,
            reply_mid=default_reply_mid,
            include_requester_at=True,
            allow_forward=True,
            body=ai_text,
        )
    if not (parsed.body.strip() or has_images or has_image_notes):
        return OutboundReplyPlan(
            explicit_reply=False,
            reply_mid=default_reply_mid,
            include_requester_at=True,
            allow_forward=True,
            body=ai_text,
        )
    for candidate in parsed.target_ids:
        if not is_valid_int32(candidate):
            continue
        if lookup_mid is None:
            continue
        resolved = await lookup_mid(group_id, candidate)
        if resolved is not None:
            return OutboundReplyPlan(
                explicit_reply=True,
                reply_mid=int(resolved),
                include_requester_at=False,
                allow_forward=False,
                body=parsed.body,
            )
    return OutboundReplyPlan(
        explicit_reply=False,
        reply_mid=default_reply_mid,
        include_requester_at=True,
        allow_forward=True,
        body=parsed.body,
        invalid_targets=parsed.target_ids,
    )
