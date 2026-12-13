"""统一长文排版、QQ 合并转发与带图直发。

纯排版函数（``should_forward_text`` / ``split_text_for_forward`` /
``build_forward_meta`` / ``split_text_for_direct``）不访问 NoneBot 运行时状态，
可直接离线单测；发送函数只依赖传入的 ``Bot``。

投递策略（2026-12-13 起）：

* **纯长文本**继续走合并转发，失败时回退直发；
* **含图回复一律直发**（``send_group_image_reply``）。llbot 的
  ``handleForwardNode`` 在需要自定义外显时，会先把每个节点作为真实消息发到
  Bot 私聊（``chatType=1``），再拿私聊里生成的 ``resid`` 改卡片发群；图片
  资源因此绑定私聊会话，群成员打开卡片时必然“加载失败”。直发不经过这条
  链路，原始字节与 GIF 帧都保持不变；
* 合并转发**超时**属于“可能已送达”的不确定状态，此时抛
  ``ForwardDeliveryUnknown``，调用方不得再直发一遍，避免同内容双发。
"""
from __future__ import annotations

import re
from typing import Any, Iterable

from nonebot import logger
from nonebot.adapters.onebot.v11 import Message, MessageSegment
from nonebot.adapters.onebot.v11.exception import NetworkError

DEFAULT_FORWARD_MIN_CHARS = 350
DEFAULT_FORWARD_MIN_LINES = 6
DEFAULT_NODE_TARGET_CHARS = 400
DEFAULT_NODE_MAX_CHARS = 600
DEFAULT_MAX_NODES = 25
#: 带图直发时单条消息的文字上限；超过则按段落切成多条，仍保持顺序。
DEFAULT_DIRECT_TEXT_CHUNK_CHARS = 1500


class ForwardDeliveryUnknown(Exception):
    """合并转发的投递结果不确定（典型为 WebSocket 超时）。

    上游可能已经把卡片发出，只是回执没在超时前回来。调用方此时不能再走
    直发兜底，否则同一内容会以“卡片 + 直发”双份出现在群里。
    """

# 榜单/报告的一级结构行，例如 "= 高手榜 =" 或 "== 日报 =="。
_HEADER_PATTERN = re.compile(r"^\s*={1,3}\s*[^=\n]{1,40}?\s*={1,3}\s*$")
_BLANK_LINE_PATTERN = re.compile(r"\n\s*\n+")
_SENTENCE_END = "。！？；!?;"
_WHITESPACE = re.compile(r"\s+")


def should_forward_text(text: str, *, min_chars: int = DEFAULT_FORWARD_MIN_CHARS,
                        min_lines: int = DEFAULT_FORWARD_MIN_LINES) -> bool:
    """仅按长度/行数判断是否值得转成合并转发；空文本永远直发。"""
    value = str(text or "").strip()
    if not value:
        return False
    if len(value) >= min_chars:
        return True
    return value.count("\n") + 1 >= min_lines


def _paragraph_blocks(text: str) -> list[str]:
    blocks: list[list[str]] = []
    current: list[str] = []
    for line in text.split("\n"):
        if not line.strip():
            if current:
                blocks.append(current)
                current = []
            continue
        if _HEADER_PATTERN.match(line):
            if current:
                blocks.append(current)
            current = [line.strip()]
            continue
        current.append(line.rstrip())
    if current:
        blocks.append(current)
    return ["\n".join(block).strip() for block in blocks if any(part.strip() for part in block)]


def _split_line(line: str, max_chars: int) -> list[str]:
    """超长单行优先在句末标点断句，最后才硬切，保证不丢字。"""
    pieces: list[str] = []
    remaining = line.strip()
    minimum = max(1, min(80, max_chars // 2))
    while len(remaining) > max_chars:
        window = remaining[:max_chars]
        cut = -1
        for index in range(len(window) - 1, minimum - 1, -1):
            if window[index] in _SENTENCE_END:
                cut = index + 1
                break
        if cut <= 0:
            cut = max_chars
        pieces.append(remaining[:cut].strip())
        remaining = remaining[cut:].strip()
    if remaining:
        pieces.append(remaining)
    return [piece for piece in pieces if piece]


def _pack_lines(lines: Iterable[str], max_chars: int) -> list[str]:
    chunks: list[str] = []
    current = ""
    for line in lines:
        if not current:
            current = line
            continue
        candidate = current + "\n" + line
        if len(candidate) <= max_chars:
            current = candidate
        else:
            chunks.append(current)
            current = line
    if current:
        chunks.append(current)
    return chunks


def _split_long_block(block: str, max_chars: int) -> list[str]:
    if len(block) <= max_chars:
        return [block]
    lines: list[str] = []
    for line in block.split("\n"):
        lines.extend(_split_line(line, max_chars))
    return _pack_lines(lines, max_chars)


def _compress_nodes(nodes: list[str], max_nodes: int) -> list[str]:
    """节点过多时按相邻最短对合并，保留全部字符。"""
    result = list(nodes)
    while len(result) > max_nodes > 0:
        index = min(range(len(result) - 1), key=lambda i: len(result[i]) + len(result[i + 1]))
        result[index:index + 2] = [result[index] + "\n" + result[index + 1]]
    return result


def split_text_for_forward(text: str, *, target_chars: int = DEFAULT_NODE_TARGET_CHARS,
                           max_chars: int = DEFAULT_NODE_MAX_CHARS,
                           max_nodes: int = DEFAULT_MAX_NODES) -> list[str]:
    """按空行/榜单首行分段，聚合成适合合并转发的若干文本节点。"""
    if target_chars <= 0 or max_chars <= 0 or max_nodes <= 0:
        raise ValueError("forward split limits must be positive")
    target_chars = min(target_chars, max_chars)
    normalized = str(text or "").replace("\r\n", "\n").replace("\r", "\n").strip()
    if not normalized:
        return []
    blocks: list[str] = []
    for block in _paragraph_blocks(normalized):
        blocks.extend(_split_long_block(block, max_chars))
    nodes: list[str] = []
    current = ""
    for block in blocks:
        if not current:
            current = block
            continue
        candidate = current + "\n" + block
        if len(candidate) <= target_chars:
            current = candidate
        else:
            nodes.append(current)
            current = block
    if current:
        nodes.append(current)
    nodes = [node.strip() for node in nodes if node.strip()]
    nodes = _compress_nodes(nodes, max_nodes)
    return [node for node in nodes if node.strip()]


def split_text_for_direct(text: str, *,
                          max_chars: int = DEFAULT_DIRECT_TEXT_CHUNK_CHARS) -> list[str]:
    """把长文切成适合单条群消息的段，保证不丢字、不乱序。

    与合并转发的分段共用同一套段落/句末断句逻辑，只是上限更宽；这样“长文 +
    多图”改为直发后仍能完整送达，而不是被 QQ 的单条长度限制截断。
    """
    if max_chars <= 0:
        raise ValueError("direct text chunk limit must be positive")
    normalized = str(text or "").replace("\r\n", "\n").replace("\r", "\n").strip()
    if not normalized:
        return []
    chunks = split_text_for_forward(
        normalized, target_chars=max_chars, max_chars=max_chars, max_nodes=DEFAULT_MAX_NODES)
    return chunks or [normalized]


def build_forward_meta(title: str, chunks: list[str], *, summary: str | None = None,
                       prompt: str | None = None) -> dict[str, Any]:
    """NapCat send_group_forward_msg 的外显卡片参数（长度均已截断）。"""
    source = str(title or "").strip()[:40] or "聊天记录"
    prompt_text = str(prompt if prompt is not None else f"[聊天记录] {source}")[:60]
    summary_text = str(summary if summary is not None else f"共 {len(chunks)} 条内容，点开查看详情")[:60]
    news: list[dict[str, str]] = []
    for chunk in chunks or []:
        text = _WHITESPACE.sub(" ", str(chunk or "")).strip()[:50]
        if not text:
            continue
        news.append({"text": text})
        if len(news) >= 3:
            break
    return {"source": source, "prompt": prompt_text, "summary": summary_text, "news": news}


def _bot_uin(bot) -> int:
    try:
        return int(str(getattr(bot, "self_id", "0")) or "0")
    except (TypeError, ValueError):
        return 0


def _render(render_segment, value: str) -> Message:
    if render_segment is None:
        return MessageSegment.text(value)
    return render_segment(value)


async def send_group_forward_nodes(bot, group_id: str | int, nodes: Message, *, title: str = "CSBot",
                                   preview_texts: list[str] | None = None,
                                   summary: str | None = None) -> dict | None:
    """发送合并转发，附带外显 source/prompt/summary/news。"""
    meta = build_forward_meta(title, list(preview_texts or []), summary=summary)
    return await bot.call_api("send_group_forward_msg", group_id=int(group_id), messages=nodes, **meta)


async def send_long_group_text(bot, group_id: str | int, text: str, *, title: str = "CSBot",
                               node_nickname: str = "CSBot", prompt_text: str | None = None,
                               prompt_user_id: str | None = None, prompt_nickname: str = "用户提问",
                               extra_image_segments: list[MessageSegment | Message] | None = None,
                               min_chars: int = DEFAULT_FORWARD_MIN_CHARS,
                               min_lines: int = DEFAULT_FORWARD_MIN_LINES,
                               always_forward: bool = False,
                               render_segment=None,
                               fallback_prefix: Message | str | None = None) -> tuple[bool, dict | None]:
    """尝试发送合并转发；只负责尝试，返回 (成功与否, OneBot 响应)。

    带 ``extra_image_segments`` 时直接返回 ``(False, None)``：含图消息按当前
    llbot 链路必然裂图，应由调用方/``send_or_forward_group_text`` 直发。

    ``fallback_prefix`` 仅为显式约定保留：返回值 (False, None) 表示本次没有
    发出任何消息，调用方（或 ``send_or_forward_group_text``）必须自行兜底，
    因此不会出现同一内容发两遍。
    """
    chunks = split_text_for_forward(text or "")
    if not chunks:
        return False, None
    if not (always_forward or should_forward_text(text or "", min_chars=min_chars, min_lines=min_lines)):
        return False, None
    if extra_image_segments:
        # 含图消息不再进合并转发：llbot 的卡片图片会经 Bot 私聊中转而跨会话
        # 失效；这里直接返回“未发送”，由 send_or_forward_group_text 走直发。
        return False, None
    bot_uin = _bot_uin(bot)
    nodes = Message()
    if prompt_text:
        prompt_uin = int(prompt_user_id) if str(prompt_user_id or "").isdigit() else bot_uin
        nodes += MessageSegment.node_custom(prompt_uin, prompt_nickname, _render(render_segment, prompt_text))
    total = len(chunks)
    for index, chunk in enumerate(chunks, start=1):
        nickname = node_nickname if total == 1 else f"{node_nickname} {index}/{total}"
        nodes += MessageSegment.node_custom(bot_uin, nickname, _render(render_segment, chunk))
    for segment in extra_image_segments or []:
        content = segment if isinstance(segment, Message) else Message(segment)
        nodes += MessageSegment.node_custom(bot_uin, f"{node_nickname} 配图", content)
    previews = list(chunks)
    if prompt_text:
        previews.insert(0, prompt_text)
    try:
        result = await send_group_forward_nodes(bot, group_id, nodes, title=title, preview_texts=previews)
    except NetworkError as exc:
        # 超时/断链时上游可能已经发出，只是回执没回来；再直发会双发。
        logger.error(f"合并转发投递结果未知（可能已送达），不再回退直发: {exc}")
        raise ForwardDeliveryUnknown(str(exc)) from exc
    except Exception as exc:
        # 合并转发失败属于 QQ/OneBot 上游故障（内容仍会回退直发），不能只留
        # warning 被静默吞掉；升格 ERROR 以触发运行时 Matrix 告警 Sink。
        logger.error(f"合并转发发送失败，回退直发: {exc}")
        return False, None
    return True, result


async def send_group_image_reply(bot, group_id: str | int, text: str, *, images,
                                 prefix: Message | MessageSegment | None = None,
                                 render_segment=None, notes: Iterable[str] = (),
                                 chunk_chars: int = DEFAULT_DIRECT_TEXT_CHUNK_CHARS) -> dict | None:
    """把“文字 + 多图”按原顺序合段直发，绝不使用合并转发。

    ``images`` 是 ``(MessageSegment | Message, caption)`` 列表，顺序即用户看到
    的顺序；caption 只在对应图片前插入一次。文字超过 ``chunk_chars`` 时按段落
    切成多条依次发送，图片统一挂在最后一条，避免 10 张图被拆成 10 条刷屏。

    这里不做失败重试：前面的消息可能已经送达，重发会重复；异常直接抛给调用方
    记录告警。
    """
    chunks = split_text_for_direct(text, max_chars=chunk_chars)
    if not chunks:
        chunks = [""]
    messages: list[Message] = []
    for index, chunk in enumerate(chunks):
        message = Message()
        if index == 0 and prefix is not None:
            message += prefix if isinstance(prefix, Message) else Message(prefix)
        if chunk:
            message += _render(render_segment, chunk)
        messages.append(message)

    tail = messages[-1]
    for note in notes or ():
        value = str(note or "").strip()
        if value:
            tail += ("\n" if len(tail) else "") + value
    for item in images or ():
        segment, caption = item
        caption_text = str(caption or "").strip()
        if caption_text:
            tail += ("\n" if len(tail) else "") + caption_text
        tail += segment if isinstance(segment, Message) else Message(segment)

    result = None
    for message in messages:
        result = await bot.send_group_msg(group_id=int(group_id), message=message)
    return result


async def send_or_forward_group_text(bot, group_id: str | int, text: str, *, title: str = "CSBot",
                                     node_nickname: str = "CSBot",
                                     render_segment=None,
                                     extra_image_segments: list[MessageSegment | Message] | None = None,
                                     prompt_text: str | None = None,
                                     prompt_user_id: str | None = None,
                                     min_chars: int = DEFAULT_FORWARD_MIN_CHARS,
                                     min_lines: int = DEFAULT_FORWARD_MIN_LINES,
                                     always_forward: bool = False) -> dict | None:
    """群聊统一入口：长文走合并转发，短文或转发失败时直发，返回 OneBot 响应。

    合并转发**超时**（``ForwardDeliveryUnknown``）时返回 ``delivery=unknown``
    而不回退直发：上游可能已送达，再发一遍会重复。
    """
    try:
        ok, result = await send_long_group_text(
            bot, group_id, text, title=title, node_nickname=node_nickname,
            prompt_text=prompt_text, prompt_user_id=prompt_user_id,
            extra_image_segments=extra_image_segments, min_chars=min_chars, min_lines=min_lines,
            always_forward=always_forward, render_segment=render_segment)
    except ForwardDeliveryUnknown:
        return {"message_id": None, "delivery": "unknown"}
    if ok:
        return result
    message = Message()
    if render_segment is None:
        message += str(text or "")
    else:
        message += render_segment(str(text or ""))
    for segment in extra_image_segments or []:
        message += segment if isinstance(segment, Message) else Message(segment)
    return await bot.send_group_msg(group_id=int(group_id), message=message)
