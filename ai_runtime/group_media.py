"""群文件下载与合并转发阅读：宿主侧有界、按群隔离的能力实现。

所有入口的群号都来自已认证的调用身份，模型只能传 record_id / file_id /
forward_ref 这类引用，不能指定别的群。文件内容与转发文字都是不可信资料。
"""
from __future__ import annotations

import asyncio
import base64
import binascii
from datetime import datetime, timezone
from io import BytesIO
import ipaddress
import json
import logging
import msgpack
import os
from pathlib import Path
import re
import socket
import uuid
from urllib.parse import parse_qs, urljoin, urlsplit

import aiohttp
from PIL import Image
from sqlalchemy import text

MAX_FILE_BYTES = 20 * 1024**2
MAX_FILES_PER_TURN = 4
MAX_TURN_BYTES = 32 * 1024**2
MAX_FORWARD_IMAGE_BYTES = 16 * 1024**2
# llbot 侧内联的单图上限是 8 MiB，base64 会膨胀 4/3，这里留出对齐与余量。
MAX_FORWARD_IMAGE_B64_CHARS = ((MAX_FORWARD_IMAGE_BYTES + 2) // 3) * 4
MAX_FORWARD_IMAGE_PIXELS = 64_000_000
MAX_FORWARD_IMAGES = 4
MAX_FORWARD_NODES = 100
MAX_FORWARD_DEPTH = 3
MAX_FORWARD_PAYLOAD_BYTES = 180 * 1024
MAX_NODE_TEXT = 2000
REDIRECT_LIMIT = 3
DOWNLOAD_TIMEOUT_SECONDS = 20
GET_IMAGE_TIMEOUT_SECONDS = 25
FILE_COUNT = 100

logger = logging.getLogger(__name__)

ALLOWED_DOMAIN_SUFFIXES = (
    "qq.com", "qq.com.cn", "qpic.cn", "qlogo.cn", "gtimg.cn", "myqcloud.com", "tencent-cloud.net",
)
CGNAT_NETWORK = ipaddress.ip_network("100.64.0.0/10")

# 只保留常见安全扩展名，其他一律落成 .bin，避免任何可执行后缀被写进挂载目录。
SAFE_EXTENSIONS = {
    ".txt", ".md", ".csv", ".tsv", ".json", ".log", ".xml", ".yaml", ".yml", ".ini",
    ".pdf", ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx", ".odt", ".ods",
    ".rtf", ".html", ".htm", ".py", ".zip", ".7z", ".rar", ".gz", ".tar",
    ".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp",
}

RECORD_SQL = """
SELECT g.id AS record_id, g.mid AS mid, g.sid AS sid, m.timestamp AS ts,
       g.data AS data, m.plain_text AS plain_text
FROM groupmsg g JOIN chat_message_index m ON m.record_id = g.id
WHERE m.record_id = :rid AND m.group_id = :gid
LIMIT 1
"""


def _lookup_inbound_media(media_id: str):
    """按 ``media_id`` 读取同进程入站暂存；导入/存储异常按未命中处理（fail-open）。

    ``llbot`` 直推的大图只存在于 ``plugins/allmsg/inbound_media.py`` 的进程内存，
    这里延迟导入（避免 ai_runtime 在无插件环境下被硬依赖），失败就回退旧
    ``url``/``base64`` 路径，绝不让一张图拖死整条合并转发。
    """
    try:
        from plugins.allmsg.inbound_media import lookup as lookup_inbound_media
    except Exception as exc:  # noqa: BLE001 - 插件未加载时走兼容回退
        logger.warning("入站图片暂存模块不可用，回退旧路径: %s", type(exc).__name__)
        return None
    try:
        return lookup_inbound_media(media_id)
    except Exception as exc:  # noqa: BLE001
        logger.warning("入站图片暂存读取失败，回退旧路径: %s", type(exc).__name__)
        return None


def checked_at() -> str:
    return datetime.now(timezone.utc).isoformat()


def format_size_label(size) -> str:
    """12 B / 12.3 KB / 4.5 MB 形式的人类可读大小。"""
    try:
        value = max(0, int(size or 0))
    except (TypeError, ValueError):
        value = 0
    if value < 1024:
        return f"{value} B"
    for unit in ("KB", "MB", "GB"):
        value = value / 1024
        if value < 1024 or unit == "GB":
            return f"{value:.1f} {unit}"
    return f"{value:.1f} GB"


def _bounded_string(value, limit: int, name: str) -> str:
    if value is None:
        return ""
    if not isinstance(value, str):
        raise ValueError(f"{name} must be a string")
    text = value.strip()
    if len(text) > limit:
        raise ValueError(f"{name} is too long")
    if any(ord(char) < 32 for char in text):
        raise ValueError(f"{name} contains control characters")
    return text


def _positive_int(value, name: str) -> int:
    if type(value) is not int or value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


def _bounded_int(value, low: int, high: int, name: str) -> int:
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{name} must be an integer from {low} to {high}")
    return value


def _safe_int(value, default: int = 0) -> int:
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return default


def _trusted_domains() -> list[str]:
    domains = list(ALLOWED_DOMAIN_SUFFIXES)
    extra = os.getenv("CS_AI_FILE_EXTRA_DOMAINS", "")
    for item in extra.split(","):
        item = item.strip().lower().lstrip(".")
        if item and re.fullmatch(r"[a-z0-9.-]{1,253}", item):
            domains.append(item)
    return domains


def _resolve_host(host: str) -> list:
    """解析目标主机的全部 A/AAAA 地址；测试可直接替换此函数。"""
    try:
        infos = socket.getaddrinfo(host, None, proto=socket.IPPROTO_TCP)
    except OSError:
        raise ValueError("media url host cannot be resolved") from None
    addresses = []
    for family, _, _, _, sockaddr in infos:
        if family not in (socket.AF_INET, socket.AF_INET6) or not sockaddr:
            continue
        raw = str(sockaddr[0]).split("%")[0]
        try:
            addresses.append(ipaddress.ip_address(raw))
        except ValueError:
            raise ValueError("media url host resolution is invalid") from None
    if not addresses:
        raise ValueError("media url host cannot be resolved")
    return addresses


def _is_public_address(address) -> bool:
    """拒绝回环、私网、链路本地、Tailnet/CGNAT、组播、保留与云元数据地址。"""
    if address.is_loopback or address.is_private or address.is_link_local:
        return False
    if address.is_multicast or address.is_reserved or address.is_unspecified:
        return False
    if getattr(address, "ipv4_mapped", None) is not None:
        return _is_public_address(address.ipv4_mapped)
    if address.version == 4 and address in CGNAT_NETWORK:
        return False
    return bool(address.is_global)


def validate_qq_media_url(url: str) -> str:
    """只允许 QQ/腾讯文件与媒体域名的公网 http(s) 地址。"""
    if not isinstance(url, str):
        raise ValueError("media url must be a string")
    text = url.strip()
    if not text or len(text) > 2048:
        raise ValueError("media url is invalid")
    parsed = urlsplit(text)
    if parsed.scheme not in ("http", "https"):
        raise ValueError("media url must use http or https")
    if parsed.username or parsed.password:
        raise ValueError("media url must not contain credentials")
    host = (parsed.hostname or "").rstrip(".").lower()
    if not host:
        raise ValueError("media url has no host")
    domains = _trusted_domains()
    if not any(host == domain or host.endswith("." + domain) for domain in domains):
        raise ValueError("media url host is not an approved QQ media domain")
    for address in _resolve_host(host):
        if not _is_public_address(address):
            raise ValueError("media url resolves to a non-public address")
    return text


async def download_bounded_url(url: str, *, max_bytes: int) -> tuple[bytes, str]:
    """流式下载并手动跟随最多 3 跳重定向，每一跳都重新校验白名单与 IP。"""
    current = str(url or "")
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=DOWNLOAD_TIMEOUT_SECONDS), trust_env=False
    ) as session:
        for hop in range(REDIRECT_LIMIT + 1):
            current = await asyncio.to_thread(validate_qq_media_url, current)
            async with session.get(current, allow_redirects=False) as response:
                if response.status in (301, 302, 303, 307, 308):
                    location = str(response.headers.get("Location") or "").strip()
                    if not location or hop >= REDIRECT_LIMIT:
                        raise ValueError("media url redirect is not allowed")
                    current = urljoin(current, location)
                    continue
                if response.status != 200:
                    raise ValueError(f"media download failed with HTTP {response.status}")
                declared = _safe_int(response.headers.get("Content-Length"), 0)
                if declared and declared > max_bytes:
                    raise ValueError("media file exceeds size limit")
                content = bytearray()
                async for chunk in response.content.iter_chunked(65536):
                    content.extend(chunk)
                    if len(content) > max_bytes:
                        raise ValueError("media file exceeds size limit")
                return bytes(content), current
    raise ValueError("media url redirect is not allowed")


def _image_suffix(content: bytes) -> str | None:
    if content.startswith(b"\x89PNG\r\n\x1a\n"):
        return ".png"
    if content.startswith(b"\xff\xd8\xff"):
        return ".jpg"
    if content[:4] == b"RIFF" and content[8:12] == b"WEBP":
        return ".webp"
    if content[:6] in (b"GIF87a", b"GIF89a"):
        return ".gif"
    return None


def _forward_url_lacks_rkey(url: str) -> bool:
    """appid=1406/1407 的 NT 媒体地址缺 rkey 时必然 400，可直接跳过公网下载。"""
    if not url:
        return True
    try:
        query = parse_qs(urlsplit(url).query)
    except ValueError:
        return False
    appid = (query.get("appid") or [""])[0]
    if appid not in ("1406", "1407"):
        return False
    return not (query.get("rkey") or [""])[0]


def _decode_preview(content: bytes) -> tuple[str, bool] | None:
    head = content[:8192]
    if b"\x00" in head:
        return None
    for encoding in ("utf-8", "gb18030"):
        for cut in range(0, 4):
            sample = head[: len(head) - cut] if cut else head
            if not sample:
                continue
            try:
                sample.decode(encoding)
            except UnicodeDecodeError:
                continue
            text = content[: 200 * 1024].decode(encoding, errors="ignore")
            truncated = len(text) > MAX_NODE_TEXT
            return text[:MAX_NODE_TEXT], truncated
    return None


def _safe_saved_name(file_name: str) -> str:
    plain = str(file_name or "").replace("\\", "/")
    base = Path(plain).name
    if "." in base:
        stem, extension = base.rsplit(".", 1)
        ext = "." + extension.lower()
    else:
        stem, ext = base, ""
    if ext not in SAFE_EXTENSIONS:
        ext = ".bin"
    safe_stem = re.sub(r"[^A-Za-z0-9_-]+", "_", stem).strip("_")[:40] or "file"
    return f"{uuid.uuid4().hex[:8]}-{safe_stem}{ext}"


def _segment_kind(segment) -> str:
    if isinstance(segment, (list, tuple)) and segment:
        return str(segment[0])
    if isinstance(segment, dict):
        return str(segment.get("type") or "")
    return ""


def _segment_data(segment) -> dict:
    """把 msgpack 列表与 OneBot 字典两种段结构统一成 data 字典。"""
    if isinstance(segment, dict):
        data = segment.get("data")
        return data if isinstance(data, dict) else {}
    if not isinstance(segment, (list, tuple)) or not segment:
        return {}
    kind = str(segment[0])
    value = segment[1] if len(segment) > 1 else None
    if kind == "text":
        return {"text": value}
    if kind == "at":
        return {"qq": value}
    if kind == "face":
        return {"id": value}
    if kind in ("image", "file", "forward", "node"):
        return value if isinstance(value, dict) else {"file": value, "id": value}
    return {}


def _forward_nodes(raw) -> list:
    """兼容 get_forward_msg 的 messages / message / data 包装。"""
    if isinstance(raw, list):
        return [item for item in raw if item is not None]
    if not isinstance(raw, dict):
        return []
    for key in ("messages", "message", "data", "nodes"):
        value = raw.get(key)
        if isinstance(value, list):
            return [item for item in value if item is not None]
        if isinstance(value, dict):
            nested = _forward_nodes(value)
            if nested:
                return nested
    return []


def _node_parts(node: dict) -> tuple[dict, dict, list]:
    sender = node.get("sender") if isinstance(node.get("sender"), dict) else {}
    data = node.get("data") if isinstance(node.get("data"), dict) else {}
    payload = node.get("message")
    if not isinstance(payload, list):
        # OneBot11 / llbot 的 get_forward_msg 节点把消息段放在 content，节点内嵌转发才放 data.content。
        payload = node.get("content")
    if not isinstance(payload, list):
        for candidate in (data.get("content"), data.get("message")):
            if isinstance(candidate, list):
                payload = candidate
                break
    if not isinstance(payload, list):
        payload = []
    merged = {"sender": sender, "node": node, "data": data}
    return merged, data, payload


def _normalize_time(value):
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value).strip()
    return text[:40] or None


class GroupMedia:
    """每轮实例持有的下载配额、群文件白名单与转发媒体登记表。"""

    def __init__(self, host):
        self.host = host
        self._known_files: dict[str, dict] = {}
        self._forward_media: dict[str, dict] = {}
        self._media_seq = 0
        self._file_count = 0
        self._turn_bytes = 0

    # ---- 基础设施 -----------------------------------------------------
    async def _record(self, record_id: int) -> dict:
        factory = getattr(self.host, "factory", None)
        if factory is None:
            raise ValueError("chat record lookup is unavailable in this process")
        async with factory() as session:
            result = await session.execute(text(RECORD_SQL), {"rid": record_id, "gid": self.host.gid})
            row = result.first()
        if row is None:
            raise ValueError("record_id is not an indexed message in this group")
        mapping = dict(getattr(row, "_mapping", row if isinstance(row, dict) else {}))
        raw_sid = str(mapping.get("sid") or "")
        if not raw_sid.startswith(f"group_{self.host.gid}_"):
            raise ValueError("record_id does not belong to this group")
        try:
            segments = msgpack.unpackb(mapping.get("data") or b"", raw=False)
        except Exception:
            raise ValueError("stored message payload is unreadable") from None
        if not isinstance(segments, list):
            raise ValueError("stored message payload is unreadable")
        return {
            "record_id": int(mapping.get("record_id") or record_id),
            "raw_mid": int(mapping.get("mid") or 0),
            "sid": raw_sid,
            "uid": raw_sid.split("_")[2] if raw_sid.count("_") >= 2 else "",
            "ts": _safe_int(mapping.get("ts")),
            "segments": segments,
        }

    async def _bot(self):
        return await self.host.bot()

    async def _list_group_files(self, folder_id: str = "") -> list[dict]:
        bot = await self._bot()
        async with asyncio.timeout(15):
            if folder_id:
                raw = await bot.call_api(
                    "get_group_files_by_folder", group_id=int(self.host.gid),
                    folder_id=folder_id, file_count=FILE_COUNT)
            else:
                raw = await bot.call_api(
                    "get_group_root_files", group_id=int(self.host.gid), file_count=FILE_COUNT)
        files = self._extract_files(raw)
        for item in files:
            self._known_files[item["file_id"]] = dict(item)
        return files

    @staticmethod
    def _extract_files(raw) -> list[dict]:
        if not isinstance(raw, dict):
            return []
        files: list[dict] = []
        for item in raw.get("files") or []:
            if not isinstance(item, dict):
                continue
            file_id = str(item.get("file_id") or "").strip()[:512]
            if not file_id:
                continue
            files.append({
                "file_id": file_id,
                "file_name": str(item.get("file_name") or item.get("name") or "").strip()[:255],
                "file_size": _safe_int(item.get("file_size", item.get("size"))),
                "busid": item.get("busid"),
                "uploader_uid": str(item.get("uploader") or item.get("uploader_id") or "").strip()[:20],
                "uploader_name": str(item.get("uploader_name") or "").strip()[:100],
                "upload_time": _safe_int(item.get("upload_time", item.get("uploadtime"))),
            })
        return files

    @staticmethod
    def _extract_folders(raw) -> list[dict]:
        if not isinstance(raw, dict):
            return []
        folders: list[dict] = []
        for item in raw.get("folders") or []:
            if not isinstance(item, dict):
                continue
            folder_id = str(item.get("folder_id") or "").strip()[:128]
            if not folder_id:
                continue
            folders.append({
                "folder_id": folder_id,
                "folder_name": str(item.get("folder_name") or "").strip()[:255],
                "total_file_count": _safe_int(item.get("total_file_count")),
            })
        return folders

    # ---- 群文件列表 ---------------------------------------------------
    async def group_files(self, folder_id="", search="", limit=50) -> dict:
        folder = _bounded_string(folder_id, 128, "folder_id")
        keyword = _bounded_string(search, 100, "search")
        page_size = _bounded_int(limit, 1, 100, "limit")
        bot = await self._bot()
        async with asyncio.timeout(15):
            if folder:
                raw = await bot.call_api(
                    "get_group_files_by_folder", group_id=int(self.host.gid),
                    folder_id=folder, file_count=FILE_COUNT)
            else:
                raw = await bot.call_api(
                    "get_group_root_files", group_id=int(self.host.gid), file_count=FILE_COUNT)
        files = self._extract_files(raw)
        for item in files:
            self._known_files[item["file_id"]] = dict(item)
        folders = self._extract_folders(raw)
        needle = keyword.casefold()
        if needle:
            files = [item for item in files
                     if needle in item["file_name"].casefold()
                     or needle in item["uploader_name"].casefold()]
            folders = [item for item in folders if needle in item["folder_name"].casefold()]
        return {
            "files": files[:page_size],
            "folders": folders[:page_size],
            "total_files": len(files),
            "total_folders": len(folders),
            "truncated": len(files) > page_size,
            "folder_id": folder,
            "source": "OneBot group files",
            "fetched_at": checked_at(),
        }

    # ---- 群文件下载 ---------------------------------------------------
    async def download_group_file(self, record_id=None, file_id=None, forward_ref=None) -> dict:
        provided = [value is not None for value in (record_id, file_id, forward_ref)]
        if sum(provided) != 1:
            raise ValueError("exactly one of record_id, file_id or forward_ref is required")
        if forward_ref is not None:
            return await self._download_forward_media(forward_ref)
        if record_id is not None:
            meta = await self._file_from_record(record_id)
        else:
            meta = await self._file_from_id(file_id)
        url = await self._group_file_url(meta)
        return await self._fetch_and_save(meta, url)

    async def _file_from_record(self, record_id) -> dict:
        record = await self._record(_positive_int(record_id, "record_id"))
        meta = None
        legacy = False
        for segment in record["segments"]:
            if not isinstance(segment, (list, tuple)) or not segment:
                continue
            kind = str(segment[0])
            if kind == "filev2" and len(segment) >= 2 and isinstance(segment[1], dict):
                meta = dict(segment[1])
                break
            if kind == "file":
                legacy = True
                break
        if meta is not None:
            return meta
        if legacy:
            return await self._locate_legacy_file(record)
        raise ValueError("record_id is not a file message")

    async def _locate_legacy_file(self, record: dict) -> dict:
        files = await self._list_group_files("")
        matched = [item for item in files
                   if item["uploader_uid"] and item["uploader_uid"] == record["uid"]
                   and abs(item["upload_time"] - record["ts"]) <= 120]
        if len(matched) != 1:
            raise ValueError(
                "旧文件消息没有保存文件元数据，且无法按发送者与时间唯一定位群文件；"
                "请先用 group_files 查看本群文件列表")
        return dict(matched[0])

    async def _file_from_id(self, file_id) -> dict:
        value = _bounded_string(file_id, 512, "file_id")
        if not value:
            raise ValueError("file_id must not be empty")
        meta = self._known_files.get(value)
        if meta is None:
            await self._list_group_files("")
            meta = self._known_files.get(value)
        if meta is None:
            raise ValueError("file_id is not a file of this group; use group_files first")
        return dict(meta)

    @staticmethod
    def _match_known_file(files: list[dict], file_id: str, file_name: str, file_size: int):
        for item in files:
            if item["file_id"] == file_id:
                return item
        for item in files:
            if file_id and (file_id in item["file_id"] or item["file_id"] in file_id):
                return item
        if file_name:
            same_name = [item for item in files
                         if item["file_name"] == file_name
                         and (not file_size or item["file_size"] == file_size)]
            if len(same_name) == 1:
                return same_name[0]
        return None

    @staticmethod
    def _url_from(result) -> str:
        if not isinstance(result, dict):
            return ""
        for key in ("url", "download_url", "file_url"):
            value = result.get(key)
            if isinstance(value, str) and value.strip():
                return value.strip()
        return ""

    async def _group_file_url(self, meta: dict) -> str:
        bot = await self._bot()
        file_id = str(meta.get("file_id") or "").strip()
        if file_id:
            try:
                async with asyncio.timeout(15):
                    result = await bot.call_api(
                        "get_group_file_url", group_id=int(self.host.gid), file_id=file_id)
                url = self._url_from(result)
                if url:
                    return url
            except Exception:
                # NapCat 对裸 fileUuid 会失败：改走根目录编码 file_id 再取链接。
                pass
        files = await self._list_group_files("")
        matched = self._match_known_file(
            files, file_id, str(meta.get("file_name") or ""), _safe_int(meta.get("file_size")))
        if matched is None:
            raise ValueError("group file cannot be located; use group_files to list this group files")
        async with asyncio.timeout(15):
            result = await bot.call_api(
                "get_group_file_url", group_id=int(self.host.gid), file_id=matched["file_id"])
        url = self._url_from(result)
        if not url:
            raise ValueError("OneBot did not return a download url for this group file")
        return url

    async def _fetch_and_save(self, meta: dict, url: str) -> dict:
        if self._file_count >= MAX_FILES_PER_TURN:
            raise ValueError("本轮最多下载 4 个群文件")
        content, _ = await download_bounded_url(url, max_bytes=MAX_FILE_BYTES)
        if self._turn_bytes + len(content) > MAX_TURN_BYTES:
            raise ValueError("本轮群文件累计下载超过 32 MiB 上限")
        result = self._save_file(meta, content)
        self._file_count += 1
        self._turn_bytes += len(content)
        return result

    def _save_file(self, meta: dict, content: bytes) -> dict:
        files_dir = getattr(self.host, "files_dir", None)
        if files_dir is None:
            raise ValueError("file download directory is unavailable in this process")
        directory = Path(files_dir)
        directory.mkdir(parents=True, exist_ok=True)
        saved_name = _safe_saved_name(str(meta.get("file_name") or ""))
        path = directory / saved_name
        path.write_bytes(content)
        # POSIX chmod 0444 is part of the sandbox contract (the per-turn files
        # directory is mounted read-only).  Windows maps it to the read-only
        # attribute, which is still what the delivery checks expect; Python's
        # TemporaryDirectory resets that attribute while cleaning up, so the
        # per-turn directory is still removed without a PermissionError.
        try:
            os.chmod(path, 0o444)
        except OSError:
            pass
        is_image = _image_suffix(content) is not None
        preview = None if is_image else _decode_preview(content)
        result = {
            "file_name": str(meta.get("file_name") or saved_name)[:255],
            "saved_name": saved_name,
            "size_bytes": len(content),
            "is_text": preview is not None,
            "is_image": is_image,
            "container_path": f"/files/{saved_name}",
            "host_path": str(path.resolve()),
            "read_hint": "可在当前 Python 脚本直接读取 container_path（/files/...），"
                         "文本/图片也可用原生 read / read_image 读取 host_path。",
            "source": "OneBot group file",
            "fetched_at": checked_at(),
        }
        if preview is not None:
            result["text_preview"] = preview[0]
            result["text_truncated"] = preview[1]
        return result

    def _pin(self, info: dict) -> dict:
        pin = getattr(self.host, "pin_image", None)
        if callable(pin):
            return pin(info)
        return info

    async def _load_forward_image(self, media: dict) -> dict:
        """按需取单张转发图片：内联 base64 -> 公网 URL -> get_image 兜底。

        任何一条路径失败都只影响这一张图，由调用方写入 image_error；
        绝不因为某张图失败而拖死整条合并转发的文字与其他图片。
        """
        url = str(media.get("url") or "")
        encoded = str(media.get("base64") or "")
        last_error: Exception | None = None
        if encoded:
            try:
                return await asyncio.to_thread(self._store_forward_image_base64, encoded)
            except Exception as exc:
                last_error = exc
                logger.warning("转发图片内联 base64 不可用: %s", exc)
        if url and not _forward_url_lacks_rkey(url):
            try:
                content, _ = await download_bounded_url(url, max_bytes=MAX_FORWARD_IMAGE_BYTES)
                return await asyncio.to_thread(self._store_private_image, content)
            except Exception as exc:
                last_error = exc
                # 不打印签名 URL，避免把短期凭据写进日志。
                logger.warning("转发图片公网下载失败: %s", type(exc).__name__)
        file_ref = str(media.get("file") or media.get("file_id") or "")
        if file_ref:
            try:
                return await self._load_forward_image_via_get_image(file_ref)
            except Exception as exc:
                last_error = exc
                logger.warning("转发图片 get_image 兜底失败: %s", type(exc).__name__)
        if last_error is not None:
            raise ValueError(f"转发图片不可用: {last_error}") from last_error
        raise ValueError("转发图片没有可用下载地址")

    async def _load_forward_image_via_get_image(self, file_ref: str) -> dict:
        """节点无 URL 或公网下载失败时，让 llbot 按需取单图。

        llbot 与本后端不在同一台机器：返回的 ``file`` 可能是 Windows 本地路径，
        绝不能当成本机路径读取，只接受 ``media_id`` 内存暂存、公网 ``url`` 或
        内联 ``base64``。
        """
        bot = await self._bot()
        async with asyncio.timeout(GET_IMAGE_TIMEOUT_SECONDS):
            result = await bot.call_api("get_image", file=file_ref)
        if not isinstance(result, dict):
            raise ValueError("OneBot get_image 未返回图片数据")
        media_id = result.get("media_id")
        if isinstance(media_id, str) and media_id.strip():
            entry = _lookup_inbound_media(media_id.strip())
            if entry is not None:
                content, _mime = entry
                if not content or len(content) > MAX_FORWARD_IMAGE_BYTES:
                    raise ValueError("转发图片超过大小上限")
                # 复用全部 Pillow 校验、像素上限与私有缓存落盘。
                return await asyncio.to_thread(self._store_private_image, content)
            logger.warning("get_image 返回的 media_id 未命中或已过期，尝试兼容回退")
        encoded = result.get("base64")
        url = self._url_from(result)
        if url:
            try:
                content, _ = await download_bounded_url(url, max_bytes=MAX_FORWARD_IMAGE_BYTES)
                return await asyncio.to_thread(self._store_private_image, content)
            except Exception:
                if not (isinstance(encoded, str) and encoded.strip()):
                    raise
                logger.warning("get_image 返回的 url 下载失败，改用 base64")
        if isinstance(encoded, str) and encoded.strip():
            return await asyncio.to_thread(self._store_forward_image_base64, encoded)
        raise ValueError("OneBot get_image 未返回可用的 url 或 base64")

    def _store_forward_image_base64(self, encoded: str) -> dict:
        """解码 llbot 内联的 base64；大小、格式、落盘全部复用现有安全校验链。"""
        payload = "".join(str(encoded or "").split())
        if not payload:
            raise ValueError("转发图片 base64 数据为空")
        if len(payload) > MAX_FORWARD_IMAGE_B64_CHARS:
            raise ValueError("转发图片 base64 数据超限")
        if payload.startswith("data:"):
            header, sep, body = payload.partition(",")
            if not sep or ";base64" not in header.lower():
                raise ValueError("转发图片 base64 数据无效")
            payload = body
        try:
            content = base64.b64decode(payload, validate=True)
        except (binascii.Error, ValueError):
            raise ValueError("转发图片 base64 数据无效") from None
        if not content:
            raise ValueError("转发图片 base64 数据为空")
        if len(content) > MAX_FORWARD_IMAGE_BYTES:
            raise ValueError("转发图片超过大小上限")
        if _image_suffix(content) is None:
            raise ValueError("转发图片格式不受支持")
        return self._store_private_image(content)

    def _store_private_image(self, content: bytes) -> dict:
        if getattr(self.host, "cache", None) is None:
            raise ValueError("image cache is unavailable")
        with Image.open(BytesIO(content)) as picture:
            if picture.width * picture.height > MAX_FORWARD_IMAGE_PIXELS:
                raise ValueError("转发图片像素超限")
            fmt = str(picture.format or "").upper()
            picture.verify()
        if fmt == "GIF" and content[:6] in (b"GIF87a", b"GIF89a"):
            # Keep the original bytes: re-encoding to a single PNG frame would
            # silently freeze an animated forward sticker.
            digest = self.host.cache.put(content, private=True)
            return self._pin(self.host.cache.info(digest))
        with Image.open(BytesIO(content)) as picture:
            picture.seek(0)
            picture.thumbnail((2048, 2048))
            normalized = BytesIO()
            picture.convert("RGBA").save(normalized, format="PNG")
        digest = self.host.cache.put(normalized.getvalue(), private=True)
        return self._pin(self.host.cache.info(digest))

    async def read_forward_image(self, forward_ref) -> dict:
        """按 forward_ref 只取一张转发图片，失败只影响该张图。"""
        value = _bounded_string(forward_ref, 64, "forward_ref")
        media = self._forward_media.get(value)
        if media is None:
            raise ValueError("forward_ref is unknown or expired; call read_forward first")
        if media.get("kind") != "image":
            raise ValueError("forward_ref is not an image")
        info = await self._load_forward_image(media)
        return dict(info) | {
            "file_name": str(media.get("summary") or "转发图片")[:255],
            "source": "OneBot merge-forward image",
            "fetched_at": checked_at(),
        }

    async def _download_forward_media(self, forward_ref) -> dict:
        value = _bounded_string(forward_ref, 64, "forward_ref")
        media = self._forward_media.get(value)
        if media is None:
            raise ValueError("forward_ref is unknown or expired; call read_forward first")
        if media.get("kind") == "image":
            return await self.read_forward_image(value)
        meta = {
            "file_id": str(media.get("file_id") or ""),
            "file_name": str(media.get("file_name") or ""),
            "file_size": _safe_int(media.get("file_size")),
        }
        url = ""
        if media.get("url"):
            try:
                url = await asyncio.to_thread(validate_qq_media_url, str(media["url"]))
            except ValueError:
                url = ""
        if not url:
            url = await self._group_file_url(meta)
        return await self._fetch_and_save(meta, url)

    # ---- 合并转发阅读 -------------------------------------------------
    async def read_forward(self, record_id, max_depth=3,
                           max_nodes=MAX_FORWARD_NODES, fetch_images=False) -> dict:
        rid = _positive_int(record_id, "record_id")
        depth = _bounded_int(max_depth, 1, MAX_FORWARD_DEPTH, "max_depth")
        node_limit = _bounded_int(max_nodes, 1, MAX_FORWARD_NODES, "max_nodes")
        if not isinstance(fetch_images, bool):
            raise ValueError("fetch_images must be a boolean")
        record = await self._record(rid)
        forward_id = ""
        found = False
        for segment in record["segments"]:
            if not isinstance(segment, (list, tuple)) or not segment:
                continue
            if str(segment[0]) in ("forwardv2", "forward"):
                found = True
                if len(segment) >= 2 and isinstance(segment[1], str):
                    forward_id = segment[1].strip()[:256]
                break
        if not found:
            raise ValueError("record_id is not a forward message")
        roots = None
        candidates: list[str] = []
        for candidate in ([forward_id] if forward_id else []) + [str(record["raw_mid"])]:
            if candidate and candidate not in candidates:
                candidates.append(candidate)
        for candidate in candidates:
            raw = await self._fetch_forward(candidate)
            if raw is not None:
                roots = _forward_nodes(raw)
                break
        if roots is None:
            logger.warning("合并转发读取失败，已尝试 message_id=%s", candidates)
            raise ValueError("无法打开该合并转发记录，可能已过期或 QQ 缓存不可用")
        state = {
            "nodes": 0, "omitted": 0, "truncated": False, "bytes": 0,
            "image_attempts": 0, "max_nodes": node_limit, "depth": depth,
            "fetch_images": fetch_images,
        }
        nodes = await self._expand_nodes(roots, 1, state)
        return {
            "record_id": rid,
            "node_count": state["nodes"],
            "truncated": state["truncated"],
            "omitted_nodes": state["omitted"],
            "nodes": nodes,
            "source": "OneBot get_forward_msg",
            "fetched_at": checked_at(),
        }

    async def _fetch_forward(self, message_id):
        value = str(message_id or "").strip()
        if not value:
            return None
        bot = await self._bot()
        try:
            async with asyncio.timeout(15):
                # 只走几 KB 的节点 JSON；图片由本机按需走公网 URL / get_image，
                # 绝不让 llbot 把全部图片 base64 经跨洋链路回传。
                return await bot.call_api(
                    "get_forward_msg", message_id=value, image_base64=False)
        except asyncio.TimeoutError:
            logger.warning("get_forward_msg 超时: message_id=%s", value)
            return None
        except Exception as exc:
            logger.warning(
                "get_forward_msg 失败: message_id=%s error=%s: %s",
                value, type(exc).__name__, str(exc)[:160])
            return None

    async def _expand_nodes(self, raw_nodes: list, depth: int, state: dict) -> list[dict]:
        result: list[dict] = []
        for index, node in enumerate(raw_nodes):
            if state["nodes"] >= state["max_nodes"]:
                state["truncated"] = True
                state["omitted"] += len(raw_nodes) - index
                break
            if not isinstance(node, dict):
                state["omitted"] += 1
                continue
            entry = await self._parse_node(node, depth, state)
            size = len(json.dumps(entry, ensure_ascii=False).encode())
            if state["bytes"] + size > MAX_FORWARD_PAYLOAD_BYTES:
                state["truncated"] = True
                state["omitted"] += len(raw_nodes) - index
                break
            state["bytes"] += size
            state["nodes"] += 1
            result.append(entry)
        return result

    async def _parse_node(self, node: dict, depth: int, state: dict) -> dict:
        merged, data, payload = _node_parts(node)
        sender = merged["sender"]
        raw_node = merged["node"]
        uid = sender.get("user_id") or raw_node.get("user_id") or data.get("user_id")
        name = (sender.get("card") or sender.get("nickname")
                or raw_node.get("nickname") or data.get("nickname"))
        moment = raw_node.get("time")
        if moment is None:
            moment = data.get("time")
        text_parts: list[str] = []
        images: list[dict] = []
        files: list[dict] = []
        nested: list[dict] = []
        nested_truncated = False
        for segment in payload:
            kind = _segment_kind(segment)
            data = _segment_data(segment)
            if not kind:
                continue
            if kind == "text":
                text_parts.append(str(data.get("text") or ""))
            elif kind == "at":
                text_parts.append(f"[at:{data.get('qq') if data.get('qq') is not None else ''}]")
            elif kind == "face":
                text_parts.append(f"[face:{data.get('id') if data.get('id') is not None else ''}]")
            elif kind == "image":
                images.append(self._register_forward_image(data))
            elif kind == "file":
                files.append(self._register_forward_file(data))
            elif kind in ("forward", "node"):
                # NapCat 常把内层节点数组直接内嵌在 data.content / data.message；
                # 有内嵌列表就直接递归，只有拿不到内嵌内容才按 id 再查。
                embedded = None
                for candidate in (data.get("content"), data.get("message")):
                    if isinstance(candidate, list):
                        embedded = candidate
                        break
                inner = str(data.get("id") or data.get("res_id") or "")
                if depth >= state["depth"]:
                    nested_truncated = True
                elif embedded is not None:
                    nested.extend(await self._expand_nodes(embedded, depth + 1, state))
                elif inner:
                    raw_inner = await self._fetch_forward(inner)
                    if raw_inner is None:
                        nested_truncated = True
                    else:
                        nested.extend(await self._expand_nodes(
                            _forward_nodes(raw_inner), depth + 1, state))
                else:
                    nested_truncated = True
            else:
                text_parts.append(f"[{kind}]")
        text = "".join(text_parts).replace("\x00", " ").strip()
        if len(text) > MAX_NODE_TEXT:
            text = text[: MAX_NODE_TEXT - 1] + "…"
        if state["fetch_images"] and images:
            for item in images:
                if state["image_attempts"] >= MAX_FORWARD_IMAGES:
                    break
                state["image_attempts"] += 1
                media = self._forward_media.get(item["forward_ref"], {})
                try:
                    item.update(await self._load_forward_image(media))
                except Exception as exc:
                    item["image_error"] = str(exc)[:200]
        entry = {
            "sender_uid": str(uid) if uid not in (None, "") else None,
            "sender_name": str(name)[:100] if name else None,
            "time": _normalize_time(moment),
            "text": text,
            "images": images,
            "files": files,
            "nested": nested,
        }
        if nested_truncated:
            entry["nested_truncated"] = True
        return entry

    def _register_forward_image(self, data: dict) -> dict:
        self._media_seq += 1
        ref = f"fwdimg_{self._media_seq}"
        url = str(data.get("url") or "")[:2048]
        summary = str(data.get("summary") or data.get("file") or "")[:200]
        encoded = data.get("base64")
        if not isinstance(encoded, str):
            encoded = ""
        encoded = encoded.strip()
        if len(encoded) > MAX_FORWARD_IMAGE_B64_CHARS:
            encoded = ""
        self._forward_media[ref] = {
            "kind": "image", "url": url, "base64": encoded,
            "file": str(data.get("file") or data.get("path") or "")[:512],
            "file_id": str(data.get("file_id") or data.get("id") or "")[:512],
            "summary": summary,
        }
        return {"forward_ref": ref, "summary": summary or "图片"}

    def _register_forward_file(self, data: dict) -> dict:
        self._media_seq += 1
        ref = f"fwdfile_{self._media_seq}"
        file_name = str(data.get("file_name") or data.get("name") or data.get("file") or "")[:255]
        file_size = _safe_int(data.get("file_size", data.get("size")))
        file_id = str(data.get("file_id") or data.get("id") or "")[:512]
        url = str(data.get("url") or "")[:2048]
        self._forward_media[ref] = {
            "kind": "file", "file_id": file_id, "file_name": file_name,
            "file_size": file_size, "url": url,
        }
        return {"forward_ref": ref, "file_name": file_name, "file_size": file_size}
