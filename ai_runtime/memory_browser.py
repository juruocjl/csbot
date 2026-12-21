"""Filesystem view of Markdown long-term memory (no SQLite memory.db).

Each scope owns ``<CS_AI_STATE_DIR>/scopes/<scope>/notes/`` with flat ``.md``
files. Reads never start DSH; writes are atomic and confined to that directory.
"""
from __future__ import annotations

import errno
import os
from pathlib import Path
import re
import stat
import threading
import time
from datetime import datetime, timezone
from uuid import uuid4

from .runner import scope_key


class MemoryUnavailable(Exception):
    pass


MAX_FILE_BYTES = 65536
MAX_TOTAL_BYTES = 524288
MAX_FILES = 64

NOTE_NAME = re.compile(r'^[A-Za-z0-9\u4e00-\u9fff][A-Za-z0-9\u4e00-\u9fff._ -]{0,76}\.md$')
RESERVED_NAME = re.compile(r'^(?:CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])$', re.IGNORECASE)

_LOCKS_GUARD = threading.Lock()
_LOCKS: dict[str, threading.RLock] = {}


def _scope_lock(scope: str) -> threading.RLock:
    with _LOCKS_GUARD:
        lock = _LOCKS.get(scope)
        if lock is None:
            lock = _LOCKS[scope] = threading.RLock()
        return lock


def _is_link(path: Path) -> bool:
    """True for a symlink or a Windows junction (reparse point)."""
    try:
        info = os.lstat(path)
    except OSError:
        return False
    return bool(stat.S_ISLNK(info.st_mode)
                or getattr(info, 'st_reparse_tag', 0)
                or (getattr(info, 'st_file_attributes', 0) & 0x400))


def validate_note_name(raw):
    if not isinstance(raw, str):
        raise ValueError('记忆文件名必须是字符串')
    if not raw:
        raise ValueError('记忆文件名不能为空')
    if '\0' in raw:
        raise ValueError('记忆文件名不能包含空字符')
    if '/' in raw or '\\' in raw or '..' in raw:
        raise ValueError('记忆文件名必须是扁平的单层 .md 文件名，不能包含路径分隔符或 ..')
    if not NOTE_NAME.fullmatch(raw):
        raise ValueError('记忆文件名只能由中英文、数字、点、下划线、空格和连字符组成，'
                         '以字母/数字/中文开头、以 .md 结尾，最长 78 字符')
    if RESERVED_NAME.fullmatch(raw[:-3]):
        raise ValueError('记忆文件名不能使用 Windows 保留设备名')
    return raw


def notes_dir(scope, root=None):
    if not isinstance(scope, str) or not re.fullmatch(r'[a-f0-9]{64}', scope):
        raise PermissionError('unknown scope')
    base = Path(root or os.getenv('CS_AI_STATE_DIR', 'data/ai')).resolve()
    return base / 'scopes' / scope / 'notes'


def scopes(store, gid, uid):
    if not gid or not uid:
        raise ValueError('identity required')
    rows = store.rows("""SELECT scope,max(created_at) AS updated_at FROM runs
        WHERE group_id=? AND user_id=? AND channel='web' GROUP BY scope
        ORDER BY updated_at DESC,scope LIMIT 201""", (gid, uid))
    return {'scopes': [{'id': scope_key('qq', gid, uid), 'kind': 'group', 'updated_at': None}]
            + [{'id': r['scope'], 'kind': 'personal', 'updated_at': r['updated_at']}
               for r in rows[:200] if re.fullmatch(r'[a-f0-9]{64}', r['scope'])],
            'truncated': len(rows) > 200}


def authorize(store, gid, uid, scope):
    if not gid or not uid:
        raise ValueError('identity required')
    if not isinstance(scope, str) or not re.fullmatch(r'[a-f0-9]{64}', scope):
        raise PermissionError('unknown scope')
    if scope != scope_key('qq', gid, uid) and not store.rows(
        "SELECT 1 FROM runs WHERE scope=? AND group_id=? AND user_id=? AND channel='web' LIMIT 1",
        (scope, gid, uid)):
        raise PermissionError('unknown scope')


def _safe_dir(path: Path, *, create: bool = False):
    """Return the real notes directory, rejecting symlinks/junctions."""
    try:
        info = os.lstat(path)
    except FileNotFoundError:
        if not create:
            return None
        path.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(path, 0o700)
        except OSError:
            pass
        info = os.lstat(path)
    except OSError as exc:
        raise MemoryUnavailable('memory read unavailable') from exc
    if _is_link(path) or not stat.S_ISDIR(info.st_mode):
        raise MemoryUnavailable('unsafe memory path')
    try:
        real = path.resolve(strict=True)
    except OSError as exc:
        raise MemoryUnavailable('unsafe memory path') from exc
    if _is_link(real) or not real.is_dir():
        raise MemoryUnavailable('unsafe memory path')
    return real


def _target(base: Path, name: str) -> Path:
    target = base / name
    if os.path.lexists(target):
        if _is_link(target):
            raise MemoryUnavailable('unsafe memory path')
        try:
            info = os.lstat(target)
            real = target.resolve(strict=True)
        except OSError as exc:
            raise MemoryUnavailable('unsafe memory path') from exc
        if not stat.S_ISREG(info.st_mode) or real.parent != base:
            raise MemoryUnavailable('unsafe memory path')
    return target


def _files(base: Path):
    result = []
    try:
        entries = list(os.scandir(base))
    except FileNotFoundError:
        return result
    except OSError as exc:
        raise MemoryUnavailable('memory read unavailable') from exc
    for entry in entries:
        try:
            name = validate_note_name(entry.name)
        except ValueError:
            continue
        try:
            if entry.is_symlink() or not entry.is_file(follow_symlinks=False):
                continue
            info = entry.stat(follow_symlinks=False)
        except OSError:
            continue
        result.append({'name': name, 'path': base / name, 'bytes': info.st_size,
                       'mtime': info.st_mtime})
    result.sort(key=lambda item: (item['name'] != 'INDEX.md', item['name']))
    return result


def _updated_at(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, timezone.utc).isoformat().replace('+00:00', 'Z')


def _title(text: str, name: str) -> str:
    match = re.search(r'^#\s+(.+?)\s*$', text, re.MULTILINE)
    return match.group(1).strip() if match else name[:-3]


def _preview(text: str, query: str) -> str:
    needle = query.strip().lower()
    if not needle:
        return text[:240]
    lines = text.splitlines()
    for index, line in enumerate(lines):
        if needle not in line.lower():
            continue
        start, end = max(0, index - 1), min(len(lines), index + 2)
        return '\n'.join(lines[start:end])[:240]
    return text[:240]


def list_notes(store, gid, uid, scope, query='', root=None):
    authorize(store, gid, uid, scope)
    if not isinstance(query, str) or len(query) > 200:
        raise ValueError('invalid query')
    base = _safe_dir(notes_dir(scope, root))
    files = _files(base) if base is not None else []
    total_bytes = sum(item['bytes'] for item in files)
    needle = query.strip().lower()
    result = []
    for item in files:
        try:
            text = item['path'].read_text(encoding='utf-8', errors='replace')
        except OSError as exc:
            raise MemoryUnavailable('memory read unavailable') from exc
        title = _title(text, item['name'])
        if needle and needle not in item['name'].lower() \
                and needle not in title.lower() and needle not in text.lower():
            continue
        result.append({
            'name': item['name'], 'title': title, 'preview': _preview(text, query),
            'bytes': item['bytes'], 'updated_at': _updated_at(item['mtime']),
        })
    return {'files': result, 'total': len(result), 'totalBytes': total_bytes,
            'maxBytes': MAX_TOTAL_BYTES, 'maxFiles': MAX_FILES}


def _detail(name: str, text: str, info) -> dict:
    return {'name': name, 'title': _title(text, name), 'content': text,
            'bytes': info.st_size, 'updated_at': _updated_at(info.st_mtime)}


def read_note(store, gid, uid, scope, name, root=None):
    authorize(store, gid, uid, scope)
    name = validate_note_name(name)
    base = _safe_dir(notes_dir(scope, root))
    if base is None:
        raise FileNotFoundError(name)
    target = _target(base, name)
    if not target.is_file():
        raise FileNotFoundError(name)
    try:
        info = target.stat()
        text = target.read_text(encoding='utf-8', errors='replace')
    except FileNotFoundError:
        raise
    except OSError as exc:
        raise MemoryUnavailable('memory read unavailable') from exc
    return _detail(name, text, info)


def _atomic_write(base: Path, target: Path, content: str) -> None:
    temp = base / f'.tmp-{uuid4().hex}.part'
    try:
        temp.write_text(content, encoding='utf-8')
        try:
            os.chmod(temp, 0o600)
        except OSError:
            pass
        for attempt in range(3):
            try:
                os.replace(temp, target)
                return
            except OSError as exc:
                if attempt < 2 and exc.errno in (errno.EPERM, errno.EACCES):
                    time.sleep(0.03)
                    continue
                raise
    except OSError as exc:
        raise MemoryUnavailable('memory write unavailable') from exc
    finally:
        try:
            temp.unlink(missing_ok=True)
        except OSError:
            pass


def save_note(store, gid, uid, scope, name, content, root=None):
    authorize(store, gid, uid, scope)
    name = validate_note_name(name)
    if not isinstance(content, str):
        raise ValueError('content must be a string')
    encoded = content.encode('utf-8')
    if len(encoded) > MAX_FILE_BYTES:
        raise ValueError(f'单篇记忆笔记不能超过 {MAX_FILE_BYTES} 字节（当前 {len(encoded)} 字节）')
    with _scope_lock(scope):
        base = _safe_dir(notes_dir(scope, root), create=True)
        target = _target(base, name)
        files = _files(base)
        existing = next((item for item in files if item['name'] == name), None)
        total = sum(item['bytes'] for item in files)
        if existing is None and len(files) >= MAX_FILES:
            raise ValueError(f'记忆笔记数量已达上限 {MAX_FILES} 篇，请先合并或删除旧笔记')
        if total - (existing['bytes'] if existing else 0) + len(encoded) > MAX_TOTAL_BYTES:
            raise ValueError(f'当前记忆笔记总容量不能超过 {MAX_TOTAL_BYTES} 字节，请先精简旧笔记')
        _atomic_write(base, target, content)
        try:
            info = target.stat()
        except OSError as exc:
            raise MemoryUnavailable('memory write unavailable') from exc
        return _detail(name, content, info)


def delete_note(store, gid, uid, scope, name, root=None):
    authorize(store, gid, uid, scope)
    name = validate_note_name(name)
    with _scope_lock(scope):
        base = _safe_dir(notes_dir(scope, root))
        if base is None:
            raise FileNotFoundError(name)
        target = _target(base, name)
        if not target.is_file():
            raise FileNotFoundError(name)
        try:
            target.unlink()
        except OSError as exc:
            raise MemoryUnavailable('memory write unavailable') from exc
    return {'ok': True, 'name': name}
