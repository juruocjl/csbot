#!/usr/bin/env python3
"""Lossless, offline migration from Mneme SQLite memory to Markdown notes.

Strategy (1A): the important, reusable material is split into focused notes
(``members.md`` / ``glossary.md`` / ``topics.md``), while every remaining
episode/legacy row is packed losslessly into ``archive-legacy*.md`` (volumes are
split at whole entries, and oversized entries at character boundaries, so no
character is ever truncated). Existing ``memory.db`` files are never modified.

Safety contract:
* ``--dry-run`` is the default and writes nothing.
* ``--apply`` requires a brand-new ``--backup-dir``; every non-empty
  ``memory.db`` and ``state.sqlite3`` is first copied with the SQLite online
  backup API and verified with ``PRAGMA integrity_check == 'ok'``.
* Only a compact JSON summary (scope prefix, counts, file names/bytes, backup
  integrity) is printed; memory bodies are never written to stdout.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import sys


READABLE_NAME = re.compile(r'^[A-Za-z0-9\u4e00-\u9fff][A-Za-z0-9\u4e00-\u9fff._ -]{0,76}\.md$')
ARCHIVE_LIMIT = 58 * 1024
SCOPE_RE = re.compile(r'[a-f0-9]{64}')
STRUCTURED_TIERS = {'foundation', 'topic', 'episode'}


def _private(path: Path, mode: int = 0o600) -> None:
    try:
        os.chmod(path, mode)
    except OSError:
        pass


def scope_prefix(scope: str) -> str:
    return hashlib.sha256(scope.encode()).hexdigest()[:8]


def _is_link(path: Path) -> bool:
    try:
        info = os.lstat(path)
    except OSError:
        return False
    return bool(stat.S_ISLNK(info.st_mode)
                or getattr(info, 'st_reparse_tag', 0)
                or (getattr(info, 'st_file_attributes', 0) & 0x400))


def _connect_readonly(path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=10)
    connection.row_factory = sqlite3.Row
    return connection


def _columns(connection: sqlite3.Connection) -> set[str]:
    return {row[1] for row in connection.execute('PRAGMA table_info(memories)')}


def discover_databases(state_dir: Path) -> list[Path]:
    """Every non-empty memory.db (per-scope and the daemon unified database)."""
    found: list[Path] = []
    scopes_dir = state_dir / 'scopes'
    if scopes_dir.is_dir() and not _is_link(scopes_dir):
        for entry in sorted(scopes_dir.iterdir()):
            path = entry / 'memory' / 'memory.db'
            if _is_link(entry) or entry.is_symlink() or _is_link(path.parent):
                continue
            if path.is_file() and not path.is_symlink() and path.stat().st_size > 0:
                found.append(path)
    unified = state_dir / 'web-memory' / 'memory.db'
    if unified.is_file() and not unified.is_symlink() and unified.stat().st_size > 0:
        found.append(unified)
    return found


def _workspace_map(state_dir: Path) -> dict[str, str]:
    mapping: dict[str, str] = {}
    scopes_dir = state_dir / 'scopes'
    if scopes_dir.is_dir():
        for entry in scopes_dir.iterdir():
            if not SCOPE_RE.fullmatch(entry.name) or _is_link(entry):
                continue
            try:
                mapping[str((entry / 'workspace').resolve())] = entry.name
            except OSError:
                continue
    return mapping


def _rows_for_database(path: Path, unified: bool, workspaces: dict[str, str]) -> dict[str, list[dict]]:
    grouped: dict[str, list[dict]] = {}
    connection = _connect_readonly(path)
    try:
        columns = _columns(connection)
        if 'content' not in columns:
            return grouped
        wanted = [name for name in (
            'id', 'type', 'title', 'content', 'source', 'importance', 'archived',
            'created_at', 'updated_at', 'forgotten', 'workspace_scope') if name in columns]
        statement = 'SELECT ' + ','.join(wanted) + ' FROM memories'
        if 'forgotten' in columns:
            statement += ' WHERE forgotten=0'
        for row in connection.execute(statement):
            data = {name: row[name] for name in wanted}
            scope = None
            if unified:
                scope = workspaces.get(str(Path(str(data.get('workspace_scope') or '')).resolve()))
            else:
                # Per-scope database: scope is the parent directory name.
                scope = path.parent.parent.name
            if not scope or not SCOPE_RE.fullmatch(scope):
                continue
            data['_scope'] = scope
            grouped.setdefault(scope, []).append(data)
    finally:
        connection.close()
    return grouped


def _scope_channels(state_dir: Path) -> dict[str, set[str]]:
    """Read-only scope -> channel map from state.sqlite3 (no content printed)."""
    result: dict[str, set[str]] = {}
    state = state_dir / 'state.sqlite3'
    if not state.is_file() or state.is_symlink():
        return result
    try:
        connection = _connect_readonly(state)
        try:
            for row in connection.execute('SELECT scope,channel FROM runs'):
                result.setdefault(row['scope'], set()).add(row['channel'])
        finally:
            connection.close()
    except sqlite3.Error:
        return {}
    return result


def _parse_entry(row: dict) -> dict:
    source = str(row.get('source') or '')
    raw = row.get('content') or ''
    tier = 'legacy'
    category = ''
    text = raw
    title = str(row.get('title') or '（无标题）')
    try:
        data = json.loads(raw)
        if (isinstance(data, dict) and data.get('schema') == 'csbot-memory-v1'
                and data.get('tier') in STRUCTURED_TIERS
                and isinstance(data.get('text'), str)):
            tier = data['tier']
            category = str(data.get('category') or '')
            text = data['text']
            title = re.sub(r' \[[a-f0-9]{20}\]$', '', title)
    except (TypeError, ValueError):
        pass
    explicit = source == 'legacy-ai-mem-explicit'
    return {
        'id': str(row.get('id') or ''),
        'type': str(row.get('type') or ''),
        'title': title,
        'text': text,
        'source': source,
        'tier': tier,
        'category': category,
        'explicit': explicit,
        'archived': bool(row.get('archived')),
        'updated': row.get('updated_at'),
        'updated_key': _timestamp_key(row.get('updated_at')),
        'date': _date(row.get('updated_at')),
    }


def _timestamp_key(value) -> float:
    if isinstance(value, (int, float)):
        number = float(value)
        return number / 1000.0 if number > 1e12 else number
    text = str(value or '').strip()
    try:
        number = float(text)
        return number / 1000.0 if number > 1e12 else number
    except ValueError:
        pass
    try:
        from datetime import datetime
        return datetime.fromisoformat(text.replace('Z', '+00:00')).timestamp()
    except (ValueError, OverflowError):
        return 0.0


def _date(value) -> str:
    if isinstance(value, str) and re.match(r'^\d{4}-\d\d-\d\d', value.strip()):
        return value.strip()[:10]
    if isinstance(value, (int, float)) or (isinstance(value, str) and value.strip().replace('.', '', 1).isdigit()):
        try:
            from datetime import datetime, timezone
            number = float(value)
            if number > 1e12:
                number /= 1000.0
            return datetime.fromtimestamp(number, timezone.utc).isoformat()[:10]
        except (ValueError, OverflowError, OSError):
            return ''
    return ''


def _is_member_line(line: str) -> bool:
    has_qq = bool(re.search(r'\[at:\s*\d+\]', line, re.IGNORECASE)) or bool(
        re.search(r'(?<!\d)\d{5,}(?!\d)', line))
    mapping = bool(re.search(r'(=>|->|→|=|：|:|\bis\b|是|叫|昵称|称呼|外号|群名片|别名)', line))
    alias_word = any(word in line for word in ('昵称', '称呼', '外号', '群名片', '别名'))
    return (has_qq and mapping) or alias_word or bool(
        re.search(r'\[at:\s*\d+\]', line, re.IGNORECASE))


def _member_block(entry: dict) -> str:
    date = entry['date']
    meta = '，'.join(part for part in (date, entry['title']) if part)
    return f'### {entry["title"]}\n- 来源：{entry["source"] or entry["tier"]}（{meta}）\n\n{entry["text"]}\n'


def _glossary_block(entry: dict) -> str:
    date = entry['date']
    meta = '，'.join(part for part in (date, entry['title']) if part)
    return f'### {entry["title"]}\n- 分类：{entry["category"] or entry["tier"]}（{meta}）\n\n{entry["text"]}\n'


def _topic_block(entry: dict) -> str:
    return f'## {entry["title"]}\n- 更新时间：{entry["date"]}\n\n{entry["text"]}\n'


def _archive_block(entry: dict) -> str:
    label = '/'.join(part for part in (entry['tier'], entry['type']) if part) or 'legacy'
    archived = ' · 已归档' if entry['archived'] else ''
    return (f'## {entry["title"]}\n- 更新时间：{entry["date"]} · 类型：{label}{archived}\n\n'
            f'{entry["text"]}\n')


def _pack(blocks: list[str], base: str, limit: int = ARCHIVE_LIMIT) -> list[tuple[str, str]]:
    """Pack whole blocks into <= limit-byte files; oversized blocks split by char."""
    total = sum(len(block.encode('utf-8')) for block in blocks)
    if total <= limit:
        return [(f'{base}.md', ''.join(blocks))]
    current: list[str] = []
    current_bytes = 0
    volumes: list[str] = []

    # Fill numbered volumes with whole blocks; an entry larger than the limit is
    # split at Unicode code-point boundaries so nothing is ever truncated.
    for block in blocks:
        encoded = block.encode('utf-8')
        if len(encoded) > limit:
            if current_bytes:
                volumes.append(''.join(current))
                current, current_bytes = [], 0
            piece: list[str] = []
            size = 0
            for char in block:
                char_bytes = len(char.encode('utf-8'))
                if size + char_bytes > limit and piece:
                    volumes.append(''.join(piece))
                    piece, size = [], 0
                piece.append(char)
                size += char_bytes
            if piece:
                current, current_bytes = piece, size
            continue
        if current_bytes + len(encoded) > limit and current:
            volumes.append(''.join(current))
            current, current_bytes = [], 0
        current.append(block)
        current_bytes += len(encoded)
    if current:
        volumes.append(''.join(current))
    return [(f'{base}-{index}.md', text) for index, text in enumerate(volumes, 1)]


def build_scope_notes(entries: list[dict], *, group: bool) -> list[tuple[str, str]]:
    files: list[tuple[str, str]] = []
    if group:
        members: list[dict] = []
        glossary: list[dict] = []
        topics: list[dict] = []
        archive: list[dict] = []
        member_lines: list[str] = []
        glossary_lines: list[str] = []
        for entry in entries:
            if entry['explicit']:
                for line in entry['text'].splitlines():
                    line = line.strip()
                    if not line:
                        continue
                    kept = f'- {line}（{entry["title"]}，{entry["date"]}）'
                    if _is_member_line(line):
                        member_lines.append(kept)
                    else:
                        glossary_lines.append(kept)
            elif entry['tier'] == 'foundation':
                if entry['category'] == 'alias':
                    members.append(entry)
                else:
                    glossary.append(entry)
            elif entry['tier'] == 'topic':
                topics.append(entry)
            else:
                archive.append(entry)
        if member_lines or members:
            parts = ['# 群友称呼与人物档案\n',
                     '> 本文件保存群友称呼、QQ/昵称映射与人物别名；每条保留原文、来源与时间。\n']
            if member_lines:
                parts.append('\n## 旧 /ai记忆 手工称呼条目\n')
                parts.extend(line + '\n' for line in member_lines)
            parts.extend('\n' + _member_block(item) for item in members)
            files.append(('members.md', ''.join(parts).rstrip() + '\n'))
        if glossary_lines or glossary:
            parts = ['# 群内黑话、习惯与约定\n',
                     '> 本文件保存黑话、缩写、交流习惯与长期约定；每条保留原文、分类与时间。\n']
            if glossary_lines:
                parts.append('\n## 旧 /ai记忆 手工条目\n')
                parts.extend(line + '\n' for line in glossary_lines)
            parts.extend('\n' + _glossary_block(item) for item in glossary)
            files.append(('glossary.md', ''.join(parts).rstrip() + '\n'))
        if topics:
            topics.sort(key=lambda item: -item['updated_key'])
            files.append(('topics.md',
                          '# 群内专题记忆\n\n' + '\n'.join(_topic_block(item) for item in topics)))
        if archive:
            archive.sort(key=lambda item: -item['updated_key'])
            files.extend(_pack([_archive_block(item) for item in archive], 'archive-legacy'))
        archive_names = [name for name, _ in files if name.startswith('archive-legacy')]
        count_label = {
            'members.md': len(members) + len(member_lines),
            'glossary.md': len(glossary) + len(glossary_lines),
            'topics.md': len(topics),
        }
        index = ['# 群长期记忆总索引\n',
                 '本目录是本群共享的 Markdown 长期记忆笔记，按主题组织；每轮对话会自动注入本索引。\n',
                 '## 使用说明\n',
                 '- 需要细节时用 `memory_read(\'<文件名>\')`；跨文件检索用 `memory_search(\'关键词\')`。\n',
                 '- `archive-legacy*.md` 是旧记忆的历史归档，按需检索，不必每轮全量加载。\n',
                 '\n## 文件\n']
        descriptions = {
            'members.md': '群友称呼与人物档案',
            'glossary.md': '群内黑话、习惯与约定',
            'topics.md': '群内专题记忆',
        }
        for name, _ in files:
            if name.startswith('archive-legacy'):
                continue
            index.append(f'- `{name}`：{descriptions.get(name, name)}（{count_label.get(name, 0)} 条）\n')
        if archive_names:
            index.append(f'- {"、".join(f"`{name}`" for name in archive_names)}：'
                         f'历史归档，共 {len(archive)} 条，按需检索\n')
        files.insert(0, ('INDEX.md', ''.join(index)))
    else:
        archive = sorted(entries, key=lambda item: -item['updated_key'])
        files.extend(_pack([_archive_block(item) for item in archive], 'archive-legacy'))
        archive_names = [name for name, _ in files]
        index = ['# 个人会话长期记忆索引\n',
                 '本目录是你在个人会话中的 Markdown 长期记忆笔记；仅本人可见。\n',
                 '## 使用说明\n',
                 '- 需要细节时用 `memory_read(\'<文件名>\')`；跨文件检索用 `memory_search(\'关键词\')`。\n',
                 '\n## 文件\n']
        if archive_names:
            index.append(f'- {"、".join(f"`{name}`" for name in archive_names)}：'
                         f'从旧 Mneme 记忆无损导出的历史归档，共 {len(archive)} 条\n')
        files.insert(0, ('INDEX.md', ''.join(index)))
    # Keep a deterministic order and ensure every generated name is safe.
    for name, _ in files:
        if not READABLE_NAME.fullmatch(name):
            raise ValueError(f'generated unsafe note name: {name}')
    return files


def _notes_dir(state_dir: Path, scope: str) -> Path:
    return state_dir / 'scopes' / scope / 'notes'


def _safe_notes_target(state_dir: Path, scope: str) -> Path:
    scopes_dir = state_dir / 'scopes'
    scope_dir = scopes_dir / scope
    notes = scope_dir / 'notes'
    for path in (scopes_dir, scope_dir, notes):
        if _is_link(path):
            raise ValueError('unsafe notes directory (symlink/junction)')
    return notes


def _write_notes(state_dir: Path, scope: str, files: list[tuple[str, str]], force: bool) -> None:
    notes = _safe_notes_target(state_dir, scope)
    if notes.exists() and not force:
        raise FileExistsError('notes/INDEX.md already exists')
    notes.mkdir(parents=True, exist_ok=True)
    if force and notes.is_dir():
        for entry in notes.iterdir():
            if entry.is_file() and not entry.is_symlink():
                entry.unlink()
    for name, text in files:
        target = notes / name
        temp = notes / f'.tmp-{hashlib.sha256((scope + name).encode()).hexdigest()[:16]}.part'
        temp.write_text(text, encoding='utf-8')
        _private(temp)
        os.replace(temp, target)


def _backup_database(source: Path, destination: Path) -> dict:
    destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if destination.exists() or destination.is_symlink():
        destination.unlink()
    src = _connect_readonly(source)
    dst = sqlite3.connect(destination)
    try:
        src.backup(dst)
        dst.commit()
        integrity = dst.execute('PRAGMA integrity_check').fetchone()[0]
    finally:
        dst.close()
        src.close()
    _private(destination)
    return {'name': destination.name, 'bytes': destination.stat().st_size,
            'integrity': integrity}


def backup_all(state_dir: Path, backup_dir: Path) -> dict:
    if backup_dir.exists() or backup_dir.is_symlink():
        raise SystemExit(f'backup directory already exists: {backup_dir}')
    backup_dir.mkdir(parents=True, mode=0o700)
    _private(backup_dir, 0o700)
    results = []
    state = state_dir / 'state.sqlite3'
    if state.is_file() and not state.is_symlink():
        results.append(_backup_database(state, backup_dir / 'state.sqlite3'))
    for index, source in enumerate(discover_databases(state_dir)):
        label = source.parent.parent.name if source.parent.name == 'memory' else 'web-memory'
        prefix = scope_prefix(label) if SCOPE_RE.fullmatch(label) else 'unified'
        results.append(_backup_database(source, backup_dir / f'{index}-{prefix}-memory.db'))
    if any(item['integrity'] != 'ok' for item in results):
        raise SystemExit('backup integrity check failed')
    return {'dir': str(backup_dir), 'files': results, 'integrity': 'ok'}


def _is_group_scope(scope: str, entries: list[dict], explicit: set[str],
                    channels: dict[str, set[str]]) -> bool:
    if scope in explicit:
        return True
    if channels.get(scope, set()) & {'qq', 'memory'}:
        return True
    if any(entry['explicit'] or entry['tier'] == 'foundation' for entry in entries):
        return True
    return False


def plan(state_dir: Path, group_scopes: set[str], force: bool) -> list[dict]:
    workspaces = _workspace_map(state_dir)
    channels = _scope_channels(state_dir)
    collected: dict[str, list[dict]] = {}
    seen_ids: dict[str, set[str]] = {}
    for database in discover_databases(state_dir):
        unified = database.parent.name == 'web-memory'
        grouped = _rows_for_database(database, unified, workspaces)
        for scope, rows in grouped.items():
            bucket = collected.setdefault(scope, [])
            ids = seen_ids.setdefault(scope, set())
            for row in rows:
                key = str(row.get('id') or '')
                if key and key in ids:
                    continue
                ids.add(key)
                bucket.append(row)
    result = []
    for scope in sorted(collected):
        entries = [_parse_entry(row) for row in collected[scope]]
        entries.sort(key=lambda item: -item['updated_key'])
        group = _is_group_scope(scope, entries, group_scopes, channels)
        notes = _safe_notes_target(state_dir, scope)
        skipped = notes.joinpath('INDEX.md').is_file() and not force
        files = [] if skipped else build_scope_notes(entries, group=group)
        result.append({
            'scope': scope,
            'prefix': scope_prefix(scope),
            'kind': 'group' if group else 'personal',
            'rows': len(entries),
            'group_detected': group,
            'skipped_existing': skipped,
            'files': [{'name': name, 'bytes': len(text.encode('utf-8'))} for name, text in files],
            '_files': files,
        })
    return result


def apply(state_dir: Path, group_scopes: set[str], backup_dir: Path, force: bool) -> dict:
    backup = backup_all(state_dir, backup_dir)
    scopes = plan(state_dir, group_scopes, force)
    for item in scopes:
        if item.get('scope') and not item['skipped_existing']:
            _write_notes(state_dir, item['scope'], item['_files'], force)
            item['written'] = True
        else:
            item['written'] = False
    return {'backup': backup, 'scopes': scopes}


def _public(item: dict) -> dict:
    return {key: value for key, value in item.items() if not key.startswith('_')}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir', default=os.getenv('CS_AI_STATE_DIR', 'data/ai'))
    parser.add_argument('--dry-run', action='store_true', help='read-only plan (default)')
    parser.add_argument('--apply', action='store_true', help='write notes/ (requires --backup-dir)')
    parser.add_argument('--backup-dir', default='')
    parser.add_argument('--force', action='store_true', help='overwrite existing notes/')
    parser.add_argument('--group-scope', action='append', default=[],
                        help='scope treated as the group scope (repeatable / comma separated)')
    args = parser.parse_args(argv)
    state_dir = Path(args.state_dir).resolve()
    if not state_dir.is_dir():
        print(json.dumps({'ok': False, 'error': 'state directory not found'}, ensure_ascii=False))
        return 1
    group_scopes = {part.strip() for value in args.group_scope
                    for part in value.split(',') if part.strip()}
    if args.apply and not args.dry_run:
        if not args.backup_dir:
            print(json.dumps({'ok': False, 'error': '--apply requires --backup-dir'}, ensure_ascii=False))
            return 1
        result = apply(state_dir, group_scopes, Path(args.backup_dir).resolve(), args.force)
        result['ok'] = True
        result['scopes'] = [_public(item) for item in result['scopes']]
        print(json.dumps(result, ensure_ascii=False))
        return 0
    result = {'ok': True, 'dry_run': True,
              'scopes': [_public(item) for item in plan(state_dir, group_scopes, args.force)]}
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except SystemExit:
        raise
    except Exception as exc:  # noqa: BLE001 - CLI boundary, no memory content
        print(json.dumps({'ok': False, 'error': type(exc).__name__}, ensure_ascii=False))
        raise SystemExit(1)
