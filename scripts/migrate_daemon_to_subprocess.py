#!/usr/bin/env python3
"""Offline, idempotent reverse migration: DSH daemon layout -> subprocess layout.

Forward migration (``migrate_mneme_to_daemon.py``) copied one Mneme database per
scope into the resident daemon's unified database and stamped ``workspace_scope``
with the daemon workspace path. This script performs the exact inverse for a
switch back to ``CS_AI_DSH_MODE=subprocess``:

* read every ``memories`` row from ``<state_dir>/web-memory/memory.db`` and split
  it by the scope embedded in ``workspace_scope``
  (``scopes[/\\]<64hex>[/\\]workspace``);
* create ``<state_dir>/scopes/<scope>/memory/memory.db`` when absent with the
  source database's full ``sqlite_master`` schema (tables/indexes/triggers, FTS
  shadow tables excluded because creating the virtual table re-creates them);
* rewrite ``workspace_scope`` to the local canonical workspace path and stamp
  ``workspace_scope_source='explicit'`` (Mneme's ``strictScope`` only hard-filters
  explicit scopes; a per-scope database must still declare its scope);
* match rows by ``id``: identical core payload is skipped, a conflicting payload
  aborts that transaction with an error and never overwrites anything;
* move historical session logs from ``<state_dir>/web-sessions/<project>/
  csbot-<scope>/session.v3.jsonl`` to the per-scope subprocess harness layout.

Safety contract (mirrors ``migrate_mneme_to_daemon.py``):
* ``--dry-run`` is the default and writes nothing under the state directory; it
  only reads counts and runs read-only ``PRAGMA integrity_check`` probes.
* ``--apply`` requires a brand-new ``--backup-dir`` (an existing one is an
  error); every source/target database is snapshotted there first with the
  SQLite online backup API and chmod 0600 (chmod failures are tolerated on
  Windows, where the call is a no-op for regular files).
* Memory bodies are never printed; only scope hash prefixes, counts and
  integrity-check results leave the process (single JSON document on stdout).

Alignment basis for ``project_key`` / ``encode_segment``
--------------------------------------------------------
Verified line by line against the installed DSH implementation, read-only:

* Package root: ``<node global>/@deepseek-ai/dsh``
* File: ``node_modules/@deepseek-ai/dsh-session-persistence-jsonl/lib/index.js``
  (installed at ``.../@deepseek-ai/dsh/node_modules/@deepseek-ai/
  dsh-session-persistence-jsonl/lib/index.js``)
* Region marker ``//#region lib/types/format.js``; functions ``encodeSegment``
  and ``projectKey``, with the on-disk layout built by ``projectDir`` /
  ``sessionDir`` (``join(projectDir(root, cwd), encodeSegment(id))``).

Both functions iterate JavaScript UTF-16 **code units** (``charCodeAt``), not
Unicode code points, so this module encodes through ``utf-16-le`` with
``surrogatepass`` before mapping; that keeps lone surrogates and non-BMP
characters byte-for-byte identical to DSH. ``~XXXX`` is uppercase, zero-padded
to four hex digits. ``project_key`` folds runs of ``/``, ``\\`` and ``:`` into a
single ``-``, strips all leading ``-`` (empty -> ``root``), truncates to 251
characters and wraps the result in ``--...--``; ``encode_segment`` special-cases
the whole segments ``.`` and ``..``.
"""
from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import tempfile
from typing import Any, Iterator, Mapping

# ``workspace_scope`` values are absolute paths; only the 64-hex scope key is
# identity, everything around it is deployment-specific and rewritten locally.
SCOPE_RE = re.compile(r'scopes[/\\]([a-f0-9]{64})[/\\]workspace')

# DSH names a web-sessions project directory after ``projectKey(cwd)``; the
# remote daemon cwd ended in ``.../scopes-<64hex>-workspace`` (the dashes are
# folded separators), so this substring identifies the scope it belongs to.
SESSION_PROJECT_RE = re.compile(r'scopes-([a-f0-9]{64})-workspace')

# DSH keeps ``[A-Za-z0-9._-]`` literal and escapes everything else (including
# ``~``) as ``~XXXX``. ``~`` must never be literal, otherwise encoding is not
# injective.
SAFE_CHARACTER_RE = re.compile(r'[A-Za-z0-9._-]')

# The user-visible Mneme payload used for the idempotency digest. Mirrors
# ``migrate_mneme_to_daemon.row_digest`` so both directions agree on "same row".
CORE_FIELDS = ('type', 'title', 'content', 'tags', 'source')

# Columns that are deliberately rewritten for the target layout; they are never
# part of the digest, otherwise re-running the migration in place would conflict.
SCOPE_COLUMNS = ('workspace_scope', 'workspace_scope_source')

# FTS3/4/5 and rtree shadow tables are re-created by their virtual table; trying
# to create them explicitly raises "table ... already exists".
FTS_SHADOW_SUFFIXES = (
    '_data', '_idx', '_content', '_docsize', '_config', '_segments', '_segdir',
    '_stat', '_node', '_parent', '_rowid', '_aux',
)

PRIVATE_FILE = 0o600
PRIVATE_DIR = 0o700
SCHEMA_TYPES = ('table', 'index', 'trigger')


class MigrationError(RuntimeError):
    """A precondition or integrity failure; nothing is silently repaired."""


class MigrationConflict(MigrationError):
    """An ``id`` exists in the target with a different payload."""

    def __init__(self, message: str, details: dict | None = None) -> None:
        super().__init__(message)
        self.details: dict = details or {}


def _private(path: Path, mode: int = PRIVATE_FILE) -> None:
    """Best-effort chmod; Windows accepts it for regular files as a no-op."""
    try:
        os.chmod(path, mode)
    except OSError:
        pass


def scope_prefix(scope: str) -> str:
    """Short, non-reversible label for logs and backup file names."""
    return hashlib.sha256(scope.encode()).hexdigest()[:8]


def _code_units(raw: str) -> Iterator[int]:
    """Yield JavaScript UTF-16 code units for ``raw`` (DSH uses ``charCodeAt``)."""
    encoded = raw.encode('utf-16-le', 'surrogatepass')
    for offset in range(0, len(encoded), 2):
        yield int.from_bytes(encoded[offset:offset + 2], 'little')


def _escape_code_unit(code: int) -> str:
    return '~' + format(code, '04X')


def encode_segment(raw: str) -> str:
    """Encode any string as one filesystem-safe path segment (DSH parity).

    Mirrors ``encodeSegment`` in ``dsh-session-persistence-jsonl/lib/index.js``:
    ``.`` -> ``~002E``, ``..`` -> ``~002E~002E``, safe ASCII preserved, every
    other UTF-16 code unit (including ``~``) -> ``~XXXX`` uppercase hex.
    """
    if not raw:
        raise MigrationError('cannot encode an empty path segment')
    if raw == '.':
        return '~002E'
    if raw == '..':
        return '~002E~002E'
    out: list[str] = []
    for code in _code_units(raw):
        character = chr(code)
        if character != '~' and SAFE_CHARACTER_RE.fullmatch(character):
            out.append(character)
        else:
            out.append(_escape_code_unit(code))
    return ''.join(out)


def project_key(cwd: str) -> str:
    """Build the readable project directory key for ``cwd`` (DSH parity).

    Mirrors ``projectKey``: fold runs of ``/``, ``\\`` and ``:`` into one ``-``,
    keep safe ASCII, escape the rest as ``~XXXX``, strip leading ``-`` (empty ->
    ``root``), truncate to 251 characters and wrap in ``--...--``.
    """
    if not cwd:
        raise MigrationError('cannot encode an empty project path')
    out: list[str] = []
    separator_run = False
    for code in _code_units(cwd):
        character = chr(code)
        if character in '/\\:':
            if not separator_run:
                out.append('-')
            separator_run = True
        elif character != '~' and SAFE_CHARACTER_RE.fullmatch(character):
            out.append(character)
            separator_run = False
        else:
            out.append(_escape_code_unit(code))
            separator_run = False
    readable = ''.join(out)
    body = readable.lstrip('-') or 'root'
    return f'--{body[:251]}--'


def source_path(state_dir: Path) -> Path:
    return state_dir / 'web-memory' / 'memory.db'


def target_db(state_dir: Path, scope: str) -> Path:
    return state_dir / 'scopes' / scope / 'memory' / 'memory.db'


def local_workspace(state_dir: Path, scope: str) -> str:
    """Canonical local workspace path stored in ``workspace_scope``."""
    return str((state_dir / 'scopes' / scope / 'workspace').resolve())


def connect_readonly(path: Path) -> sqlite3.Connection:
    """Open an existing SQLite database strictly read-only (WAL aware)."""
    connection = sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=10)
    connection.row_factory = sqlite3.Row
    return connection


def _is_wal_database(path: Path) -> bool:
    """Whether the file header marks the database as WAL (bytes 18/19 == 2)."""
    try:
        with path.open('rb') as handle:
            header = handle.read(20)
    except OSError:
        return False
    return len(header) >= 20 and header[18] == 2 and header[19] == 2


def _needs_private_copy(path: Path) -> bool:
    """A WAL database is always read through a private copy.

    Opening a WAL database -- even with ``mode=ro`` -- makes SQLite create the
    ``-wal``/``-shm`` sidecars next to the file (they are gone after a clean
    close, so the header is the reliable signal). ``--dry-run`` promises not to
    write anything into the state directory, so every WAL source is snapshotted
    into a temporary directory first.
    """
    return path.with_name(path.name + '-wal').is_file() or _is_wal_database(path)


@contextlib.contextmanager
def readonly_connection(path: Path) -> Iterator[sqlite3.Connection]:
    """Yield a read-only connection, from a private snapshot when WAL is in use.

    SQLite may need to create the ``-shm`` sidecar of a WAL database even for a
    read-only open. Copying ``db`` + ``-wal`` + ``-shm`` into a temporary
    directory keeps the state directory untouched, which is what ``--dry-run``
    promises; a rollback-journal database is opened in place. The temporary
    directory is removed on exit.
    """
    connection: sqlite3.Connection | None = None
    try:
        if not _needs_private_copy(path):
            connection = connect_readonly(path)
            connection.execute('SELECT count(*) FROM sqlite_master').fetchone()
    except (sqlite3.Error, OSError):
        if connection is not None:
            try:
                connection.close()
            except sqlite3.Error:
                pass
        connection = None
    if connection is not None:
        try:
            yield connection
        finally:
            connection.close()
        return

    with tempfile.TemporaryDirectory(prefix='csbot-ai-migrate-') as temporary:
        snapshot_path = Path(temporary) / 'source.db'
        shutil.copy2(path, snapshot_path)
        for suffix in ('-wal', '-shm'):
            sidecar = path.with_name(path.name + suffix)
            if sidecar.is_file() and not sidecar.is_symlink():
                shutil.copy2(sidecar, snapshot_path.with_name(snapshot_path.name + suffix))
        connection = connect_readonly(snapshot_path)
        try:
            yield connection
        finally:
            connection.close()


def table_columns(connection: sqlite3.Connection, table: str = 'memories') -> list[str]:
    return [str(row[1]) for row in connection.execute(f'PRAGMA table_info({table})')]


def row_digest(row: Mapping[str, Any], fields: tuple[str, ...] = CORE_FIELDS) -> str:
    """Stable digest of a row's user-visible payload (never printed)."""
    payload = [str(row.get(name) or '') for name in fields]
    return hashlib.sha256(
        json.dumps(payload, ensure_ascii=True).encode()).hexdigest()


def integrity_check(path: Path) -> str:
    with readonly_connection(path) as connection:
        return str(connection.execute('PRAGMA integrity_check').fetchone()[0])


def collect_scopes(state_dir: Path) -> dict:
    """Read the unified daemon database and group rows by embedded scope.

    Returns a dict with ``source`` (or ``None``), ``columns``, ``rows``,
    ``unscoped`` (rows whose ``workspace_scope`` carries no scope key) and
    ``scopes`` mapping ``<64hex>`` -> list of row dicts.
    """
    source = source_path(state_dir)
    result: dict = {'source': None, 'columns': [], 'rows': 0, 'unscoped': 0, 'scopes': {}}
    if not source.is_file() or source.is_symlink():
        return result
    result['source'] = source
    with readonly_connection(source) as connection:
        columns = table_columns(connection)
        if 'content' not in columns:
            raise MigrationError(f'source database has no memories table: {source}')
        if 'id' not in columns:
            raise MigrationError('source memories table has no id column')
        result['columns'] = columns
        try:
            rows = connection.execute('SELECT * FROM memories ORDER BY rowid').fetchall()
        except sqlite3.OperationalError:  # WITHOUT ROWID table
            rows = connection.execute('SELECT * FROM memories').fetchall()

    grouped: dict[str, list[dict]] = {}
    unscoped = 0
    for row in rows:
        item = {name: row[name] for name in row.keys()}
        raw = item.get('workspace_scope')
        match = SCOPE_RE.search(raw) if isinstance(raw, str) else None
        if match is None:
            unscoped += 1
            continue
        grouped.setdefault(match.group(1), []).append(item)
    result.update(rows=len(rows), unscoped=unscoped, scopes=grouped)
    return result


def _existing_digests(target: Path) -> tuple[dict[str, str], tuple[str, ...]]:
    """Read-only ``id`` -> payload digest index plus the fields used.

    The returned field tuple is the target's available core columns; callers must
    digest source rows with exactly that tuple so both sides always agree even
    when the two schemas differ (a missing column simply reads as ``''``).
    """
    if target.is_symlink():
        raise MigrationError(f'refusing to read a symlinked database: {target}')
    if not target.is_file():
        return {}, CORE_FIELDS
    with readonly_connection(target) as connection:
        columns = table_columns(connection)
        if 'id' not in columns or 'content' not in columns:
            raise MigrationError(f'target database has no memories table: {target}')
        fields = tuple(name for name in CORE_FIELDS if name in columns)
        selection = ','.join(('id',) + fields)
        index: dict[str, str] = {}
        for row in connection.execute(f'SELECT {selection} FROM memories'):
            index[row['id']] = row_digest({name: row[name] for name in fields}, fields)
        return index, fields


def plan_memory_rows(state_dir: Path, collected: dict | None = None) -> list[dict]:
    """Read-only per-scope plan: how many rows would be inserted/skipped/conflict."""
    collected = collect_scopes(state_dir) if collected is None else collected
    plan: list[dict] = []
    for scope, rows in sorted(collected['scopes'].items()):
        target = target_db(state_dir, scope)
        existing, fields = _existing_digests(target)
        inserted = skipped = conflict = 0
        for row in rows:
            current = existing.get(row.get('id'))
            if current is None:
                inserted += 1
            elif current == row_digest(row, fields):
                skipped += 1
            else:
                conflict += 1
        plan.append({
            'scope': scope,
            'prefix': scope_prefix(scope),
            'rows': len(rows),
            'inserted': inserted,
            'skipped': skipped,
            'conflict': conflict,
            'target': target,
            'exists': target.is_file() and not target.is_symlink(),
            'workspace': local_workspace(state_dir, scope),
        })
    return plan


def snapshot(source: Path, destination: Path) -> None:
    """Consistent copy via the SQLite online backup API."""
    destination.parent.mkdir(parents=True, exist_ok=True, mode=PRIVATE_DIR)
    if destination.exists() or destination.is_symlink():
        destination.unlink()
    with readonly_connection(source) as source_connection:
        target_connection = sqlite3.connect(destination)
        try:
            source_connection.backup(target_connection)
            target_connection.commit()
        finally:
            target_connection.close()
    _private(destination)


def _prepare_parents(path: Path, root: Path) -> None:
    """Create missing directories below ``root``; never follow a symlink."""
    try:
        relative = path.relative_to(root)
    except ValueError as exc:
        raise MigrationError(f'refusing to write outside the state directory: {path}') from exc
    current = root
    for part in relative.parts:
        current = current / part
        if current.is_symlink():
            raise MigrationError(f'refusing to write through a symlinked path: {current}')
        if current.exists():
            if not current.is_dir():
                raise MigrationError(f'refusing to write through a non-directory: {current}')
            continue
        current.mkdir(mode=PRIVATE_DIR)
        _private(current, PRIVATE_DIR)


def _schema_statements(source: Path) -> list[tuple[str, str, str]]:
    """All table/index/trigger statements, FTS shadow tables excluded."""
    with readonly_connection(source) as connection:
        rows = [
            {'type': row['type'], 'name': row['name'], 'sql': row['sql']}
            for row in connection.execute(
                "SELECT type,name,sql FROM sqlite_master "
                "WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%'")
            if row['type'] in SCHEMA_TYPES
        ]
    virtual = {
        row['name'] for row in rows
        if row['type'] == 'table' and 'VIRTUAL TABLE' in row['sql'].upper()
    }
    shadow: set[str] = set()
    for name in virtual:
        shadow.update(name + suffix for suffix in FTS_SHADOW_SUFFIXES)

    def order(row: dict) -> tuple:
        kind = SCHEMA_TYPES.index(row['type'])
        virtual_table = row['type'] == 'table' and 'VIRTUAL TABLE' in row['sql'].upper()
        return (kind, 1 if virtual_table else 0, row['name'])

    return [
        (row['type'], row['name'], row['sql'])
        for row in sorted(rows, key=order)
        if row['name'] not in shadow
    ]


def create_scope_schema(source: Path, target: Path) -> list[str]:
    """Create a brand-new per-scope database with the source's exact schema.

    The schema is built in a hidden temporary file next to the target and moved
    into place only after the integrity check passes, so a crash never leaves a
    half-created database that a later run would mistake for an existing one.
    """
    statements = _schema_statements(source)
    target.parent.mkdir(parents=True, exist_ok=True, mode=PRIVATE_DIR)
    _private(target.parent, PRIVATE_DIR)
    if target.exists() or target.is_symlink():
        raise MigrationError(f'refusing to overwrite an existing database: {target}')
    descriptor, temporary_name = tempfile.mkstemp(
        prefix='.schema-', suffix='.db', dir=str(target.parent))
    os.close(descriptor)
    temporary = Path(temporary_name)
    temporary.unlink()
    skipped: list[str] = []
    try:
        connection = sqlite3.connect(temporary)
        try:
            for _kind, name, sql in statements:
                try:
                    connection.execute(sql)
                except sqlite3.OperationalError as exc:
                    message = str(exc).lower()
                    # A Python build without the FTS/rtree module can still
                    # migrate the plain memories table; record skipped objects.
                    if 'no such module' in message or 'no such tokenizer' in message:
                        skipped.append(name)
                        continue
                    if skipped and 'no such table' in message:
                        skipped.append(name)
                        continue
                    raise
            connection.commit()
            integrity = str(connection.execute('PRAGMA integrity_check').fetchone()[0])
        finally:
            connection.close()
        if integrity != 'ok':
            raise MigrationError(f'integrity check failed for new database {target.name}: {integrity}')
        _private(temporary)
        os.replace(temporary, target)
    finally:
        if temporary.exists():
            try:
                temporary.unlink()
            except OSError:
                pass
    return skipped


def _insert_scope_rows(
    state_dir: Path,
    scope: str,
    rows: list[dict],
    source_columns: list[str],
    target: Path,
) -> dict:
    """Insert one scope's rows in a single transaction; never overwrite."""
    if target.is_symlink():
        raise MigrationError(f'refusing to write a symlinked database: {target}')
    connection = sqlite3.connect(target, timeout=10)
    connection.row_factory = sqlite3.Row
    inserted = skipped = 0
    try:
        connection.execute('BEGIN IMMEDIATE')
        columns = table_columns(connection)
        if not columns:
            raise MigrationError(f'target database has no memories table: {target}')
        for column in SCOPE_COLUMNS:
            if column not in columns:
                # Transactional DDL: a conflict rollback also reverts this.
                connection.execute(f'ALTER TABLE memories ADD COLUMN {column} TEXT')
                columns.append(column)
        if 'id' not in columns:
            raise MigrationError(f'target memories table has no id column: {target}')
        fields = tuple(name for name in CORE_FIELDS if name in columns)
        names = [name for name in source_columns if name in columns]
        for column in SCOPE_COLUMNS:
            if column not in names:
                names.append(column)
        selection = ','.join(('id',) + fields)
        workspace = local_workspace(state_dir, scope)
        for row in rows:
            current = connection.execute(
                f'SELECT {selection} FROM memories WHERE id=?', (row.get('id'),)).fetchone()
            if current is not None:
                existing = {name: current[name] for name in fields}
                if row_digest(existing, fields) == row_digest(row, fields):
                    skipped += 1
                    continue
                connection.execute('ROLLBACK')
                raise MigrationConflict(
                    f'conflicting memory in scope {scope_prefix(scope)}: '
                    f"id={row.get('id')} (content differs; nothing was overwritten)",
                    details={'memory': {'inserted': inserted, 'skipped': skipped, 'conflict': 1}},
                )
            values = {name: row.get(name) for name in names}
            values['workspace_scope'] = workspace
            values['workspace_scope_source'] = 'explicit'
            ordered = list(values)
            connection.execute(
                'INSERT INTO memories (' + ','.join(ordered) + ') VALUES ('
                + ','.join('?' for _ in ordered) + ')',
                [values[name] for name in ordered],
            )
            inserted += 1
        connection.execute('COMMIT')
        integrity = str(connection.execute('PRAGMA integrity_check').fetchone()[0])
        if integrity != 'ok':
            raise MigrationError(
                f'integrity check failed for scope {scope_prefix(scope)}: {integrity}')
    except BaseException:
        try:
            connection.execute('ROLLBACK')
        except sqlite3.Error:
            pass
        raise
    finally:
        connection.close()
    return {'inserted': inserted, 'skipped': skipped, 'integrity': integrity}


def apply_memory(state_dir: Path, backup_dir: Path, collected: dict | None = None) -> dict:
    """Back up, split and write the unified database into per-scope databases."""
    collected = collect_scopes(state_dir) if collected is None else collected
    if backup_dir.exists() or backup_dir.is_symlink():
        raise MigrationError(f'backup directory already exists: {backup_dir}')
    backup_dir.mkdir(parents=True, mode=PRIVATE_DIR)
    _private(backup_dir, PRIVATE_DIR)

    backups: list[str] = []
    source = collected['source']
    if source is not None:
        destination = backup_dir / 'source-web-memory.db'
        snapshot(source, destination)
        backups.append(str(destination))
        for scope in sorted(collected['scopes']):
            target = target_db(state_dir, scope)
            if target.is_symlink():
                raise MigrationError(f'refusing to write a symlinked database: {target}')
            if target.is_file():
                destination = backup_dir / f'{scope_prefix(scope)}-memory.db'
                snapshot(target, destination)
                backups.append(str(destination))

    stats = {'scopes': 0, 'inserted': 0, 'skipped': 0, 'conflict': 0,
             'schemaSkipped': []}
    integrity: list[dict] = []
    if source is None:
        return {**stats, 'backups': backups, 'integrity': integrity}

    for scope in sorted(collected['scopes']):
        target = target_db(state_dir, scope)
        if not target.exists() and not target.is_symlink():
            _prepare_parents(target.parent, state_dir)
            skipped_schema = create_scope_schema(source, target)
            stats['schemaSkipped'].extend(
                f'{scope_prefix(scope)}:{name}' for name in skipped_schema)
        elif target.is_symlink() or not target.is_file():
            raise MigrationError(f'refusing to write a non-regular database: {target}')
        try:
            result = _insert_scope_rows(
                state_dir, scope, collected['scopes'][scope], collected['columns'], target)
        except MigrationConflict as exc:
            exc.details = {
                'memory': stats,
                'integrity': {'checks': {item['database']: item['result'] for item in integrity},
                              'allOk': all(item['result'] == 'ok' for item in integrity)},
                'backups': backups,
            }
            raise
        stats['scopes'] += 1
        stats['inserted'] += result['inserted']
        stats['skipped'] += result['skipped']
        integrity.append({
            'database': f'scopes/{scope_prefix(scope)}/memory/memory.db',
            'result': result['integrity'],
        })
    return {**stats, 'backups': backups, 'integrity': integrity}


def _same_bytes(first: Path, second: Path) -> bool:
    try:
        if first.stat().st_size != second.stat().st_size:
            return False
    except OSError:
        return False
    with first.open('rb') as left, second.open('rb') as right:
        while True:
            left_chunk = left.read(1 << 16)
            right_chunk = right.read(1 << 16)
            if left_chunk != right_chunk:
                return False
            if not left_chunk:
                return True


def _session_decision(source: Path, destination: Path, overwrite: bool) -> str:
    """``copy`` / ``replace`` / ``identical`` / ``stale`` for one session log."""
    if destination.is_symlink() or (destination.exists() and not destination.is_file()):
        raise MigrationError(f'refusing to overwrite a non-regular session target: {destination}')
    if not destination.exists():
        return 'copy'
    if _same_bytes(source, destination):
        return 'identical'
    if overwrite:
        return 'replace'
    try:
        source_stat = source.stat()
        destination_stat = destination.stat()
    except OSError:
        return 'stale'
    if (source_stat.st_mtime_ns > destination_stat.st_mtime_ns
            or source_stat.st_size > destination_stat.st_size):
        return 'replace'
    return 'stale'


SESSION_FILENAMES = ('session.v3.jsonl.zstd', 'session.v3.jsonl')


def session_target(state_dir: Path, scope: str) -> Path:
    """The subprocess harness session path for one scope and its local workspace.

    Subprocess mode uses ``--profile sdk-minimal`` whose persistence backend
    defaults to ``compression: "none"`` (``session.v3.jsonl``), whereas the
    resident web daemon writes zstd-compressed ``session.v3.jsonl.zstd``.
    """
    return (
        state_dir / 'scopes' / scope / 'harness' / 'sessions'
        / project_key(local_workspace(state_dir, scope))
        / encode_segment('csbot-' + scope)
        / 'session.v3.jsonl'
    )


def plan_sessions(state_dir: Path, overwrite: bool = False) -> list[dict]:
    """Read-only plan for the historical session logs under ``web-sessions``."""
    root = state_dir / 'web-sessions'
    if not root.is_dir() or root.is_symlink():
        return []
    entries: list[dict] = []
    for candidate in sorted(root.iterdir()):
        if candidate.is_symlink() or not candidate.is_dir():
            continue
        match = SESSION_PROJECT_RE.search(candidate.name)
        if match is None:
            continue
        scope = match.group(1)
        session_dir = candidate / f'csbot-{scope}'
        for filename in SESSION_FILENAMES:
            source = session_dir / filename
            if source.is_symlink() or not source.is_file():
                continue
            destination = session_target(state_dir, scope)
            entries.append({
                'scope': scope,
                'prefix': scope_prefix(scope),
                'source': source,
                'destination': destination,
                'action': _session_decision(source, destination, overwrite),
            })
            break

    # Two different project directories may claim the same scope; keep the
    # newest log deterministically instead of silently overwriting by scan order.
    by_destination: dict[Path, dict] = {}
    for entry in entries:
        current = by_destination.get(entry['destination'])
        if current is None:
            by_destination[entry['destination']] = entry
            continue
        try:
            source_stat = entry['source'].stat()
            current_stat = current['source'].stat()
            newer = (source_stat.st_mtime_ns, source_stat.st_size) > (
                current_stat.st_mtime_ns, current_stat.st_size)
        except OSError:
            newer = False
        if newer:
            by_destination[entry['destination']] = entry
    return sorted(by_destination.values(), key=lambda item: item['scope'])


def _decompress_zstd(source: Path, destination: Path) -> None:
    """Decompress a multi-frame ``.zstd`` session log via Node ``createZstdDecompress``."""
    node = shutil.which('node')
    if not node:
        raise MigrationError('node executable is required to decompress .zstd session logs')
    script = (
        "const fs = require('node:fs'), zlib = require('node:zlib'), {pipeline} = require('node:stream/promises');"
        "pipeline(fs.createReadStream(process.argv[1]), zlib.createZstdDecompress(), fs.createWriteStream(process.argv[2]))"
        ".catch(e => { console.error(e.message || e); process.exit(1); });"
    )
    result = subprocess.run(
        [node, '-e', script, str(source), str(destination)],
        capture_output=True, text=True, timeout=120,
    )
    if result.returncode != 0:
        raise MigrationError(f'failed to decompress {source.name}: {result.stderr.strip()[:200]}')


def _rewrite_session_header_cwd(path: Path, target_cwd: str) -> None:
    """Update the ``cwd`` field in the session JSONL header line to the local workspace."""
    raw = path.read_bytes()
    nl = raw.find(b'\n')
    if nl <= 0:
        return
    try:
        header = json.loads(raw[:nl].decode('utf-8'))
    except (UnicodeDecodeError, ValueError):
        return
    if not isinstance(header, dict) or header.get('type') != 'session':
        return
    if header.get('cwd') == target_cwd:
        return
    header['cwd'] = target_cwd
    new_first = json.dumps(header, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
    path.write_bytes(new_first + raw[nl:])


def _install_session(source: Path, destination: Path, *, target_cwd: str | None = None) -> None:
    """Copy (or zstd-decompress) one session log atomically, preserving mtime and 0600 mode."""
    descriptor, temporary_name = tempfile.mkstemp(
        prefix='.session-', suffix='.tmp', dir=str(destination.parent))
    os.close(descriptor)
    temporary = Path(temporary_name)
    try:
        if source.name.endswith('.zstd'):
            _decompress_zstd(source, temporary)
        else:
            shutil.copyfile(source, temporary)
        if target_cwd:
            _rewrite_session_header_cwd(temporary, target_cwd)
        shutil.copystat(source, temporary)
        _private(temporary)
        os.replace(temporary, destination)
        # Remove any stale opposite-compression sibling that would trigger DSH encodingMismatch.
        stale_zstd = destination.with_name(destination.name + '.zstd')
        if stale_zstd != destination and stale_zstd.is_file() and not stale_zstd.is_symlink():
            stale_zstd.unlink(missing_ok=True)
    except BaseException:
        try:
            temporary.unlink()
        except OSError:
            pass
        raise


def _prune_duplicate_project_sessions(destination: Path, scope: str) -> int:
    """Remove stale copies of ``csbot-<scope>`` left under old host project dirs.

    DSH scans every project directory beneath ``harness/sessions/`` and fails
    closed if the same session id exists in two project directories (for
    example a legacy ``--home-ubuntu-...`` copy alongside the new Windows path).
    """
    session_seg = encode_segment('csbot-' + scope)
    current_project = destination.parent.parent
    sessions_root = current_project.parent
    if not sessions_root.is_dir():
        return 0
    removed = 0
    for sibling in sorted(sessions_root.iterdir()):
        if sibling == current_project or sibling.is_symlink() or not sibling.is_dir():
            continue
        duplicate = sibling / session_seg
        if duplicate.is_dir() and not duplicate.is_symlink():
            shutil.rmtree(duplicate, ignore_errors=False)
            removed += 1
            try:
                if not any(sibling.iterdir()):
                    sibling.rmdir()
            except OSError:
                pass
    return removed


def apply_sessions(state_dir: Path, overwrite: bool = False,
                   entries: list[dict] | None = None) -> dict:
    """Copy session logs according to the plan; idempotent and never clobbers."""
    entries = plan_sessions(state_dir, overwrite=overwrite) if entries is None else entries
    result = {'migrated': 0, 'skipped': 0, 'replaced': 0, 'deduplicated': 0}
    for entry in entries:
        action = _session_decision(entry['source'], entry['destination'], overwrite)
        if action in ('identical', 'stale'):
            result['skipped'] += 1
            result['deduplicated'] += _prune_duplicate_project_sessions(
                entry['destination'], entry['scope'])
            continue
        _prepare_parents(entry['destination'].parent, state_dir)
        _install_session(entry['source'], entry['destination'],
                         target_cwd=local_workspace(state_dir, entry['scope']))
        result['deduplicated'] += _prune_duplicate_project_sessions(
            entry['destination'], entry['scope'])
        if action == 'replace':
            result['replaced'] += 1
        result['migrated'] += 1
    return result


def _session_counts(entries: list[dict]) -> dict:
    result = {'migrated': 0, 'skipped': 0, 'replaced': 0}
    for entry in entries:
        action = entry['action']
        if action in ('copy', 'replace'):
            result['migrated'] += 1
            if action == 'replace':
                result['replaced'] += 1
        else:
            result['skipped'] += 1
    return result


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='Split the DSH daemon memory/session state back into the '
                    'per-scope subprocess layout (offline, idempotent).')
    parser.add_argument('--state-dir', default=os.getenv('CS_AI_STATE_DIR', 'data/ai'),
                        help='DSH state directory (default: data/ai)')
    parser.add_argument('--backup-dir', default='',
                        help='new directory for SQLite online backups (required by --apply)')
    parser.add_argument('--overwrite-sessions', action='store_true',
                        help='always replace session logs (default: only if newer/larger)')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--apply', action='store_true',
                      help='write changes (default: dry run)')
    mode.add_argument('--dry-run', action='store_true',
                      help='only read counts and integrity results (the default)')
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    state_dir = Path(args.state_dir).resolve()
    backup_dir = Path(args.backup_dir).resolve() if args.backup_dir else None
    mode = 'apply' if args.apply else 'dry-run'
    report: dict = {
        'ok': False,
        'mode': mode,
        'stateDir': str(state_dir),
        'scopes': 0,
        'memory': {'rows': 0, 'unscoped': 0, 'inserted': 0, 'skipped': 0, 'conflict': 0},
        'sessions': {'migrated': 0, 'skipped': 0, 'replaced': 0},
        'integrity': {'allOk': False, 'checks': {}},
        'scopeDetails': [],
    }
    try:
        if not state_dir.is_dir() or state_dir.is_symlink():
            raise MigrationError(f'state directory not found: {state_dir}')
        if args.apply:
            if backup_dir is None:
                raise MigrationError('--apply requires --backup-dir <new-directory>')
            if backup_dir.exists() or backup_dir.is_symlink():
                raise MigrationError(f'backup directory already exists: {backup_dir}')

        collected = collect_scopes(state_dir)
        plan = plan_memory_rows(state_dir, collected)
        checks: dict[str, str] = {}
        if collected['source'] is not None:
            checks['source-web-memory'] = integrity_check(collected['source'])
        for entry in plan:
            if entry['exists']:
                checks[f'scopes/{entry["prefix"]}/memory/memory.db'] = integrity_check(
                    entry['target'])
        report['scopes'] = len(plan)
        report['scopeDetails'] = [
            {key: entry[key] for key in (
                'prefix', 'rows', 'inserted', 'skipped', 'conflict', 'exists')}
            for entry in plan
        ]
        report['memory'] = {
            'rows': collected['rows'],
            'unscoped': collected['unscoped'],
            'inserted': sum(entry['inserted'] for entry in plan),
            'skipped': sum(entry['skipped'] for entry in plan),
            'conflict': sum(entry['conflict'] for entry in plan),
        }
        report['integrity'] = {'allOk': all(value == 'ok' for value in checks.values()),
                               'checks': checks}
        if not report['integrity']['allOk']:
            raise MigrationError('integrity_check failed for an existing database')
        if report['memory']['conflict']:
            raise MigrationConflict(
                f"{report['memory']['conflict']} conflicting memory rows; nothing was written")

        session_entries = plan_sessions(state_dir, overwrite=args.overwrite_sessions)
        report['sessions'] = _session_counts(session_entries)

        if args.apply:
            applied = apply_memory(state_dir, backup_dir)
            report['memory'].update({
                'inserted': applied['inserted'],
                'skipped': applied['skipped'],
                'conflict': applied['conflict'],
            })
            merged = dict(checks)
            for item in applied['integrity']:
                merged[item['database']] = item['result']
            report['integrity'] = {'allOk': all(value == 'ok' for value in merged.values()),
                                   'checks': merged}
            report['backups'] = applied['backups']
            if applied['schemaSkipped']:
                report['schemaSkipped'] = applied['schemaSkipped']
            report['sessions'] = apply_sessions(
                state_dir, overwrite=args.overwrite_sessions, entries=session_entries)
        report['ok'] = True
    except MigrationConflict as exc:
        report['ok'] = False
        report['error'] = str(exc)
        report.update(exc.details)
        # Sessions are copied only after every memory transaction commits, so a
        # conflict means they were never attempted; do not claim a migration.
        report['sessions'] = {'migrated': 0, 'skipped': 0, 'replaced': 0}
    except (MigrationError, sqlite3.Error, OSError) as exc:
        report['ok'] = False
        report['error'] = f'{type(exc).__name__}: {exc}'
    print(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2))
    return 0 if report['ok'] else 1


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except SystemExit:
        raise
    except Exception as exc:  # noqa: BLE001 - CLI boundary
        print(f'FAIL: {type(exc).__name__}: {exc}')
        raise SystemExit(1)
