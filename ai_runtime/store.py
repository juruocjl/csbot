"""Durable operational state. This file contains no provider credentials."""
from __future__ import annotations

import json
import hashlib
import os
import re
import sqlite3
import threading
import time
import uuid
from datetime import date as _date
from pathlib import Path

try:  # POSIX advisory locking; absent on Windows.
    import fcntl
except ImportError:  # pragma: no cover - Windows
    fcntl = None

try:  # Windows byte-range locking on the same lock file.
    import msvcrt
except ImportError:  # pragma: no cover - POSIX
    msvcrt = None


# Sources of truth for ``member_birthdays``. ``unknown`` means the QQ profile was
# already queried and does not expose a birthday, so it must not be queried again
# on every incremental sync.
BIRTHDAY_SOURCES = frozenset({'qq_profile', 'manual', 'disabled', 'unknown'})
BIRTHDAY_MANUAL_SOURCES = frozenset({'manual', 'disabled'})


def normalize_member_birthday(mmdd) -> str | None:
    """Normalize ``"M-D"``/``"MM-DD"`` into ``"MM-DD"`` (leap day included)."""
    if not isinstance(mmdd, str):
        return None
    match = re.fullmatch(r'(\d{1,2})-(\d{1,2})', mmdd.strip())
    if not match:
        return None
    month, day = int(match.group(1)), int(match.group(2))
    try:
        _date(2024, month, day)
    except ValueError:
        return None
    return f'{month:02d}-{day:02d}'


USAGE_COLUMNS = (
    'created_at', 'created_at_ms', 'run_id', 'channel', 'group_id', 'provider',
    'model', 'scene', 'input_tokens', 'uncached_input_tokens', 'cached_tokens',
    'cache_write_tokens', 'output_tokens', 'reasoning_tokens',
    'image_input_tokens', 'image_output_tokens', 'cost_usd', 'nocache_cost_usd',
    'size', 'quality',
)
_USAGE_TEXT = {'run_id', 'channel', 'group_id', 'provider', 'model', 'scene', 'size', 'quality'}
_USAGE_COST = {'cost_usd', 'nocache_cost_usd'}


def _lock_exclusive(handle) -> None:
    """Take a non-blocking exclusive lock on ``handle``.

    POSIX keeps the historical ``flock`` call.  Windows has no ``flock``; the
    lock file is instead locked with ``msvcrt.locking`` over its first byte, so
    exactly one backend process owns the state directory on either platform.
    Raises ``OSError`` when another process already holds the lock.
    """
    if os.name == 'nt':
        if msvcrt is None:  # pragma: no cover - no supported locking primitive
            raise OSError('no file locking primitive available on this platform')
        handle.seek(0, os.SEEK_END)
        if handle.tell() < 1:  # msvcrt locks a byte range, so the file cannot be empty
            handle.write(b'\0')
            handle.flush()
        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        return
    if fcntl is None:  # pragma: no cover - no supported locking primitive
        raise OSError('no file locking primitive available on this platform')
    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)


def _unlock(handle) -> None:
    """Best-effort release of the lock taken by :func:`_lock_exclusive`."""
    if handle is None or getattr(handle, 'closed', False):
        return
    try:
        if os.name == 'nt':
            if msvcrt is None:  # pragma: no cover - no supported locking primitive
                return
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        elif fcntl is not None:
            fcntl.flock(handle, fcntl.LOCK_UN)
    except (OSError, AttributeError):
        # The handle is about to be closed; a failed unlock cannot leak the lock.
        pass


class StateStore:
    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        os.chmod(path.parent, 0o700)
        self._closed = False
        self.owner = open(path.with_suffix('.lock'), 'a+b')
        try:
            _lock_exclusive(self.owner)
        except OSError:
            self.owner.close()
            raise RuntimeError('AI state is already owned by another backend process') from None
        self.lock = threading.RLock()
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA busy_timeout=10000")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS outbound (
          id TEXT PRIMARY KEY, bot_id TEXT NOT NULL, group_id TEXT NOT NULL,
          api TEXT NOT NULL, payload TEXT NOT NULL, created_at INTEGER NOT NULL,
          status TEXT NOT NULL, message_id INTEGER, record_id INTEGER,
          run_id TEXT, error TEXT, recalled_at INTEGER);
        CREATE UNIQUE INDEX IF NOT EXISTS outbound_platform
          ON outbound(bot_id,group_id,message_id) WHERE message_id IS NOT NULL;
        CREATE INDEX IF NOT EXISTS outbound_pending ON outbound(status,bot_id,created_at);
        CREATE TABLE IF NOT EXISTS runs (
          id TEXT PRIMARY KEY, scope TEXT NOT NULL, group_id TEXT NOT NULL,
          user_id TEXT NOT NULL, channel TEXT NOT NULL, created_at INTEGER NOT NULL,
          status TEXT NOT NULL, request TEXT NOT NULL, response TEXT, error TEXT,
          cutoff INTEGER NOT NULL DEFAULT 0);
        CREATE INDEX IF NOT EXISTS runs_scope_time ON runs(scope,created_at);
        CREATE TABLE IF NOT EXISTS run_aliases (
          short_id TEXT PRIMARY KEY, run_id TEXT NOT NULL UNIQUE REFERENCES runs(id));
        CREATE TABLE IF NOT EXISTS scopes (
          id TEXT PRIMARY KEY, cursor INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS blocks (
          id TEXT PRIMARY KEY, group_id TEXT NOT NULL, message_ids TEXT NOT NULL,
          created_at INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS migrations (
          scope TEXT NOT NULL, name TEXT NOT NULL, completed_at INTEGER NOT NULL,
          PRIMARY KEY(scope,name));
        CREATE TABLE IF NOT EXISTS run_events (
          seq INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL,
          payload TEXT NOT NULL, created_at REAL NOT NULL, bytes INTEGER NOT NULL);
        CREATE INDEX IF NOT EXISTS run_events_run ON run_events(run_id,seq);
        -- Covering index for the byte-budget aggregate in events.prune(): the
        -- bare `sum(bytes)` used to scan every row (24 s on a 1.27 M-row / 180 MB
        -- table), blocking the shared asyncio loop on the first AI turn.
        CREATE INDEX IF NOT EXISTS run_events_bytes ON run_events(bytes);
        CREATE TABLE IF NOT EXISTS run_images (
          id TEXT PRIMARY KEY,run_id TEXT NOT NULL,digest TEXT NOT NULL,caption TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS ai_usage (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          created_at INTEGER NOT NULL,
          created_at_ms INTEGER NOT NULL,
          run_id TEXT NOT NULL,
          channel TEXT NOT NULL,
          group_id TEXT NOT NULL,
          provider TEXT NOT NULL,
          model TEXT NOT NULL,
          scene TEXT NOT NULL,
          input_tokens INTEGER NOT NULL DEFAULT 0,
          uncached_input_tokens INTEGER NOT NULL DEFAULT 0,
          cached_tokens INTEGER NOT NULL DEFAULT 0,
          cache_write_tokens INTEGER NOT NULL DEFAULT 0,
          output_tokens INTEGER NOT NULL DEFAULT 0,
          reasoning_tokens INTEGER NOT NULL DEFAULT 0,
          image_input_tokens INTEGER NOT NULL DEFAULT 0,
          image_output_tokens INTEGER NOT NULL DEFAULT 0,
          cost_usd REAL NOT NULL DEFAULT 0.0,
          nocache_cost_usd REAL NOT NULL DEFAULT 0.0,
          size TEXT NOT NULL DEFAULT '',
          quality TEXT NOT NULL DEFAULT ''
        );
        CREATE INDEX IF NOT EXISTS ai_usage_run ON ai_usage(run_id, id);
        CREATE INDEX IF NOT EXISTS ai_usage_created ON ai_usage(created_at);
        CREATE TABLE IF NOT EXISTS birthday_cooldowns (
          user_id TEXT PRIMARY KEY,
          updated_at INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS birthday_wishes (
          group_id TEXT NOT NULL,
          user_id TEXT NOT NULL,
          year INTEGER NOT NULL,
          target_date TEXT NOT NULL,
          source TEXT NOT NULL,
          status TEXT NOT NULL,
          run_id TEXT,
          draft_text TEXT,
          delivered_via TEXT,
          error TEXT,
          created_at INTEGER NOT NULL,
          updated_at INTEGER NOT NULL,
          sent_at INTEGER,
          PRIMARY KEY (group_id, user_id, year)
        );
        CREATE INDEX IF NOT EXISTS birthday_wishes_date ON birthday_wishes(group_id, target_date, status);
        CREATE TABLE IF NOT EXISTS member_birthdays (
          uid TEXT PRIMARY KEY,
          mmdd TEXT,
          source TEXT NOT NULL,
          profile_year INTEGER,
          name TEXT NOT NULL DEFAULT '',
          synced_at INTEGER NOT NULL DEFAULT 0,
          updated_at INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS member_birthdays_mmdd ON member_birthdays(mmdd);
        """)
        if 'recalled_at' not in {row[1] for row in self.db.execute('PRAGMA table_info(outbound)')}:
            self.db.execute('ALTER TABLE outbound ADD COLUMN recalled_at INTEGER')
        # Assign old records in insertion order once. Published aliases never
        # change when a newer run has the same UUID suffix.
        for row in self.db.execute('SELECT r.id FROM runs r LEFT JOIN run_aliases a ON a.run_id=r.id WHERE a.run_id IS NULL ORDER BY r.rowid').fetchall():
            self._assign_run_alias(row['id'])
        # No blind resend/replay after a crash: transport outcome may be unknown.
        self.db.execute("UPDATE runs SET status='interrupted',error='HostRestarted' WHERE status IN ('queued','running')")
        self.db.execute("UPDATE outbound SET status='unknown',error='HostRestarted' WHERE status='pending'")
        self.db.commit()
        os.chmod(path, 0o600)

    def execute(self, sql: str, args=()):
        with self.lock:
            cur = self.db.execute(sql, args)
            self.db.commit()
            return cur.rowcount

    def close(self):
        """Close the SQLite connection and release the state lock (idempotent)."""
        if getattr(self, '_closed', False):
            return
        self._closed = True
        db = getattr(self, 'db', None)
        try:
            if db is not None:
                db.close()
        finally:
            owner = getattr(self, 'owner', None)
            _unlock(owner)
            try:
                if owner is not None:
                    owner.close()
            except OSError:
                pass

    def rows(self, sql: str, args=()) -> list[dict]:
        with self.lock:
            return [dict(row) for row in self.db.execute(sql, args).fetchall()]

    def stage(self, bot_id: str, group_id: str, api: str, payload: list, run_id: str | None) -> str:
        key = str(uuid.uuid4())
        encoded=json.dumps(payload, ensure_ascii=False)
        with self.lock:
            staged=self.db.execute("SELECT coalesce(sum(length(CAST(payload AS BLOB))),0) FROM outbound WHERE status IN ('pending','sent','unknown')").fetchone()[0]
            if staged+len(encoded.encode())>64*1024**2:
                raise ValueError('发送归档暂存已满，需要管理员处理未确认记录；本条尚未发送')
            self.execute("INSERT INTO outbound(id,bot_id,group_id,api,payload,created_at,status,run_id) VALUES(?,?,?,?,?,?,'pending',?)",
                         (key, bot_id, group_id, api, encoded, int(time.time()), run_id))
        return key

    def outbound_result(self, key: str, mid: int | None, error: str | None = None):
        self.execute("UPDATE outbound SET status=?,message_id=?,error=? WHERE id=?",
                     ("failed" if error else "sent" if mid is not None else "unknown", mid, error, key))

    def register_run(self, key: str, scope: str, gid: str, uid: str, channel: str, request: str):
        with self.lock, self.db:
            self.db.execute("INSERT INTO runs(id,scope,group_id,user_id,channel,created_at,status,request) VALUES(?,?,?,?,?,?,'queued',?)",
                            (key, scope, gid, uid, channel, int(time.time()), request))
            self._assign_run_alias(key)

    def _assign_run_alias(self, key: str):
        try: compact = uuid.UUID(key).hex
        except ValueError: compact = hashlib.sha256(key.encode()).hexdigest()
        for length in range(12, len(compact)+1, 4):
            candidate = compact[-length:]
            if not self.db.execute('SELECT 1 FROM run_aliases WHERE short_id=?', (candidate,)).fetchone():
                self.db.execute('INSERT INTO run_aliases(short_id,run_id) VALUES(?,?)', (candidate, key))
                return
        raise ValueError('AI short ID could not be allocated')

    def short_run_id(self, key: str) -> str | None:
        rows = self.rows('SELECT short_id FROM run_aliases WHERE run_id=?', (key,))
        return rows[0]['short_id'] if rows else None

    def resolve_run_id(self, key: str, gid: str, uid: str) -> str | None:
        if not gid or not uid or not isinstance(key, str): return None
        if re.fullmatch(r'[0-9a-fA-F]{12,32}', key):
            rows = self.rows('SELECT run_id FROM run_aliases WHERE short_id=?', (key.lower(),))
            target = rows[0]['run_id'] if rows else None
        elif re.fullmatch(r'[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}', key):
            target = key.lower()
        else: return None
        return target if target and self.can_read(target, gid, uid) else None

    def get_run(self, key: str) -> dict | None:
        rows = self.rows("SELECT * FROM runs WHERE id=?", (key,))
        return rows[0] if rows else None

    def conversations(self, gid: str, uid: str, before: int | None = None):
        if not gid or not uid:
            raise ValueError('group and user identity required')
        if before is not None and (type(before) is not int or not 0 < before < 2**63):
            raise ValueError('invalid list cursor')
        rows = self.rows("""SELECT rowid AS cursor,id,substr(request,1,300) AS request,status,channel,created_at
            FROM runs WHERE group_id=? AND (channel IN ('qq','report','birthday','memory') OR (channel='web' AND user_id=?))
            AND (? IS NULL OR rowid<?) ORDER BY rowid DESC LIMIT 31""", (gid, uid, before, before))
        page = rows[:30]
        cursor = page[-1]['cursor'] if len(rows)>30 else None
        for row in page: row.pop('cursor')
        return {'records': page, 'nextCursor': cursor}

    def can_read(self, key: str, gid: str, uid: str) -> bool:
        row = self.get_run(key)
        return bool(gid and uid and row and row["group_id"] == gid and
                    (row["channel"] in ('qq', 'report', 'birthday', 'memory') or (row["channel"] == 'web' and row["user_id"] == uid)))

    def get_birthday_cooldown(self, user_id: str) -> int | None:
        rows = self.rows('SELECT updated_at FROM birthday_cooldowns WHERE user_id=?', (str(user_id),))
        return int(rows[0]['updated_at']) if rows else None

    def set_birthday_cooldown(self, user_id: str, updated_at: int | None = None) -> None:
        stamp = int(time.time()) if updated_at is None else int(updated_at)
        self.execute(
            """INSERT INTO birthday_cooldowns(user_id,updated_at) VALUES(?,?)
               ON CONFLICT(user_id) DO UPDATE SET updated_at=excluded.updated_at""",
            (str(user_id), stamp),
        )

    def get_birthday_wish(self, group_id: str, user_id: str, year: int) -> dict | None:
        rows = self.rows(
            'SELECT * FROM birthday_wishes WHERE group_id=? AND user_id=? AND year=?',
            (str(group_id), str(user_id), int(year)),
        )
        return rows[0] if rows else None

    def upsert_birthday_draft(self, group_id: str, user_id: str, year: int,
                              target_date: str, source: str, run_id: str,
                              draft_text: str) -> None:
        """Store a pre-generated draft without ever demoting an already sent wish."""
        now = int(time.time())
        self.execute(
            """INSERT INTO birthday_wishes(group_id,user_id,year,target_date,source,status,
                   run_id,draft_text,created_at,updated_at)
               VALUES(?,?,?,?,?,'drafted',?,?,?,?)
               ON CONFLICT(group_id,user_id,year) DO UPDATE SET
                   target_date=excluded.target_date,
                   source=excluded.source,
                   status='drafted',
                   run_id=excluded.run_id,
                   draft_text=excluded.draft_text,
                   error=NULL,
                   updated_at=excluded.updated_at
               WHERE birthday_wishes.status!='sent'""",
            (str(group_id), str(user_id), int(year), str(target_date), str(source),
             str(run_id), str(draft_text), now, now),
        )

    def mark_birthday_failed(self, group_id: str, user_id: str, year: int,
                             target_date: str, source: str, error: str,
                             run_id: str | None = None) -> None:
        now = int(time.time())
        self.execute(
            """INSERT INTO birthday_wishes(group_id,user_id,year,target_date,source,status,
                   run_id,error,created_at,updated_at)
               VALUES(?,?,?,?,?,'failed',?,?,?,?)
               ON CONFLICT(group_id,user_id,year) DO UPDATE SET
                   target_date=excluded.target_date,
                   source=excluded.source,
                   status='failed',
                   run_id=coalesce(excluded.run_id,birthday_wishes.run_id),
                   error=excluded.error,
                   updated_at=excluded.updated_at
               WHERE birthday_wishes.status!='sent'""",
            (str(group_id), str(user_id), int(year), str(target_date), str(source),
             None if run_id is None else str(run_id), str(error)[:500], now, now),
        )

    def mark_birthday_sent(self, group_id: str, user_id: str, year: int,
                           target_date: str, source: str, run_id: str | None,
                           draft_text: str, delivered_via: str) -> None:
        now = int(time.time())
        self.execute(
            """INSERT INTO birthday_wishes(group_id,user_id,year,target_date,source,status,
                   run_id,draft_text,delivered_via,created_at,updated_at,sent_at)
               VALUES(?,?,?,?,?,'sent',?,?,?,?,?,?)
               ON CONFLICT(group_id,user_id,year) DO UPDATE SET
                   target_date=excluded.target_date,
                   source=excluded.source,
                   status='sent',
                   run_id=coalesce(excluded.run_id,birthday_wishes.run_id),
                   draft_text=excluded.draft_text,
                   delivered_via=excluded.delivered_via,
                   error=NULL,
                   updated_at=excluded.updated_at,
                   sent_at=excluded.sent_at""",
            (str(group_id), str(user_id), int(year), str(target_date), str(source),
             None if run_id is None else str(run_id), str(draft_text), str(delivered_via),
             now, now, now),
        )

    def clear_unsent_birthday_draft(self, user_id: str, year: int | None = None) -> int:
        """Drop drafts for a member who just changed/disabled their birthday."""
        with self.lock:
            cur = self.db.execute(
                """DELETE FROM birthday_wishes
                   WHERE user_id=? AND status!='sent' AND (? IS NULL OR year=?)""",
                (str(user_id), None if year is None else int(year),
                 None if year is None else int(year)),
            )
            self.db.commit()
            return int(cur.rowcount)

    def get_member_birthday(self, uid: str) -> dict | None:
        rows = self.rows('SELECT * FROM member_birthdays WHERE uid=?', (str(uid).strip(),))
        return rows[0] if rows else None

    def list_member_birthdays(self, uids=None) -> dict[str, dict]:
        """Return ``{uid: row}`` for every stored member (or just ``uids``)."""
        if uids is None:
            return {row['uid']: row for row in
                    self.rows('SELECT * FROM member_birthdays ORDER BY uid')}
        wanted = sorted({str(uid).strip() for uid in uids if str(uid).strip()})
        result: dict[str, dict] = {}
        for start in range(0, len(wanted), 500):
            chunk = wanted[start:start + 500]
            marks = ','.join('?' for _ in chunk)
            for row in self.rows(
                    f'SELECT * FROM member_birthdays WHERE uid IN ({marks})', tuple(chunk)):
                result[row['uid']] = row
        return result

    def upsert_member_birthday(self, uid: str, mmdd, source: str, *,
                               profile_year: int | None = None,
                               name: str | None = None,
                               synced_at: int | None = None,
                               force: bool = False) -> dict:
        """Insert/refresh one row while never clobbering a manual/disabled choice.

        ``force=True`` is reserved for restoring the QQ profile (``/清除生日``)
        or for an explicit ``/设置生日`` write. ``name=None`` keeps the stored
        group card name, so a profile refresh cannot blank it.
        """
        uid = str(uid).strip()
        if not uid:
            raise ValueError('member birthday requires a user id')
        if source not in BIRTHDAY_SOURCES:
            raise ValueError(f'invalid birthday source: {source!r}')
        normalized = normalize_member_birthday(mmdd)
        if source in {'manual', 'qq_profile'} and not normalized:
            raise ValueError(f'{source} birthday requires a valid MM-DD')
        if source in {'disabled', 'unknown'}:
            normalized = None
        existing = self.get_member_birthday(uid)
        if (existing and existing['source'] in BIRTHDAY_MANUAL_SOURCES
                and source not in BIRTHDAY_MANUAL_SOURCES and not force):
            return existing
        now = int(time.time())
        if synced_at is None:
            synced_at = 0 if source in BIRTHDAY_MANUAL_SOURCES else now
        year = profile_year if type(profile_year) is int and 1 <= profile_year <= 9999 else None
        display_name = None if name is None else str(name)[:100]
        self.execute(
            """INSERT INTO member_birthdays(uid,mmdd,source,profile_year,name,synced_at,updated_at)
               VALUES(?,?,?,?,?,?,?)
               ON CONFLICT(uid) DO UPDATE SET
                   mmdd=excluded.mmdd,
                   source=excluded.source,
                   profile_year=excluded.profile_year,
                   name=CASE WHEN ? THEN member_birthdays.name ELSE excluded.name END,
                   synced_at=excluded.synced_at,
                   updated_at=excluded.updated_at""",
            (uid, normalized, str(source), year, display_name or '', int(synced_at), now,
             1 if display_name is None else 0),
        )
        return self.get_member_birthday(uid) or {}

    def update_member_birthday_names(self, names: dict) -> int:
        """Refresh stored group card names; returns how many rows changed."""
        changed = 0
        now = int(time.time())
        with self.lock:
            for raw_uid, raw_name in (names or {}).items():
                uid = str(raw_uid).strip()
                name = str(raw_name or '').strip()[:100]
                if not uid or not name:
                    continue
                cur = self.db.execute(
                    'UPDATE member_birthdays SET name=?,updated_at=? WHERE uid=? AND name!=?',
                    (name, now, uid, name),
                )
                changed += max(int(cur.rowcount), 0)
            self.db.commit()
        return changed

    def migrate_birthday_overrides(self, overrides: dict | None) -> tuple[int, dict]:
        """Idempotently import legacy ``birthday_overrides`` into the member table.

        Returns ``(migrated_count, unrecognized_remaining)``. Existing
        manual/disabled rows win, so a second run changes nothing.
        """
        migrated = 0
        remaining: dict[str, str] = {}
        for raw_uid, raw_value in (overrides or {}).items():
            uid = str(raw_uid).strip()
            source: str | None = None
            mmdd: str | None = None
            if isinstance(raw_value, str):
                value = raw_value.strip()
                if value.lower() == 'none':
                    source = 'disabled'
                else:
                    mmdd = normalize_member_birthday(value)
                    if mmdd:
                        source = 'manual'
            if source is None or not uid.isdigit():
                remaining[raw_uid] = raw_value
                continue
            existing = self.get_member_birthday(uid)
            if existing and existing['source'] in BIRTHDAY_MANUAL_SOURCES:
                continue
            self.upsert_member_birthday(uid, mmdd, source, force=True)
            migrated += 1
        return migrated, remaining

    def record_usage(self, item: dict) -> int:
        """Append one immutable billing row and return its autoincrement id."""
        source = dict(item or {})
        now = time.time()
        source.setdefault('created_at', int(now))
        source.setdefault('created_at_ms', int(now * 1000))
        values = {}
        for name in USAGE_COLUMNS:
            if name in _USAGE_TEXT:
                values[name] = str(source.get(name) or '')
            elif name in _USAGE_COST:
                try:
                    values[name] = float(source.get(name) or 0.0)
                except (TypeError, ValueError):
                    values[name] = 0.0
            else:
                try:
                    values[name] = int(source.get(name) or 0)
                except (TypeError, ValueError):
                    values[name] = 0
        columns = ','.join(USAGE_COLUMNS)
        placeholders = ','.join('?' for _ in USAGE_COLUMNS)
        with self.lock:
            cur = self.db.execute(
                f'INSERT INTO ai_usage({columns}) VALUES({placeholders})',
                tuple(values[name] for name in USAGE_COLUMNS),
            )
            self.db.commit()
            return int(cur.lastrowid)

    def list_usage_after(self, after_id: int = 0, limit: int = 500) -> dict:
        """Cursor pagination for the read-only Tailnet ledger endpoint."""
        if not isinstance(after_id, int) or isinstance(after_id, bool) or after_id < 0:
            raise ValueError('after_id must be a non-negative integer')
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 2000:
            raise ValueError('limit must be between 1 and 2000')
        columns = 'id,' + ','.join(USAGE_COLUMNS)
        with self.lock:
            max_id = int(self.db.execute(
                'SELECT coalesce(max(id),0) FROM ai_usage').fetchone()[0])
            rows = [dict(row) for row in self.db.execute(
                f'SELECT {columns} FROM ai_usage WHERE id > ? ORDER BY id ASC LIMIT ?',
                (after_id, limit + 1),
            ).fetchall()]
        has_more = len(rows) > limit
        items = rows[:limit]
        return {
            'schema_version': 1,
            'after_id': after_id,
            'limit': limit,
            'count': len(items),
            'has_more': has_more,
            'next_after_id': items[-1]['id'] if items else after_id,
            'max_id': max_id,
            'items': items,
        }

    def run_usage_summary(self, run_id: str) -> dict:
        with self.lock:
            row = self.db.execute(
                """SELECT count(*) AS calls,
                       coalesce(sum(input_tokens),0) AS input_tokens,
                       coalesce(sum(uncached_input_tokens),0) AS uncached_input_tokens,
                       coalesce(sum(cached_tokens),0) AS cached_tokens,
                       coalesce(sum(cache_write_tokens),0) AS cache_write_tokens,
                       coalesce(sum(output_tokens),0) AS output_tokens,
                       coalesce(sum(reasoning_tokens),0) AS reasoning_tokens,
                       coalesce(sum(image_input_tokens),0) AS image_input_tokens,
                       coalesce(sum(image_output_tokens),0) AS image_output_tokens,
                       coalesce(sum(cost_usd),0) AS cost_usd,
                       coalesce(sum(nocache_cost_usd),0) AS nocache_cost_usd
                FROM ai_usage WHERE run_id=?""",
                (str(run_id or ''),),
            ).fetchone()
        input_tokens = int(row['input_tokens'])
        cached_tokens = int(row['cached_tokens'])
        return {
            'calls': int(row['calls']),
            'input_tokens': input_tokens,
            'uncached_input_tokens': int(row['uncached_input_tokens']),
            'cached_tokens': cached_tokens,
            'cache_write_tokens': int(row['cache_write_tokens']),
            'output_tokens': int(row['output_tokens']),
            'reasoning_tokens': int(row['reasoning_tokens']),
            'image_input_tokens': int(row['image_input_tokens']),
            'image_output_tokens': int(row['image_output_tokens']),
            'cost_usd': round(float(row['cost_usd']), 8),
            'nocache_cost_usd': round(float(row['nocache_cost_usd']), 8),
            'cache_hit_pct': round(cached_tokens / input_tokens * 100.0, 1) if input_tokens > 0 else 0.0,
        }


_store: StateStore | None = None


def state_store() -> StateStore:
    global _store
    if _store is None:
        _store = StateStore(Path(os.getenv("CS_AI_STATE_DIR", "data/ai")) / "state.sqlite3")
    return _store
