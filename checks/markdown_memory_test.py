"""Markdown long-term memory: JS tools, Python browser, migration, API and prompts."""
from __future__ import annotations

import ast
import asyncio
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout, nullcontext, ExitStack
from types import SimpleNamespace
from unittest.mock import patch

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from ai_runtime import memory_browser  # noqa: E402
from ai_runtime import store as store_module  # noqa: E402
from ai_runtime.runner import scope_key  # noqa: E402
from ai_runtime.store import StateStore  # noqa: E402
from ai_runtime import persona  # noqa: E402

_birthday_spec = importlib.util.spec_from_file_location(
    'birthday_logic_for_markdown_test', REPO / 'plugins' / 'birthday' / 'logic.py')
birthday_logic = importlib.util.module_from_spec(_birthday_spec)
sys.modules[_birthday_spec.name] = birthday_logic
_birthday_spec.loader.exec_module(birthday_logic)

MIGRATION_PATH = REPO / 'scripts' / 'migrate_mneme_to_markdown.py'
spec = importlib.util.spec_from_file_location('migrate_mneme_to_markdown', MIGRATION_PATH)
migration = importlib.util.module_from_spec(spec)
spec.loader.exec_module(migration)


def _node_tools_check(root: Path) -> tuple[bool, str]:
    module = REPO / 'ai_runtime' / 'dsh' / 'markdown-memory.mjs'
    script = f"""
import assert from 'node:assert/strict';
import fs from 'node:fs';
import {{join}} from 'node:path';
import {{validateNoteName, loadMemoryContext, registerMarkdownMemoryTools,
        MAX_FILE_BYTES, MAX_TOTAL_BYTES, MAX_FILES}} from {json.dumps(module.as_uri())};
const root = {json.dumps(str(root))};
let checks = 0;
const ok = (value, message) => {{ assert.ok(value, message); checks++; }};
const equal = (a, b, message) => {{ assert.equal(a, b, message); checks++; }};
const makeTools = (notesDir, readOnly) => {{
  const tools = new Map();
  const ctx = {{tools: {{register(def) {{ tools.set(def.name, def); }}}}}};
  registerMarkdownMemoryTools(ctx, () => ({{notesDir, readOnly}}));
  return tools;
}};
const call = (tools, name, args = {{}}) => tools.get(name).execute(args, {{}});
equal(MAX_FILE_BYTES, 65536); equal(MAX_TOTAL_BYTES, 524288); equal(MAX_FILES, 64);
validateNoteName('INDEX.md'); validateNoteName('群友 称呼-1.md'); checks++;
for (const bad of ['', '../x.md', 'sub/x.md', 'CON.md', 'nul.md', '.hidden.md', 'a/b.md', 'x'.repeat(80)+'.md']) {{
  assert.throws(() => validateNoteName(bad), bad); checks++;
}}
const empty = join(root, 'empty'); fs.mkdirSync(empty);
ok(loadMemoryContext(empty).includes('当前记忆笔记为空'), 'empty hint');
const tools = makeTools(join(root, 'notes'), false);
const writeIndex = await call(tools, 'memory_write', {{path:'INDEX.md', content:'# 总索引\\n\\n- members.md：群友称呼\\n'}});
equal(writeIndex.ok, true); equal(writeIndex.created, true);
const writeMembers = await call(tools, 'memory_write', {{path:'members.md', content:'# 群友称呼\\n\\n- Alice = QQ 12345\\n- Alice 的朋友\\n'}});
equal(writeMembers.ok, true);
let listed = await call(tools, 'memory_list');
equal(listed.total_files, 2); equal(listed.files[0].name, 'INDEX.md'); equal(listed.files[0].first_heading, '总索引');
let read = await call(tools, 'memory_read', {{path:'members.md', offset:1, limit:2}});
equal(read.total_lines, 4); equal(read.truncated, true); ok(read.content.startsWith('# 群友称呼'));
let found = await call(tools, 'memory_search', {{query:'alice'}});
equal(found.total, 2);
let edited = await call(tools, 'memory_edit', {{path:'members.md', old_text:'Alice = QQ 12345', new_text:'Alicia = QQ 12345'}});
equal(edited.replacements, 1);
const dup = await call(tools, 'memory_write', {{path:'dup.md', content:'重复 重复\\n'}});
equal(dup.ok, true);
await assert.rejects(() => call(tools, 'memory_edit', {{path:'dup.md', old_text:'重复', new_text:'新'}}));
const all = await call(tools, 'memory_edit', {{path:'dup.md', old_text:'重复', new_text:'新', replace_all:true}});
equal(all.replacements, 2);
let removed = await call(tools, 'memory_delete', {{path:'dup.md'}});
equal(removed.deleted, true);
removed = await call(tools, 'memory_delete', {{path:'dup.md'}});
equal(removed.deleted, false);
const context = loadMemoryContext(join(root, 'notes'));
ok(context.includes('文件清单') && context.includes('INDEX.md') && context.includes('总索引'));
equal(loadMemoryContext(join(root, 'notes')), context);
ok(loadMemoryContext(join(root, 'notes'), 80).includes("memory_read('INDEX.md')"));
const readOnly = makeTools(join(root, 'notes'), true);
ok((await call(readOnly, 'memory_write', {{path:'x.md', content:'x'}})).ok === false);
ok((await call(readOnly, 'memory_delete', {{path:'members.md'}})).deleted !== true);
ok((await call(readOnly, 'memory_list')).total_files >= 2);
const caps = join(root, 'caps'); fs.mkdirSync(caps);
const capTools = makeTools(caps, false);
await assert.rejects(() => call(capTools, 'memory_write', {{path:'big.md', content:'x'.repeat(65537)}}));
for (let i=0; i<64; i++) await call(capTools, 'memory_write', {{path:`f${{i}}.md`, content:'x'}});
await assert.rejects(() => call(capTools, 'memory_write', {{path:'f64.md', content:'x'}}));
const totalDir = join(root, 'total'); fs.mkdirSync(totalDir);
const totalTools = makeTools(totalDir, false);
for (let i=0; i<8; i++) await call(totalTools, 'memory_write', {{path:`t${{i}}.md`, content:'x'.repeat(60000)}});
await assert.rejects(() => call(totalTools, 'memory_write', {{path:'t8.md', content:'x'.repeat(60000)}}));
equal(fs.readdirSync(join(root, 'notes')).filter(n => n.startsWith('.tmp-')).length, 0);
const fresh = makeTools(join(root, 'fresh-notes'), false);
ok((await call(fresh, 'memory_write', {{path:'INDEX.md', content:'# 新\\n'}})).ok);
try {{
  fs.writeFileSync(join(root, 'secret.md'), 'secret');
  fs.symlinkSync(join(root, 'secret.md'), join(caps, 'link.md'), 'file');
  await assert.rejects(() => call(capTools, 'memory_read', {{path:'link.md'}}));
}} catch (error) {{
  if (!['EPERM', 'EACCES', 'ENOTSUP', 'EINVAL'].includes(error.code)) throw error;
}}
try {{
  const realDir = join(root, 'junction-real'); fs.mkdirSync(realDir);
  const linkDir = join(root, 'junction-link');
  fs.symlinkSync(realDir, linkDir, 'junction');
  await assert.rejects(() => call(makeTools(linkDir, true), 'memory_list'));
}} catch (error) {{
  if (!['EPERM', 'EACCES', 'ENOTSUP', 'EINVAL'].includes(error.code)) throw error;
}}
console.log(JSON.stringify({{ok:true, checks}}));
"""
    script_path = root / 'markdown-memory-check.mjs'
    script_path.write_text(script, encoding='utf-8')
    result = subprocess.run(['node', str(script_path)], capture_output=True, text=True,
                            timeout=120, encoding='utf-8', errors='replace')
    if result.returncode != 0:
        return False, result.stderr[-4000:] or result.stdout[-4000:]
    return True, result.stdout.strip()


class NodeMarkdownMemoryTests(unittest.TestCase):
    def test_all_six_tools_limits_and_path_safety(self):
        with tempfile.TemporaryDirectory(prefix='csbot-markdown-js-') as tmp:
            ok, detail = _node_tools_check(Path(tmp))
            self.assertTrue(ok, detail)


def _create_mneme_db(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path)
    try:
        connection.execute("""CREATE TABLE memories (
            id TEXT PRIMARY KEY, type TEXT, title TEXT, content TEXT, tags TEXT,
            source TEXT, importance INTEGER, archived INTEGER, created_at TEXT,
            updated_at TEXT, forgotten INTEGER)""")
        for row in rows:
            connection.execute(
                "INSERT INTO memories(id,type,title,content,tags,source,importance,archived,"
                "created_at,updated_at,forgotten) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (row['id'], row.get('type', 'project'), row['title'], row['content'], '[]',
                 row.get('source', ''), 3, row.get('archived', 0),
                 row.get('created_at', '2026-01-01T00:00:00Z'),
                 row.get('updated_at', '2026-01-01T00:00:00Z'), row.get('forgotten', 0)))
        connection.commit()
    finally:
        connection.close()


class PythonMemoryBrowserTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='csbot-md-browser-')
        self.root = Path(self.tmp.name)
        self.store = StateStore(self.root / 'state.sqlite3')
        self.group = scope_key('qq', '1', '10')
        self.own = scope_key('web', '1', '10')
        self.other = scope_key('web', '1', '11')
        for scope, uid in ((self.own, '10'), (self.other, '11')):
            self.store.register_run(scope, scope, '1', uid, 'web', 'private question')
        for scope in (self.group, self.own, self.other):
            notes = self.root / 'scopes' / scope / 'notes'
            notes.mkdir(parents=True)
            (notes / 'INDEX.md').write_text('# 索引\n\n- members.md\n', encoding='utf-8')

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def test_scopes_list_read_save_delete_and_permissions(self):
        self.assertEqual({item['id'] for item in memory_browser.scopes(self.store, '1', '10')['scopes']},
                         {self.group, self.own})
        for scope in (self.other, scope_key('qq', '2', '10')):
            with self.assertRaises(PermissionError):
                memory_browser.list_notes(self.store, '1', '10', scope, root=self.root)
            with self.assertRaises(PermissionError):
                memory_browser.save_note(self.store, '1', '10', scope, 'x.md', 'x', root=self.root)
        page = memory_browser.list_notes(self.store, '1', '10', self.own, root=self.root)
        self.assertEqual([item['name'] for item in page['files']], ['INDEX.md'])
        self.assertEqual(memory_browser.read_note(
            self.store, '1', '10', self.own, 'INDEX.md', root=self.root)['title'], '索引')
        saved = memory_browser.save_note(
            self.store, '1', '10', self.own, 'topics.md', '# 专题\n\n内容\n', root=self.root)
        self.assertEqual(saved['title'], '专题')
        self.assertEqual(memory_browser.delete_note(
            self.store, '1', '10', self.own, 'topics.md', root=self.root),
            {'ok': True, 'name': 'topics.md'})
        with self.assertRaises(FileNotFoundError):
            memory_browser.delete_note(self.store, '1', '10', self.own, 'topics.md', root=self.root)

    def test_notes_directory_symlink_or_junction_is_rejected(self):
        notes = self.root / 'scopes' / self.group / 'notes'
        real = notes.with_name('notes-real')
        notes.rename(real)
        try:
            if os.name == 'nt':
                subprocess.run(['cmd', '/c', 'mklink', '/J', str(notes), str(real)],
                               check=True, capture_output=True)
            else:
                notes.symlink_to(real, target_is_directory=True)
        except (OSError, subprocess.CalledProcessError):
            self.skipTest('directory symlinks/junctions unavailable')
        with self.assertRaises(memory_browser.MemoryUnavailable):
            memory_browser.list_notes(self.store, '1', '10', self.group, root=self.root)
        with self.assertRaises(memory_browser.MemoryUnavailable):
            memory_browser.save_note(self.store, '1', '10', self.group, 'x.md', 'x', root=self.root)

    def test_capacity_and_path_safety(self):
        with self.assertRaises(ValueError):
            memory_browser.save_note(self.store, '1', '10', self.own, 'big.md', 'x' * 65537, root=self.root)
        for name in ('../escape.md', 'sub/x.md', 'CON.md', 'nul.md', '.hidden.md', 'a' * 90 + '.md'):
            with self.assertRaises(ValueError):
                memory_browser.save_note(self.store, '1', '10', self.own, name, 'x', root=self.root)
        for i in range(63):
            memory_browser.save_note(self.store, '1', '10', self.own, f'f{i}.md', 'x', root=self.root)
        with self.assertRaises(ValueError):
            memory_browser.save_note(self.store, '1', '10', self.own, 'f64.md', 'x', root=self.root)
        with self.assertRaises(ValueError):
            memory_browser.save_note(self.store, '1', '10', self.own, 'big-total.md', 'x' * 60000, root=self.root)


class MigrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='csbot-md-migration-')
        self.state = Path(self.tmp.name)
        self.group_scope = scope_key('qq', '832126798', '')
        self.personal_scope = scope_key('web', '832126798', '42', 'default')
        self.group_db = self.state / 'scopes' / self.group_scope / 'memory' / 'memory.db'
        self.personal_db = self.state / 'scopes' / self.personal_scope / 'memory' / 'memory.db'
        legacy_text = 'QQ 12345 => 小茶\n黑话 茶茶 = 小茶\n'
        big_text = '甲' * 70000 + 'ENDMARK'
        _create_mneme_db(self.group_db, [
            {'id': 'legacy', 'title': '旧群记忆迁移 1', 'content': legacy_text,
             'source': 'legacy-ai-mem-explicit', 'type': 'history'},
            {'id': 'alias', 'title': '称呼', 'source': '',
             'content': json.dumps({'schema': 'csbot-memory-v1', 'tier': 'foundation',
                                    'category': 'alias', 'text': '小茶是QQ12345'}, ensure_ascii=False)},
            {'id': 'glossary', 'title': '黑话', 'source': '',
             'content': json.dumps({'schema': 'csbot-memory-v1', 'tier': 'foundation',
                                    'category': 'glossary', 'text': 'ghs = 干好事'}, ensure_ascii=False)},
            {'id': 'topic', 'title': '开黑约定', 'source': '',
             'content': json.dumps({'schema': 'csbot-memory-v1', 'tier': 'topic',
                                    'text': '周末晚上八点开黑'}, ensure_ascii=False)},
            {'id': 'episode', 'title': '大型经历', 'source': '',
             'content': json.dumps({'schema': 'csbot-memory-v1', 'tier': 'episode',
                                    'text': big_text}, ensure_ascii=False),
             'updated_at': '2026-02-01T00:00:00Z'},
            {'id': 'old', 'title': '旧资料', 'content': '旧资料正文', 'source': '',
             'type': 'history', 'updated_at': '2025-01-01T00:00:00Z'},
            {'id': 'archived', 'title': '已归档', 'content': '归档正文', 'source': '',
             'archived': 1},
            {'id': 'forgotten', 'title': '秘密', 'content': '不应出现', 'source': '',
             'forgotten': 1},
        ])
        _create_mneme_db(self.personal_db, [
            {'id': 'p1', 'title': '个人一', 'content': '个人正文一', 'source': ''},
            {'id': 'p2', 'title': '个人二', 'content': '个人正文二', 'source': ''},
            {'id': 'pf', 'title': '个人秘密', 'content': '个人遗忘', 'source': '', 'forgotten': 1},
        ])
        self.group_before = hashlib.sha256(self.group_db.read_bytes()).hexdigest()
        self.personal_before = hashlib.sha256(self.personal_db.read_bytes()).hexdigest()

    def tearDown(self):
        self.tmp.cleanup()

    def _run(self, argv):
        output = io.StringIO()
        with redirect_stdout(output):
            code = migration.main(['--state-dir', str(self.state), *argv])
        return code, output.getvalue()

    def test_dry_run_is_default_and_writes_nothing(self):
        code, output = self._run([])
        self.assertEqual(code, 0)
        payload = json.loads(output)
        self.assertTrue(payload['dry_run'])
        self.assertFalse((self.state / 'scopes' / self.group_scope / 'notes').exists())
        self.assertEqual(hashlib.sha256(self.group_db.read_bytes()).hexdigest(), self.group_before)

    def test_apply_splits_losslessly_and_is_idempotent(self):
        backup = self.state / 'backup-1'
        code, output = self._run(['--apply', '--backup-dir', str(backup)])
        self.assertEqual(code, 0, output)
        payload = json.loads(output)
        self.assertEqual(payload['backup']['integrity'], 'ok')
        self.assertTrue(any(item['name'] == 'state.sqlite3' for item in payload['backup']['files']) is False)
        self.assertTrue((backup / ('0-' + migration.scope_prefix(self.group_scope) + '-memory.db')).is_file()
                        or any(f.name.endswith('-memory.db') for f in backup.iterdir()))
        group_notes = self.state / 'scopes' / self.group_scope / 'notes'
        personal_notes = self.state / 'scopes' / self.personal_scope / 'notes'
        names = sorted(path.name for path in group_notes.iterdir())
        self.assertIn('INDEX.md', names)
        self.assertIn('members.md', names)
        self.assertIn('glossary.md', names)
        self.assertIn('topics.md', names)
        archives = [name for name in names if name.startswith('archive-legacy')]
        self.assertTrue(archives)
        for path in group_notes.iterdir():
            self.assertLessEqual(path.stat().st_size, 65536)
        archive_text = ''.join((group_notes / name).read_text(encoding='utf-8') for name in archives)
        self.assertIn('ENDMARK', archive_text)
        self.assertIn('旧资料正文', archive_text)
        self.assertIn('归档正文', archive_text)
        self.assertNotIn('不应出现', archive_text)
        self.assertIn('小茶', (group_notes / 'members.md').read_text(encoding='utf-8'))
        self.assertIn('茶茶', (group_notes / 'glossary.md').read_text(encoding='utf-8'))
        self.assertIn('周末晚上八点开黑', (group_notes / 'topics.md').read_text(encoding='utf-8'))
        self.assertIn('archive-legacy', (group_notes / 'INDEX.md').read_text(encoding='utf-8'))
        personal_archive = ''.join(path.read_text(encoding='utf-8') for path in personal_notes.iterdir()
                                   if path.name.startswith('archive-legacy'))
        self.assertIn('个人正文一', personal_archive)
        self.assertIn('个人正文二', personal_archive)
        self.assertNotIn('个人遗忘', personal_archive)
        self.assertTrue((personal_notes / 'INDEX.md').is_file())
        self.assertEqual(hashlib.sha256(self.group_db.read_bytes()).hexdigest(), self.group_before)
        self.assertEqual(hashlib.sha256(self.personal_db.read_bytes()).hexdigest(), self.personal_before)

        snapshot = {path.name: path.read_bytes() for path in group_notes.iterdir()}
        code, second = self._run(['--apply', '--backup-dir', str(self.state / 'backup-2')])
        self.assertEqual(code, 0, second)
        second_payload = json.loads(second)
        group_plan = next(item for item in second_payload['scopes']
                          if item['scope'] == self.group_scope)
        self.assertTrue(group_plan['skipped_existing'])
        self.assertEqual({path.name: path.read_bytes() for path in group_notes.iterdir()}, snapshot)

        (group_notes / 'members.md').write_text('被改坏', encoding='utf-8')
        code, forced = self._run(['--apply', '--backup-dir', str(self.state / 'backup-3'), '--force'])
        self.assertEqual(code, 0, forced)
        self.assertIn('小茶', (group_notes / 'members.md').read_text(encoding='utf-8'))


class PersonaAndBirthdayTests(unittest.TestCase):
    def test_markdown_memory_guidance_in_both_personas(self):
        for name in ('fish', 'dragon'):
            prompt = persona.build_system_prompt(name)
            self.assertIn('Markdown 笔记保存在当前会话', prompt)
            self.assertIn('memory_read', prompt)
            self.assertIn('memory_write', prompt)
            self.assertIn('INDEX.md', prompt)
            self.assertNotIn('Mneme', prompt)
        self.assertNotIn('foundation基础知识', persona.CORE_RULES_PROMPT)

    def test_birthday_prompt_reads_index_first(self):
        from datetime import date
        prompt = birthday_logic.build_birthday_prompt(
            group_id='1', user_id='10', display_name='小茶', nickname='茶茶', card='茶茶',
            target_date=date(2026, 12, 25), source='profile')
        self.assertIn('先看上下文里的 INDEX.md', prompt)
        self.assertIn('memory_read', prompt)
        self.assertIn('memory_search', prompt)


def _load_memory_api():
    """Compile only the memory route functions from the real plugin source."""
    from fastapi import HTTPException
    from pydantic import BaseModel, Field
    import uuid as uuid_module

    source = (REPO / 'plugins' / 'cs_server' / '__init__.py').read_text(encoding='utf-8')
    tree = ast.parse(source)
    wanted_classes = {'AIMemoryQuery', 'AIMemoryDetailQuery', 'AIMemorySaveBody',
                      'AIMemoryDeleteBody', 'AIMemoryLearnBody'}
    wanted_functions = {'_ai_memory_identity', '_memory_http_error', '_is_group_memory_scope',
                        '_memory_extra_context', '_run_memory_ai_learn', 'is_admin_user',
                        'ai_memory_scopes', 'ai_memory_list', 'ai_memory_detail',
                        'ai_memory_save', 'ai_memory_delete', 'ai_memory_learn'}
    nodes = []
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name in wanted_classes:
            nodes.append(node)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in wanted_functions:
            node.decorator_list = []
            nodes.append(node)

    captured = []
    class AsyncioProxy:
        Lock = asyncio.Lock
        to_thread = staticmethod(asyncio.to_thread)
        @staticmethod
        def create_task(coro):
            captured.append(coro)
            return None

    class AIAskResponse:
        def __init__(self, chatId):
            self.chatId = chatId

    class FakeDB:
        async def insert_chat_record(self, *args, **kwargs):
            return None

    superusers: set[str] = set()
    class FakeDriver:
        config = SimpleNamespace(superusers=superusers)
    def get_driver():
        return FakeDriver()

    namespace = {
        'HTTPException': HTTPException, 'BaseModel': BaseModel, 'Field': Field,
        'AuthSession': object, 'Depends': lambda value: value, 'get_current_user': None,
        'AIAskResponse': AIAskResponse, 'uuid': uuid_module, 'asyncio': AsyncioProxy,
        'logger': SimpleNamespace(exception=lambda *a, **k: None), 'db_ai': FakeDB(),
        'ai_ask_main': None, 'get_driver': get_driver,
    }
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(REPO / 'plugins' / 'cs_server' / '__init__.py'), 'exec'), namespace)
    return namespace, captured, superusers


class MemoryApiTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='csbot-md-api-')
        self.root = Path(self.tmp.name)
        self.previous_env = os.environ.get('CS_AI_STATE_DIR')
        self.previous_store = store_module._store
        os.environ['CS_AI_STATE_DIR'] = str(self.root)
        store_module._store = None
        self.store = store_module.state_store()
        self.group_scope = scope_key('qq', '1', '10')
        self.personal_scope = scope_key('web', '1', '10', 'default')
        self.notes = self.root / 'scopes' / self.group_scope / 'notes'
        self.notes.mkdir(parents=True)
        (self.notes / 'INDEX.md').write_text('# 群索引\n\n- members.md\n', encoding='utf-8')
        self.store.register_run(self.personal_scope, self.personal_scope, '1', '10', 'web', 'q')
        self.store.execute("INSERT INTO scopes(id,cursor) VALUES(?,?)", (self.group_scope, 7))
        self.api, self.captured, self.superusers = _load_memory_api()
        self.asked = []
        async def fake_ask(uid, sid, persona, text, chat_id=None, **kwargs):
            self.asked.append({'uid': uid, 'sid': sid, 'text': text, 'chat_id': chat_id, **kwargs})
            return 'done'
        self.api['ai_ask_main'] = fake_ask

    def tearDown(self):
        self.store.close()
        store_module._store = self.previous_store
        if self.previous_env is None:
            os.environ.pop('CS_AI_STATE_DIR', None)
        else:
            os.environ['CS_AI_STATE_DIR'] = self.previous_env
        for coro in self.captured:
            coro.close()
        self.captured.clear()
        self.tmp.cleanup()

    def _info(self, uid='10'):
        return SimpleNamespace(user_id=uid, group_id='1')

    def _learn(self, scope, instruction, user='10', file=''):
        body = self.api['AIMemoryLearnBody'](scope=scope, instruction=instruction, file=file)
        return asyncio.run(self.api['ai_memory_learn'](body, self._info(user)))

    def _run_captured(self):
        self.assertTrue(self.captured)
        coro = self.captured.pop()
        asyncio.run(coro)

    def test_normal_member_cannot_direct_edit_group_notes(self):
        save = self.api['AIMemorySaveBody'](scope=self.group_scope, name='x.md', content='# x\n')
        with self.assertRaises(Exception) as caught:
            asyncio.run(self.api['ai_memory_save'](save, self._info('10')))
        self.assertEqual(getattr(caught.exception, 'status_code', None), 403)
        delete = self.api['AIMemoryDeleteBody'](scope=self.group_scope, name='INDEX.md')
        with self.assertRaises(Exception) as caught:
            asyncio.run(self.api['ai_memory_delete'](delete, self._info('10')))
        self.assertEqual(getattr(caught.exception, 'status_code', None), 403)
        self.superusers.add('99')
        saved = asyncio.run(self.api['ai_memory_save'](save, self._info('99')))
        self.assertEqual(saved['name'], 'x.md')
        removed = asyncio.run(self.api['ai_memory_delete'](
            self.api['AIMemoryDeleteBody'](scope=self.group_scope, name='x.md'), self._info('99')))
        self.assertEqual(removed, {'ok': True, 'name': 'x.md'})
        with self.assertRaises(Exception) as caught:
            asyncio.run(self.api['ai_memory_delete'](
                self.api['AIMemoryDeleteBody'](scope=self.group_scope, name='missing.md'),
                self._info('99')))
        self.assertEqual(getattr(caught.exception, 'status_code', None), 404)

    def test_empty_learn_is_rejected_and_scopes_are_isolated(self):
        with self.assertRaises(Exception) as caught:
            self._learn(self.group_scope, '   ')
        self.assertEqual(getattr(caught.exception, 'status_code', None), 400)
        other_scope = scope_key('web', '1', '11', 'default')
        with self.assertRaises(Exception) as caught:
            self._learn(other_scope, '学习')
        self.assertEqual(getattr(caught.exception, 'status_code', None), 404)
        scopes = self.api['ai_memory_scopes'](self._info('10'))
        group = next(item for item in scopes['scopes'] if item['id'] == self.group_scope)
        personal = next(item for item in scopes['scopes'] if item['id'] == self.personal_scope)
        self.assertFalse(group['canDirectEdit'])
        self.assertTrue(personal['canDirectEdit'])
        self.assertFalse(scopes['isAdmin'])

    def test_member_and_admin_learn_inject_identity_without_advancing_cursor(self):
        for uid, expected in (('10', '否'), ('99', '是')):
            if uid == '99':
                self.superusers.add('99')
            result = self._learn(self.group_scope, '请记住小茶是 QQ 12345', user=uid)
            self.assertTrue(result.chatId)
            row = self.store.get_run(result.chatId)
            self.assertEqual(row['channel'], 'memory')
            self.assertEqual(row['scope'], self.group_scope)
            self.assertEqual(self.store.rows('SELECT cursor FROM scopes WHERE id=?', (self.group_scope,))[0]['cursor'], 7)
            self._run_captured()
            asked = self.asked[-1]
            self.assertEqual(asked['channel'], 'memory')
            self.assertEqual(asked['scope_override'], self.group_scope)
            self.assertIn(f'是否来自管理员（SUPERUSER）：{expected}', asked['extra_context'])
            self.assertIn('本群共享记忆', asked['extra_context'])
            self.assertEqual(asked['text'], '请记住小茶是 QQ 12345')
        self.assertEqual(self.store.rows('SELECT cursor FROM scopes WHERE id=?', (self.group_scope,))[0]['cursor'], 7)

    def test_personal_learn_uses_web_channel_and_keeps_private_scope(self):
        result = self._learn(self.personal_scope, '记住我的偏好', user='10')
        row = self.store.get_run(result.chatId)
        self.assertEqual(row['channel'], 'web')
        self.assertEqual(row['scope'], self.personal_scope)
        self._run_captured()
        asked = self.asked[-1]
        self.assertEqual(asked['channel'], 'web')
        self.assertIn('个人会话记忆', asked['extra_context'])
        self.assertIn('是否来自管理员（SUPERUSER）：否', asked['extra_context'])
        page = self.api['ai_memory_list'](
            self.api['AIMemoryQuery'](scope=self.personal_scope, query=''), self._info('10'))
        self.assertEqual(page['files'], [])
        listed = self.api['ai_memory_list'](
            self.api['AIMemoryQuery'](scope=self.group_scope, query='索引'), self._info('10'))
        self.assertEqual(listed['total'], 1)

    def test_store_visibility_for_memory_and_web_channels(self):
        memory_chat = 'memory-run'
        self.store.register_run(memory_chat, self.group_scope, '1', '10', 'memory', '学习')
        self.assertTrue(self.store.can_read(memory_chat, '1', '99'))
        web_chat = 'web-run'
        self.store.register_run(web_chat, self.personal_scope, '1', '10', 'web', '个人')
        self.assertTrue(self.store.can_read(web_chat, '1', '10'))
        self.assertFalse(self.store.can_read(web_chat, '1', '99'))
        records = self.store.conversations('1', '99')['records']
        self.assertIn(memory_chat, {record['id'] for record in records})
        self.assertNotIn(web_chat, {record['id'] for record in records})


if __name__ == '__main__':
    unittest.main(verbosity=2)
