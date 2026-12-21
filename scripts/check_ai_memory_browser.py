"""Markdown memory browser: ownership, path safety and atomic file writes."""
from pathlib import Path
import tempfile
import unittest
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ai_runtime.store import StateStore
from ai_runtime.runner import scope_key
from ai_runtime import memory_browser


class Checks(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.store = StateStore(self.root / 'state.sqlite3')
        self.group = scope_key('qq', '1', '10')
        self.own = scope_key('web', '1', '10')
        self.other = scope_key('web', '1', '11')
        for scope, uid in [(self.own, '10'), (self.other, '11')]:
            self.store.register_run(scope, scope, '1', uid, 'web', 'private question')
        for scope in [self.group, self.own, self.other]:
            notes = self.root / 'scopes' / scope / 'notes'
            notes.mkdir(parents=True)
            (notes / 'INDEX.md').write_text('# 总索引\n\n- members.md：群友称呼\n', encoding='utf-8')
            (notes / 'members.md').write_text('# 群友称呼\n\n- 小茶 = QQ 12345\n', encoding='utf-8')

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def test_scope_isolation_and_ownership(self):
        self.assertEqual({item['id'] for item in memory_browser.scopes(self.store, '1', '10')['scopes']},
                         {self.group, self.own})
        for scope in [self.other, scope_key('qq', '2', '10'), '../' * 21 + 'x']:
            with self.assertRaises(PermissionError):
                memory_browser.list_notes(self.store, '1', '10', scope, root=self.root)
            with self.assertRaises(PermissionError):
                memory_browser.read_note(self.store, '1', '10', scope, 'INDEX.md', root=self.root)
        with self.assertRaises(ValueError):
            memory_browser.scopes(self.store, '', '10')
        page = memory_browser.list_notes(self.store, '1', '10', self.own, root=self.root)
        self.assertEqual([item['name'] for item in page['files']], ['INDEX.md', 'members.md'])
        self.assertEqual(page['totalBytes'], sum(item['bytes'] for item in page['files']))

    def test_query_preview_and_no_mutation(self):
        before = (self.root / 'scopes' / self.group / 'notes' / 'members.md').read_bytes()
        page = memory_browser.list_notes(self.store, '1', '10', self.group, query='小茶', root=self.root)
        self.assertEqual(page['total'], 1)
        self.assertIn('小茶', page['files'][0]['preview'])
        self.assertEqual((self.root / 'scopes' / self.group / 'notes' / 'members.md').read_bytes(), before)
        self.assertFalse((self.root / 'scopes' / self.group / 'memory').exists())

    def test_write_read_delete_and_limits(self):
        saved = memory_browser.save_note(
            self.store, '1', '10', self.own, 'topics.md', '# 专题\n\n- 内容\n', root=self.root)
        self.assertEqual(saved['title'], '专题')
        self.assertEqual(memory_browser.read_note(
            self.store, '1', '10', self.own, 'topics.md', root=self.root)['content'], '# 专题\n\n- 内容\n')
        memory_browser.delete_note(self.store, '1', '10', self.own, 'topics.md', root=self.root)
        with self.assertRaises(FileNotFoundError):
            memory_browser.read_note(self.store, '1', '10', self.own, 'topics.md', root=self.root)
        with self.assertRaises(ValueError):
            memory_browser.save_note(self.store, '1', '10', self.own, '../escape.md', 'x', root=self.root)
        with self.assertRaises(ValueError):
            memory_browser.save_note(self.store, '1', '10', self.own, 'CON.md', 'x', root=self.root)
        with self.assertRaises(ValueError):
            memory_browser.save_note(self.store, '1', '10', self.own, 'big.md', 'x' * 65537, root=self.root)

    def test_missing_and_symlink(self):
        with self.assertRaises(FileNotFoundError):
            memory_browser.read_note(self.store, '1', '10', self.group, 'missing.md', root=self.root)
        target = self.root / 'scopes' / self.group / 'notes' / 'members.md'
        target.unlink()
        try:
            target.symlink_to(self.root / 'scopes' / self.own / 'notes' / 'members.md')
        except (OSError, NotImplementedError):
            self.skipTest('symlinks unavailable')
        with self.assertRaises(memory_browser.MemoryUnavailable):
            memory_browser.read_note(self.store, '1', '10', self.group, 'members.md', root=self.root)


if __name__ == '__main__':
    unittest.main()
