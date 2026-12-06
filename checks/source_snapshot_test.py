"""Git HEAD source export: coverage, exclusions, fail-closed paths and cleanup.

Every fixture repository is created in a temporary directory; no bot, network,
database or production checkout is touched.
"""
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from ai_runtime import source as source_module
from ai_runtime.source import MAX_FILE_BYTES, reviewed_files, source_snapshot


def git(repo, *args, check=True, input_bytes=None):
    return subprocess.run(['git', '-C', str(repo), *args], input=input_bytes,
                          capture_output=True, check=check)


def commit(repo, message='fixture'):
    git(repo, 'add', '-A')
    git(repo, '-c', 'user.name=fixture', '-c', 'user.email=fixture@invalid',
        '-c', 'commit.gpgsign=false', 'commit', '-q', '--allow-empty', '-m', message)


def snapshot_files(repo):
    with source_snapshot(repo) as view:
        return {Path(path).relative_to(view.root).as_posix(): Path(path).read_bytes()
                for path in view.files}


class FixtureRepoTest(unittest.TestCase):
    def setUp(self):
        self._temporary = tempfile.TemporaryDirectory(prefix='csbot-source-fixture-')
        self.repo = Path(self._temporary.name) / 'repo'
        self.repo.mkdir()
        git(self.repo, 'init', '-q')
        (self.repo / 'plugins' / 'major_hw').mkdir(parents=True)
        (self.repo / 'plugins' / 'major_hw' / 'simulate.py').write_text(
            'def simulate():\n    return 1\n', encoding='utf-8')
        (self.repo / 'plugins' / 'major_hw' / 'gen_win_matrix.py').write_text(
            'class Matrix:\n    def build(self):\n        return []\n', encoding='utf-8')
        (self.repo / 'README.md').write_text('# fixture\n', encoding='utf-8')
        commit(self.repo)

    def tearDown(self):
        self._temporary.cleanup()

    def test_whole_repository_is_exported_with_symbol_index(self):
        with source_snapshot(self.repo) as view:
            root = view.root
            self.assertTrue((root / 'plugins/major_hw/simulate.py').is_file())
            self.assertTrue((root / 'plugins/major_hw/gen_win_matrix.py').is_file())
            self.assertIn('Git HEAD 全仓只读导出', view.guide)
            index = (root / 'plugins/major_hw/INDEX.md').read_text(encoding='utf-8')
            self.assertIn('`simulate` 1–2', index)
            self.assertIn('`Matrix.build` 2–3', index)
            self.assertIn('git-head', (root / 'VERSION.json').read_text(encoding='utf-8'))
            self.assertEqual((root / 'README.md').stat().st_mode & 0o222, 0)
            self.assertNotEqual((root / 'README.md').stat().st_mode & 0o444, 0)
            snapshot_root = root
        self.assertFalse(snapshot_root.exists())

    def test_untracked_dirty_binary_environment_and_links_never_ship(self):
        (self.repo / '.env.prod').write_text('SECRET=not-for-the-model\n', encoding='utf-8')
        (self.repo / '.env.prod.example').write_text('TOKEN=placeholder\n', encoding='utf-8')
        (self.repo / 'deploy').mkdir()
        (self.repo / 'deploy' / 'gcp-direct.env').write_text('CSBOT_DIRECT_EGRESS=1\n', encoding='utf-8')
        (self.repo / 'data').mkdir()
        (self.repo / 'data' / 'state.sqlite3').write_bytes(b'\x00binary')
        (self.repo / 'assets').mkdir()
        (self.repo / 'assets' / 'gsm.mp3').write_bytes(b'\x00\x01audio')
        (self.repo / 'assets' / 'merged.ttf').write_bytes(b'\x00\x01font')
        (self.repo / 'tracked_dirty.py').write_text('VALUE = 1\n', encoding='utf-8')
        commit(self.repo, 'tracked fixtures')
        # Post-commit local state: untracked secret, dirty edit, untracked binary.
        (self.repo / 'untracked.py').write_text('VALUE = 2\n', encoding='utf-8')
        (self.repo / 'tracked_dirty.py').write_text('VALUE = 999  # local only\n', encoding='utf-8')
        (self.repo / 'local.bin').write_bytes(b'\x00untracked')

        files = reviewed_files(self.repo)
        self.assertIn('tracked_dirty.py', files)
        self.assertEqual(files['tracked_dirty.py'], b'VALUE = 1\n')
        for absent in ('untracked.py', 'local.bin', '.env.prod', '.env.prod.example',
                       'deploy/gcp-direct.env', 'data/state.sqlite3',
                       'assets/gsm.mp3', 'assets/merged.ttf'):
            self.assertNotIn(absent, files, absent)
        exported = snapshot_files(self.repo)
        self.assertFalse(any(name.startswith('.git/') for name in exported))
        self.assertFalse(any(b'\x00' in data for data in exported.values()))

    def test_symlink_and_submodule_modes_are_skipped(self):
        blob = git(self.repo, 'hash-object', '-w', '--stdin',
                   input_bytes=b'# link target\n').stdout.decode().strip()
        # --cacheinfo records the tree modes directly, so this also runs on
        # Windows where creating a real symlink needs extra privileges.
        try:
            git(self.repo, 'update-index', '--add', '--cacheinfo', f'120000,{blob},link.py')
            git(self.repo, 'update-index', '--add', '--cacheinfo',
                f'160000,{("1" * 40)},vendor/mod')
        except subprocess.CalledProcessError as exc:  # pragma: no cover - platform limit
            self.skipTest(f'git update-index cacheinfo unavailable: {exc.returncode}')
        # Commit the index as staged: `git add -A` would drop entries that have
        # no worktree file, which is exactly what a symlink/gitlink entry is.
        git(self.repo, '-c', 'user.name=fixture', '-c', 'user.email=fixture@invalid',
            '-c', 'commit.gpgsign=false', 'commit', '-q', '-m', 'link and submodule')
        entries = git(self.repo, 'ls-tree', '-r', 'HEAD').stdout.decode()
        self.assertIn('120000', entries)
        self.assertIn('160000', entries)
        files = reviewed_files(self.repo)
        self.assertNotIn('link.py', files)
        self.assertNotIn('vendor/mod', files)
        self.assertIn('README.md', files)

    def test_non_git_directory_and_broken_head_fail_closed(self):
        plain = Path(self._temporary.name) / 'plain'
        plain.mkdir()
        (plain / 'a.py').write_text('x = 1\n', encoding='utf-8')
        with self.assertRaisesRegex(ValueError, 'HEAD source is unavailable'):
            reviewed_files(plain)
        broken = Path(self._temporary.name) / 'broken'
        broken.mkdir()
        git(broken, 'init', '-q')
        (broken / '.git' / 'HEAD').write_text('this is not a ref\n', encoding='utf-8')
        with self.assertRaisesRegex(ValueError, 'HEAD source is unavailable'):
            reviewed_files(broken)

    def test_oversized_file_is_skipped_and_total_budget_fails_closed(self):
        (self.repo / 'huge.txt').write_bytes(b'a' * (MAX_FILE_BYTES + 1))
        commit(self.repo, 'oversized')
        files = reviewed_files(self.repo)
        self.assertNotIn('huge.txt', files)
        original = source_module.MAX_TOTAL_BYTES
        source_module.MAX_TOTAL_BYTES = 8
        source_module._CACHE.clear()  # the per-commit cache would hide the budget check
        try:
            with self.assertRaisesRegex(ValueError, 'total size budget'):
                reviewed_files(self.repo)
        finally:
            source_module.MAX_TOTAL_BYTES = original

    def test_materialisation_is_cheap_and_independent_of_the_cache(self):
        first = time.perf_counter()
        snapshot_files(self.repo)
        cold = (time.perf_counter() - first) * 1000
        second = time.perf_counter()
        exported = snapshot_files(self.repo)
        warm = (time.perf_counter() - second) * 1000
        self.assertIn('README.md', exported)
        self.assertLess(warm, 3000, f'cold={cold:.0f}ms warm={warm:.0f}ms')
        (self.repo / 'README.md').write_text('# dirty working tree\n', encoding='utf-8')
        exported = snapshot_files(self.repo)
        self.assertEqual(exported['README.md'], b'# fixture\n')
        print(f'fixture snapshot cold {cold:.1f} ms, warm {warm:.1f} ms')


if __name__ == '__main__':
    unittest.main()
