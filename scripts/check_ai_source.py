"""Source publication boundaries: no bot/network/database required.

The assistant reads a read-only export of every tracked text file committed in
``git HEAD``. These checks prove the export equals the committed blobs (not the
working tree), covers the whole repository, skips what must never be published,
and fails closed when ``HEAD`` cannot be read.
"""
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ai_runtime.source import REPO, reviewed_files, snapshot_info, source_snapshot


def _git(repo, *args):
    return subprocess.run(['git', '-C', str(repo), *args], capture_output=True, check=True)


def _tracked(repo):
    raw = _git(repo, 'ls-tree', '-r', '-z', '--full-tree', '--name-only', 'HEAD').stdout
    return {name.decode('utf-8', 'replace') for name in raw.split(b'\0') if name}


class Checks(unittest.TestCase):
    def test_head_snapshot_matches_git_and_cleans_up(self):
        info = snapshot_info()
        head = _git(REPO, 'rev-parse', 'HEAD').stdout.decode().strip()
        self.assertEqual(info['commit'], head)
        self.assertEqual(info['source'], 'git-head')
        self.assertGreaterEqual(info['files'], 250)

        tracked = _tracked(REPO)
        with source_snapshot() as view:
            root = view.root
            self.assertIn('Git HEAD 全仓只读导出', view.guide)
            published = {path.relative_to(root).as_posix() for path in map(Path, view.files)}
            generated = {'SOURCE.md', 'VERSION.json'}
            sources = {name for name in published
                       if name not in generated and not name.endswith('INDEX.md')}
            # Only tracked HEAD paths ship, and every tracked .py is present.
            self.assertLessEqual(sources, tracked)
            expected_py = {name for name in tracked if name.endswith('.py')}
            self.assertEqual({name for name in published if name.endswith('.py')}, expected_py)
            for name in ('plugins/major_hw/simulate.py', 'plugins/major_hw/gen_win_matrix.py',
                         'plugins/hltv_watcher/logic.py', 'plugins/birthday/__init__.py',
                         'ai_runtime/source.py', 'bot.py'):
                self.assertTrue((root/name).is_file(), name)
            # The bytes come from the commit, never from the working tree.
            for name in ('bot.py', 'plugins/major_hw/simulate.py', 'plugins/fudu/__init__.py',
                         'assets/edge/homepage.conf', 'ai_runtime/source.py'):
                self.assertEqual((root/name).read_bytes(),
                                 _git(REPO, 'show', f'HEAD:{name}').stdout, name)
            self.assertIn('calc_roll_point', (root/'plugins/fudu/INDEX.md').read_text(encoding='utf-8'))
            self.assertIn('simulate', (root/'plugins/major_hw/INDEX.md').read_text(encoding='utf-8'))
            self.assertFalse((root/'.git').exists())
            self.assertFalse((root/'.env.prod').exists())
            self.assertFalse((root/'.env.prod.example').exists())
            self.assertFalse((root/'deploy/gcp-direct.env').exists())
            self.assertFalse((root/'data').exists())
            self.assertFalse((root/'uv.lock').exists())
            self.assertFalse((root/'assets/merged.ttf').exists())
            self.assertFalse((root/'assets/gsm.mp3').exists())
            self.assertEqual((root/'plugins/fudu/__init__.py').stat().st_mode & 0o222, 0)
            self.assertEqual((root/'SOURCE.md').stat().st_mode & 0o222, 0)
        self.assertFalse(root.exists())

    def test_export_cost_is_bounded(self):
        started = time.perf_counter()
        files = reviewed_files()
        first = time.perf_counter() - started
        started = time.perf_counter()
        with source_snapshot() as view:
            materialised = time.perf_counter() - started
            self.assertGreater(len(view.files), len(files))
            self.assertEqual(len(files), snapshot_info()['files'])
        # Warm cache: no git walk and no AST pass, only the disposable copy.
        self.assertLess(materialised, 2.0, f'cold={first:.3f}s warm={materialised:.3f}s')
        print(f'snapshot: {len(files)} files, {snapshot_info()["bytes"]} bytes, '
              f'cold build {first*1000:.0f} ms, warm materialise {materialised*1000:.0f} ms')

    def test_non_git_or_unborn_head_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            plain = Path(tmp)/'plain'
            plain.mkdir()
            (plain/'a.py').write_text('x = 1\n')
            with self.assertRaisesRegex(ValueError, 'HEAD source is unavailable'):
                reviewed_files(plain)
            repo = Path(tmp)/'repo'
            repo.mkdir()
            _git(repo, 'init', '-q')
            with self.assertRaisesRegex(ValueError, 'HEAD source is unavailable'):
                reviewed_files(repo)
            # A committed repository is readable again: the guard is about HEAD,
            # not about refusing every temporary checkout.
            (repo/'a.py').write_text('x = 1\n')
            _git(repo, 'add', 'a.py')
            _git(repo, '-c', 'user.name=fixture', '-c', 'user.email=fixture@invalid',
                 'commit', '-q', '-m', 'fixture')
            self.assertEqual(set(reviewed_files(repo)), {'a.py'})


if __name__ == '__main__': unittest.main()
