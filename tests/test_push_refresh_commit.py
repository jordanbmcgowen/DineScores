"""scripts/push_refresh_commit.sh and scripts/merge_json_3way.py: a refresh
run whose data.js (or freshness file) main changed while it ran re-merges
instead of losing its commit (run 48484507907, 2026-12-10, lost the school
and hospital backfill's data.js to three pull requests merged mid-run)."""
import gzip
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPT = os.path.join(ROOT, 'scripts', 'push_refresh_commit.sh')

_spec = importlib.util.spec_from_file_location('merge_json_3way', os.path.join(ROOT, 'scripts', 'merge_json_3way.py'))
m3 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(m3)


class MergeJson3WayTests(unittest.TestCase):
    def test_each_side_keeps_what_only_it_changed(self):
        base = {'groups': {'A': {'latest': '2026-12-01'}, 'B': {'latest': '2026-12-01'}}, 'updated': 't0'}
        main = {'groups': {'A': {'latest': '2026-12-01'}, 'B': {'latest': '2026-12-05'},
                           'New': {'latest': '2026-12-09'}}, 'updated': 't1'}
        run = {'groups': {'A': {'latest': '2026-12-08'}, 'B': {'latest': '2026-12-01'}}, 'updated': 't2'}
        out = m3.merge(base, main, run)
        self.assertEqual(out['groups']['A'], {'latest': '2026-12-08'})     # run's
        self.assertEqual(out['groups']['B'], {'latest': '2026-12-05'})     # main's
        self.assertEqual(out['groups']['New'], {'latest': '2026-12-09'})   # added on main
        self.assertEqual(out['updated'], 't2')                             # both: the run's

    def test_a_key_both_changed_keeps_the_runs_value(self):
        out = m3.merge({'x': {'latest': '1'}}, {'x': {'latest': '2'}}, {'x': {'latest': '3'}})
        self.assertEqual(out, {'x': {'latest': '3'}})

    def test_lists_are_values_not_merged(self):
        out = m3.merge({'l': [1]}, {'l': [1, 2]}, {'l': [1, 3]})
        self.assertEqual(out, {'l': [1, 3]})

    def test_a_deletion_on_one_side_holds(self):
        out = m3.merge({'a': 1, 'b': 2}, {'a': 1}, {'a': 1, 'b': 2, 'c': 3})
        self.assertEqual(out, {'a': 1, 'c': 3})

    def test_cli_writes_the_pipeline_format(self):
        with tempfile.TemporaryDirectory() as d:
            paths = []
            for name, data in (('base', {'b': 1}), ('main', {'b': 1, 'a': 2}), ('run', {'b': 5})):
                p = os.path.join(d, name)
                with open(p, 'w') as f:
                    json.dump(data, f)
                paths.append(p)
            out = os.path.join(d, 'out.json')
            self.assertEqual(m3.main(['x'] + paths + [out]), 0)
            with open(out) as f:
                text = f.read()
        self.assertEqual(text, '{\n "a": 2,\n "b": 5\n}\n')


@unittest.skipUnless(shutil.which('git'), 'git is not installed')
class PushRefreshCommitTests(unittest.TestCase):
    """A bare 'origin', the runner's clone and a second clone standing in for
    a pull request merged while the run was going."""

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.env = dict(os.environ, HOME=self.tmp, GIT_CONFIG_NOSYSTEM='1',
                        GIT_AUTHOR_NAME='t', GIT_AUTHOR_EMAIL='t@example.test',
                        GIT_COMMITTER_NAME='t', GIT_COMMITTER_EMAIL='t@example.test')
        self.env.pop('GIT_DIR', None)
        self.origin = os.path.join(self.tmp, 'origin.git')
        self.git(self.tmp, 'init', '-q', '--bare', '-b', 'main', self.origin)
        seed = self.clone('seed')
        self.write(seed, 'public/data.js', 'window.DATA = [base];\n')
        self.write(seed, 'data/source_freshness.json',
                   json.dumps({'groups': {'A': 1, 'B': 1}, 'updated': 't0'}, indent=1, sort_keys=True) + '\n')
        self.write(seed, 'data/louisiana_notices.json',
                   json.dumps({'lald_1': '2026-12-01'}, indent=1, sort_keys=True) + '\n')
        self.write(seed, 'README', 'x\n')
        self.git(seed, 'add', '-A')
        self.git(seed, 'commit', '-q', '-m', 'seed')
        self.git(seed, 'push', '-q', 'origin', 'HEAD:main')
        self.run_clone = self.clone('run')
        self.records = os.path.join(self.tmp, 'records.json.gz')
        with gzip.open(self.records, 'wt') as f:
            json.dump([{'name': 'x'}], f)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def git(self, cwd, *args, check=True):
        return subprocess.run(['git', *args], cwd=cwd, env=self.env, check=check,
                              capture_output=True, text=True)

    def clone(self, name):
        path = os.path.join(self.tmp, name)
        self.git(self.tmp, 'clone', '-q', self.origin, path)
        return path

    def write(self, repo, rel, text):
        path = os.path.join(repo, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, 'w') as f:
            f.write(text)

    def read_main(self, rel):
        return self.git(self.tmp, '--git-dir', self.origin, 'show', f'main:{rel}').stdout

    def merged_mid_run(self, files):
        other = self.clone('other')
        for rel, text in files.items():
            self.write(other, rel, text)
        self.git(other, 'commit', '-q', '-am', 'a pull request')
        self.git(other, 'push', '-q', 'origin', 'HEAD:main')

    def run_commit(self, files):
        for rel, text in files.items():
            self.write(self.run_clone, rel, text)
        self.git(self.run_clone, 'commit', '-q', '-am', 'Auto-refresh')

    def push(self, records=None, remerge='printf "merged(%s)\\n" "$(head -c -1 public/data.js)" > public/data.js'):
        env = dict(self.env, REMERGE_CMD=remerge, REMERGE_OUTPUT=os.path.join(self.tmp, 'remerge.json'))
        return subprocess.run(['bash', SCRIPT, self.records if records is None else records],
                              cwd=self.run_clone, env=env, capture_output=True, text=True)

    def assert_no_rebase_left(self):
        for d in ('rebase-merge', 'rebase-apply'):
            self.assertFalse(os.path.exists(os.path.join(self.run_clone, '.git', d)))

    def test_no_change_on_main_pushes_the_runs_file(self):
        self.run_commit({'public/data.js': 'window.DATA = [run];\n'})
        r = self.push()
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(self.read_main('public/data.js'), 'window.DATA = [run];\n')

    def test_unrelated_change_on_main_rebases_cleanly(self):
        self.merged_mid_run({'README': 'y\n'})
        self.run_commit({'public/data.js': 'window.DATA = [run];\n'})
        r = self.push()
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(self.read_main('public/data.js'), 'window.DATA = [run];\n')
        self.assertEqual(self.read_main('README'), 'y\n')

    def test_data_js_conflict_re_merges_into_mains_file(self):
        self.merged_mid_run({'public/data.js': 'window.DATA = [patched];\n'})
        self.run_commit({'public/data.js': 'window.DATA = [run];\n'})
        r = self.push()
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        # the re-merge started from MAIN's file, not the run's
        self.assertEqual(self.read_main('public/data.js'), 'merged(window.DATA = [patched];)\n')
        self.assert_no_rebase_left()

    def test_freshness_conflict_merges_both_sides(self):
        main_fresh = {'groups': {'A': 1, 'B': 2, 'New': 1}, 'updated': 't1'}
        run_fresh = {'groups': {'A': 3, 'B': 1}, 'updated': 't2'}
        self.merged_mid_run({'public/data.js': 'window.DATA = [patched];\n',
                             'data/source_freshness.json': json.dumps(main_fresh, indent=1, sort_keys=True) + '\n'})
        self.run_commit({'public/data.js': 'window.DATA = [run];\n',
                         'data/source_freshness.json': json.dumps(run_fresh, indent=1, sort_keys=True) + '\n'})
        r = self.push()
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(json.loads(self.read_main('data/source_freshness.json')),
                         {'groups': {'A': 3, 'B': 2, 'New': 1}, 'updated': 't2'})
        self.assertEqual(self.read_main('public/data.js'), 'merged(window.DATA = [patched];)\n')

    def test_louisiana_notice_lists_keep_both_runs_reads(self):
        # two runs (a weekly and a catch-up lane) each add the notices they read
        main_list = {'lald_1': '2026-12-01', 'lald_2': '2026-12-02'}
        run_list = {'lald_1': '2026-12-01', 'lald_3': '2026-12-03'}
        self.merged_mid_run({'data/louisiana_notices.json': json.dumps(main_list, indent=1, sort_keys=True) + '\n'})
        self.run_commit({'data/louisiana_notices.json': json.dumps(run_list, indent=1, sort_keys=True) + '\n'})
        r = self.push()
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(json.loads(self.read_main('data/louisiana_notices.json')),
                         {'lald_1': '2026-12-01', 'lald_2': '2026-12-02', 'lald_3': '2026-12-03'})
        self.assert_no_rebase_left()

    def test_without_records_a_data_js_conflict_fails_and_pushes_nothing(self):
        self.merged_mid_run({'public/data.js': 'window.DATA = [patched];\n'})
        self.run_commit({'public/data.js': 'window.DATA = [run];\n'})
        r = self.push(records=os.path.join(self.tmp, 'missing.json.gz'))
        self.assertNotEqual(r.returncode, 0)
        self.assertIn('records file is missing', r.stdout)
        self.assertEqual(self.read_main('public/data.js'), 'window.DATA = [patched];\n')
        self.assert_no_rebase_left()

    def test_a_failed_re_merge_fails_and_pushes_nothing(self):
        self.merged_mid_run({'public/data.js': 'window.DATA = [patched];\n'})
        self.run_commit({'public/data.js': 'window.DATA = [run];\n'})
        r = self.push(remerge='exit 3')
        self.assertNotEqual(r.returncode, 0)
        self.assertEqual(self.read_main('public/data.js'), 'window.DATA = [patched];\n')
        self.assert_no_rebase_left()

    def test_a_conflict_in_another_file_fails_as_before(self):
        self.merged_mid_run({'README': 'main\n'})
        self.run_commit({'README': 'run\n', 'public/data.js': 'window.DATA = [run];\n'})
        r = self.push()
        self.assertNotEqual(r.returncode, 0)
        self.assertIn('README changed on main', r.stdout)
        self.assertEqual(self.read_main('README'), 'main\n')
        self.assert_no_rebase_left()


class RemergeCommandTests(unittest.TestCase):
    """The pipeline call the script makes: records merged into an existing
    data.js with nothing fetched, no freshness file and no D1 SQL."""

    def test_records_merge_into_the_existing_file(self):
        rec = {'name': 'Lincoln Elementary', 'address': '1 Main St', 'city': 'Phoenix', 'state': 'AZ',
               'zip': '85001', 'latitude': 33.45, 'longitude': -112.07,
               'inspection_date': '2026-12-01', 'original_score': None, 'risk_score': 93,
               'priority_violations': 1, 'priority_foundation_violations': 0, 'core_violations': 0,
               'total_violations': 1, 'violations': [['Food Temperature', 'priority', 'Cold holding at 48F']],
               'inspection_type': 'Routine', 'results': '', 'source': 'Maricopa County Environmental Services',
               'source_url': 'https://example.test/1', 'source_id': 'mc_1', 'metro': 'Phoenix',
               'facility_kind': 'school'}
        existing = {'n': 'Taco Hut', 'a': '2 Main St', 'c': 'Phoenix', 's': 'AZ', 'z': '85001',
                    'lt': 33.46, 'ln': -112.08, 'd': '2026-11-01', 'os': None, 'rs': 95, 'ws': 95,
                    'vg': 'A', 'h': [['2026-11-01', 95]], 'i': 'aaaaaaaaaaaaaaaa', 'ic': 1, 'm': 'Phoenix',
                    'src': 'Maricopa County Environmental Services'}
        with tempfile.TemporaryDirectory() as d:
            data_js = os.path.join(d, 'data.js')
            with open(data_js, 'w') as f:
                f.write('/* test */\nwindow.DATA = ' + json.dumps([existing]) + ';\n')
            records = os.path.join(d, 'run_records.json.gz')
            with gzip.open(records, 'wt') as f:
                json.dump([rec], f)
            env = {k: v for k, v in os.environ.items() if not k.startswith('JEV_')}
            r = subprocess.run([sys.executable, os.path.join(ROOT, 'dinescores_pipeline.py'), '--mode', 'weekly',
                                '--input-records', records, '--merge-existing-data-js', data_js,
                                '--output-data-js', data_js, '--output', os.path.join(d, 'out.json')],
                               cwd=ROOT, env=env, capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, r.stderr[-2000:])
            with open(data_js) as f:
                text = f.read()
        self.assertIn('"Taco Hut"', text)
        self.assertIn('"Lincoln Elementary"', text)
        self.assertIn('"k":"school"', text)


if __name__ == '__main__':
    unittest.main()
