import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from scripts import run_cosmos
from scripts.run_cosmos import collect, release_nodes


class CosmosArtifactTests(unittest.TestCase):
    def test_release_hash_is_checked_before_using_the_inventory(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'manifest.json'
            path.write_text(json.dumps({'nodes': {
                'model.project.a': {'resource_type': 'model'},
                'test.project.a': {'resource_type': 'test'},
                'exposure.project.dashboard': {'resource_type': 'exposure'},
            }}))
            sha = hashlib.sha256(path.read_bytes()).hexdigest()
            models, tests = release_nodes(path, sha)
            self.assertEqual(set(models), {'model.project.a'})
            self.assertEqual(tests, {'test.project.a'})
            path.write_text('{}')
            with self.assertRaisesRegex(ValueError, 'differs'):
                release_nodes(path, sha)

    def test_collector_rejects_new_failure_then_accepts_targeted_retry(self):
        def save(root, key, attempt, outcome, results, task_id):
            target = root / 'cosmos' / key / f'attempt-{attempt}'
            target.mkdir(parents=True)
            (target / 'report.json').write_text(json.dumps({
                'started_at': f'2026-11-22T00:00:0{attempt}+00:00',
                'finished_at': f'2026-11-22T00:00:0{attempt}.500+00:00',
                'status': outcome, 'results': results, 'task_id': task_id,
                'release': 'this_release', 'run_id': 'this_run', 'attempt': attempt,
                'full_refresh': False,
            }))

        with TemporaryDirectory() as directory:
            root = Path(directory)
            first, second, test = 'model.project.a', 'model.project.b', 'test.project.a'
            save(root, first, 1, 'success', {first: 'success'}, 'models.a')
            save(root, second, 1, 'success', {second: 'success'}, 'models.b')
            save(root, second, 2, 'failed', {}, 'models.b')
            save(root, 'tests', 1, 'success', {test: 'pass'}, 'dbt_tests')
            with self.assertRaisesRegex(ValueError, 'Latest Cosmos attempt'):
                collect(root, 'this_release', 'this_run', dict.fromkeys((first, second)), {test}, 'collect')
            save(root, second, 3, 'success', {second: 'success'}, 'models.b')
            with self.assertRaisesRegex(ValueError, 'Stale.*tests'):
                collect(root, 'this_release', 'this_run', dict.fromkeys((first, second)), {test}, 'collect')
            save(root, 'tests', 4, 'success', {test: 'pass'}, 'dbt_tests')
            result = collect(root, 'this_release', 'this_run', dict.fromkeys((first, second)), {test}, 'collect')
            self.assertEqual(result['model_count'], 2)
            self.assertEqual(result['test_count'], 1)
            self.assertEqual(result['models'][first]['attempt'], 1)
            self.assertEqual(result['models'][second]['attempt'], 3)

    def test_parent_retry_invalidates_only_dependent_models_even_if_tests_are_new(self):
        from unittest.mock import patch

        a, b, c = 'model.a', 'model.b', 'model.c'
        models = {a: {}, b: {'depends_on': {'nodes': [a, 'source.raw']}}, c: {}}
        reports = {}
        for key, start, end in [(a, 1, 3), (b, 4, 5), (c, 1, 4), ('tests', 8, 9)]:
            reports[key] = {
                'started_at': f'2026-12-16T10:00:0{start}+00:00',
                'finished_at': f'2026-12-16T10:00:0{end}+00:00',
                'task_id': key, 'full_refresh': False,
                'results': {key: 'success'} if key != 'tests' else {'t': 'pass'},
            }
        args = (Path('.'), 'sha', 'run', models, {'t'}, 'collect')
        with patch.object(run_cosmos, 'latest_attempt', side_effect=lambda _, k, *args: reports[k]):
            self.assertEqual(collect(*args)['model_count'], 3)
            reports[a]['finished_at'] = '2026-12-16T10:00:06+00:00'
            with self.assertRaisesRegex(ValueError, 'Stale.*model.b'):
                collect(*args)
            reports[b].update(started_at='2026-12-16T10:00:06+00:00', finished_at='2026-12-16T10:00:07+00:00')
            self.assertEqual(collect(*args)['model_count'], 3)
            del reports[a]['finished_at']
            with self.assertRaisesRegex(ValueError, 'timing'):
                collect(*args)

    def test_partial_parse_cache_is_private_per_attempt_and_fails_open_to_full_parse(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            folder = root / 'freshness' / 'attempt-1'
            (folder / 'target').mkdir(parents=True)
            cache = folder / 'target' / 'partial_parse.msgpack'
            cache.write_bytes(b'parse')
            report = {'status': 'success', 'run_id': 'run', 'release': 'sha',
                      'parse_sha256': hashlib.sha256(b'parse').hexdigest()}
            (folder / 'report.json').write_text(json.dumps(report))
            def seed(name, run='run', release='sha'):
                output = root / name
                output.mkdir()
                return run_cosmos.seed_parse_cache(root, output, run, release)
            self.assertTrue(seed('one'))
            (root / 'one/target/partial_parse.msgpack').write_bytes(b'changed')
            self.assertTrue(seed('two'))
            self.assertEqual((root / 'two/target/partial_parse.msgpack').read_bytes(), b'parse')
            self.assertFalse(seed('other', run='other'))
            self.assertFalse(seed('release', release='old'))
            cache.write_bytes(b'corrupt')
            self.assertFalse(seed('invalid'))
            self.assertFalse((root / 'invalid/target/partial_parse.msgpack').exists())
            cache.unlink()
            self.assertFalse(seed('missing'))
