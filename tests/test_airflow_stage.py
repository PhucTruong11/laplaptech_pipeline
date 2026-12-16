"""Protect the local-target boundary and reject unsupported rebuild requests."""
import os
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

from scripts import run_airflow_stage as stage
from scripts.recover_pipeline import execute_recovery
from scripts.verify_local_stack import validated_timetable, validate_model_graph


class LocalRuntimeTests(unittest.TestCase):
    def test_legacy_admin_config_is_rejected_before_connection(self):
        with patch.object(Path, 'is_file', return_value=True), patch.object(stage, 'dotenv_values', return_value={
            'POSTGRES_HOST':'warehouse-laplaptech','POSTGRES_PORT':'5432','POSTGRES_USER':'laplaptech',
        }), patch.object(stage, 'create_engine') as engine:
            with self.assertRaises(RuntimeError):
                stage.lab_environment()
            engine.assert_not_called()
    def test_remote_warehouse_is_rejected_before_any_connection(self):
        with patch.object(Path, 'is_file', return_value=True), patch.object(
            stage, 'dotenv_values', return_value={'POSTGRES_HOST': 'example.neon.tech'}
        ), patch.object(stage, 'create_engine') as engine:
            with self.assertRaisesRegex(RuntimeError, 'POSTGRES_HOST'):
                stage.lab_environment()
            engine.assert_not_called()

    def test_rebuild_is_explicit_and_does_not_change_ingestion(self):
        self.assertNotIn('--full-refresh', stage.stage_command('build', Path('/tmp/test')))
        self.assertIn('--full-refresh', stage.stage_command('build', Path('/tmp/test'), full_refresh=True))
        with patch('sys.argv', ['runtime', 'ingest', '--full-refresh']), patch.object(stage, 'lab_environment') as config:
            with self.assertRaises(SystemExit) as result:
                stage.main()
            self.assertEqual(result.exception.code, 2)
            config.assert_not_called()

    def test_local_target_overrides_shell_and_unrelated_file_keys_are_ignored(self):
        configured = {
            'POSTGRES_HOST': 'warehouse-laplaptech', 'POSTGRES_PORT': '5432',
            'POSTGRES_USER': 'laplaptech_pipeline', 'POSTGRES_PASSWORD': 'test-only',
            'POSTGRES_DATABASE': 'laplaptech_pipeline_dev', 'POSTGRES_SSLMODE': 'prefer',
            'POSTGRES_CREATE_DATABASE': 'false', 'CLICKHOUSE_USER': 'public',
            'UNRELATED_SECRET': 'must-not-copy',
        }
        with patch.object(Path, 'is_file', return_value=True), patch.object(stage, 'dotenv_values', return_value=configured), patch.dict(os.environ, {'POSTGRES_HOST': 'remote.invalid'}, clear=True):
            env = stage.lab_environment()
        self.assertEqual(env['POSTGRES_HOST'], 'warehouse-laplaptech')
        self.assertNotIn('UNRELATED_SECRET', env)


class RecoveryTests(unittest.TestCase):
    start = '2026-11-01T00:00:00+07:00'
    end = '2026-11-02T00:00:00+07:00'

    def test_recovery_stops_at_failed_full_build(self):
        execute = Mock(side_effect=[0, 0, 17])
        self.assertEqual(execute_recovery(self.start, self.end, execute), 17)
        ingest, fresh, build = execute.call_args_list
        self.assertEqual(ingest.args, ('ingest',))
        self.assertEqual(ingest.kwargs, {'backfill': (self.start, self.end)})
        self.assertEqual(fresh.args, ('freshness',))
        self.assertEqual(build.args, ('build',))
        self.assertEqual(build.kwargs, {'full_refresh': True})

    def test_invalid_recovery_range_never_calls_a_stage(self):
        execute = Mock()
        with self.assertRaises(ValueError):
            execute_recovery(self.end, self.start, execute)
        execute.assert_not_called()


class DeployedGraphTests(unittest.TestCase):
    def test_default_cosmos_graph_keeps_31_independent_task_ids_and_all_edges(self):
        import yaml

        project = Path(__file__).resolve().parents[1] / 'dbt/dbt_project.yml'
        settings = yaml.safe_load(project.read_text(encoding='utf-8'))['models']['laplaptech_pipeline']['+meta']
        self.assertIs(settings['lap_layer_runs'], False)
        self.assertEqual(settings['lap_model_concurrency'], 2)
        self.assertIs(settings['lap_parse_cache'], True)

        models = {f'model.project.m{i}': {'name': f'm{i}', 'depends_on': {'nodes': []}}
                  for i in range(31)}
        models['model.project.m1']['depends_on']['nodes'] = ['model.project.m0']
        graph = {'ingest': ['freshness'], 'freshness': [], 'dbt_tests': ['collect_dbt_results'],
                 'collect_dbt_results': ['reconcile'], 'reconcile': []}
        for i in range(31):
            task = f'transform.m{i}_run'
            graph[task] = ['dbt_tests']
            if i != 1:
                graph['freshness'].append(task)
        graph['transform.m0_run'] = ['transform.m1_run']
        validate_model_graph(graph, models)
        graph['transform.m0_run'] = ['dbt_tests']
        with self.assertRaisesRegex(RuntimeError, 'dependency'):
            validate_model_graph(graph, models)
        del graph['transform.m1_run']
        with self.assertRaisesRegex(RuntimeError, '36'):
            validate_model_graph(graph, models)


class DeployedScheduleTests(unittest.TestCase):
    def serialized(self, expressions=None, timezone='Asia/Ho_Chi_Minh'):
        return {'timetable': {'__type': 'airflow.timetables.trigger.MultipleCronTriggerTimetable',
                '__var': {'expressions': expressions or ['0 7 * * *', '0 19 * * *'],
                          'timezone': timezone, 'run_immediately': False}}}

    def test_expected_live_timetable_is_accepted(self):
        self.assertEqual(validated_timetable(self.serialized())['cron'], ['0 7 * * *', '0 19 * * *'])

    def test_old_live_timetable_is_rejected(self):
        with self.assertRaisesRegex(RuntimeError, 'Deployed timetable'):
            validated_timetable(self.serialized(['15 8 * * *', '45 16 * * *']))

    def test_wrong_timezone_or_missing_timetable_is_rejected(self):
        for value in (self.serialized(timezone='UTC'), {}):
            with self.subTest(value=value), self.assertRaises(RuntimeError):
                validated_timetable(value)


if __name__ == '__main__':
    unittest.main()
