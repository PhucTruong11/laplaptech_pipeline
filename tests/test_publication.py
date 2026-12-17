"""Run after the fixture dbt build. Roll back every fault and publication."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from sqlalchemy import create_engine, text

from scripts.run_airflow_stage import (candidate_schema, prepare_transform_schemas, publish_gold,
                                       reconcile_snapshot, require_build)
from scripts.run_cosmos import collect, model_groups
from scripts.run_dev_pipeline import validated_dev_url
from streamlit_app.constants import GOLD_NAMES


class ReleaseTests(unittest.TestCase):
    def test_groups_preserve_models_and_reject_unmapped_nodes(self):
        models = {key: {'fqn': ['project', layer, key], 'meta': {'lap_layer_runs': True}}
                  for key, layer in enumerate(('bronze', 'silver', 'gold', 'silver'))}
        self.assertEqual(model_groups(models), {'bronze': {0}, 'silver': {1, 3}, 'gold': {2}})
        models[2]['fqn'][1] = 'unknown'
        with self.assertRaises(ValueError):
            model_groups(models)

    def test_collector_requires_fresh_downstream_and_complete_layers(self):
        keys = ('bronze', 'silver', 'gold', 'tests')
        models = {k: {'fqn': ['project', k, k], 'meta': {'lap_layer_runs': True}} for k in keys[:3]}
        reports = {k: {'task_id': k, 'started_at': f'2026-12-16T00:00:0{index}+00:00',
                         'finished_at': f'2026-12-16T00:00:0{index}.500+00:00', 'full_refresh': False,
                       'results': {k: 'pass' if k == 'tests' else 'success'}}
                   for index, k in enumerate(keys)}
        with patch('scripts.run_cosmos.latest_attempt', side_effect=lambda _, k, *args: reports[k]):
            args = (Path('.'), 'release', 'run', models, {'tests'}, 'collector')
            self.assertEqual(collect(*args)['model_count'], 3)
            reports['silver']['finished_at'] = '2026-12-16T00:00:09+00:00'
            with self.assertRaisesRegex(ValueError, 'Stale'):
                collect(*args)
            reports['silver']['results'] = {}
            with self.assertRaisesRegex(ValueError, 'mismatch'):
                collect(*args)

    def test_manual_build_allows_only_one_optional_dashboard_noop(self):
        models = [{'unique_id': f'model.p.m{i}', 'status': 'success'} for i in range(31)]
        tests = [{'unique_id': f'test.p.t{i}', 'status': 'pass'} for i in range(47)]
        dashboard = {'unique_id': 'exposure.laplaptech_pipeline.laplaptech_analytics_dashboard',
                     'status': 'no-op'}
        complete = models + tests
        with TemporaryDirectory() as directory:
            root = Path(directory)
            attempt = root / 'build' / 'attempt-1'
            (attempt / 'target').mkdir(parents=True)
            (attempt / 'report.json').write_text(json.dumps({
                'started_at': '2026-12-17T00:00:00Z', 'status': 'success', 'run_id': 'manual'}))

            def check(rows):
                (attempt / 'target/run_results.json').write_text(json.dumps({'results': rows}))
                require_build(root, 'manual')

            check(complete)
            check(complete + [dashboard])
            invalid = {
                'missing model': complete[1:] + [dashboard],
                'missing test': complete[:-1] + [dashboard],
                'failed test': complete[:-1] + [dict(tests[-1], status='fail'), dashboard],
                'duplicate model': complete[1:] + [models[-1], dashboard],
                'duplicate exposure': complete + [dashboard, dashboard],
                'unexpected exposure': complete + [dict(dashboard, unique_id='exposure.p.other')],
                'failed exposure': complete + [dict(dashboard, status='error')],
            }
            for case, rows in invalid.items():
                with self.subTest(case=case), self.assertRaisesRegex(RuntimeError, 'Incomplete'):
                    check(rows)

    def test_missing_build_cannot_publish(self):
        with TemporaryDirectory() as directory, self.assertRaisesRegex(RuntimeError, 'Missing'):
            require_build(Path(directory), 'test')


@unittest.skipUnless(os.getenv('PIPELINE_FIXTURE_URL'), 'Requires built local test fixture')
class PublicationTests(unittest.TestCase):
    def setUp(self):
        url = validated_dev_url(os.environ['PIPELINE_FIXTURE_URL'], source='fixture', reset_fixture=True)
        engine = create_engine(url)
        self.addCleanup(engine.dispose)
        self.conn = engine.connect()
        self.addCleanup(self.conn.close)
        self.sql = self.conn.exec_driver_sql
        self.fixture_id = 'fixture'
        self.schema = 'public_' + candidate_schema(self.fixture_id)
        self.sql('CREATE SCHEMA IF NOT EXISTS lap_control')
        self.sql('CREATE TABLE IF NOT EXISTS lap_control.publication '
                 '(singleton boolean PRIMARY KEY, active text, published boolean)')
        self.conn.execute(text('INSERT INTO lap_control.publication VALUES (true,:key,false) '
                               'ON CONFLICT (singleton) DO UPDATE SET active=excluded.active, published=false'),
                          {'key': candidate_schema(self.fixture_id)})
        self.sql(f'CREATE SCHEMA {self.schema}')
        for table in GOLD_NAMES:
            self.sql(f'CREATE TABLE {self.schema}.{table} AS TABLE public_gold.{table}')

    def test_schema_preparation_is_idempotent_before_fanout(self):
        run_id = 'clean_install'
        candidate = 'public_' + candidate_schema(run_id)
        # Rename inside this test transaction. Teardown rolls back all DDL.
        self.sql('ALTER SCHEMA public_bronze RENAME TO fixture_bronze')
        self.sql('ALTER SCHEMA public_silver RENAME TO fixture_silver')
        for _ in range(2):
            prepare_transform_schemas(self.conn, run_id)
            for schema in ('public_bronze', 'public_silver', candidate):
                self.assertEqual(self.sql(f"SELECT to_regnamespace('{schema}')::text").scalar(), schema)
        self.assertEqual(self.sql("SELECT count(*) FROM information_schema.tables "
                                  "WHERE table_schema='public_gold'").scalar_one(), len(GOLD_NAMES))

    def test_combined_counts_match_independent_queries(self):
        report = reconcile_snapshot(self.conn, self.schema)
        self.assertEqual(len(report['row_counts']), 37)
        for key, count in report['row_counts'].items():
            schema, table = key.split('.')
            if schema == 'public_gold':
                schema = self.schema
            self.assertEqual(count, self.sql(f'SELECT count(*) FROM "{schema}"."{table}"').scalar_one(), key)
        kpi = f'{self.schema}.gold_daily_site_kpis'
        for mutation in (f'DELETE FROM {kpi}',
                         f'INSERT INTO {kpi} SELECT * FROM {kpi} LIMIT 1',
                         'DELETE FROM public_silver.silver_user_event_tracking WHERE id=1',
                         'INSERT INTO raw.user_event_tracking SELECT * FROM raw.user_event_tracking LIMIT 1'):
            with self.subTest(mutation=mutation):
                savepoint = self.conn.begin_nested()
                self.sql(mutation)
                with self.assertRaisesRegex(RuntimeError, 'do not reconcile'):
                    reconcile_snapshot(self.conn, self.schema)
                savepoint.rollback()

    def test_same_counts_wrong_events_and_pageviews(self):
        reconcile_snapshot(self.conn, self.schema)
        for change in ('id=999999', "event_name='bad'", "session_id='bad'",
                       "server_timestamp=server_timestamp+interval '1 second'"):
            with self.subTest(change=change):
                savepoint = self.conn.begin_nested()
                self.assertEqual(self.sql(f'UPDATE public_silver.silver_user_event_tracking SET {change} '
                                          'WHERE id=1').rowcount, 1)
                with self.assertRaisesRegex(RuntimeError, 'do not reconcile'):
                    publish_gold(self.conn, self.fixture_id)
                savepoint.rollback()
        self.sql(f'UPDATE {self.schema}.gold_daily_site_kpis SET total_pageviews=total_pageviews+1')
        with self.assertRaisesRegex(RuntimeError, 'do not reconcile'):
            publish_gold(self.conn, self.fixture_id)

    def test_rollback_after_first_table_and_safe_retry(self):
        def version():
            return self.sql('SELECT xmin::text FROM public_gold.gold_daily_site_kpis LIMIT 1').scalar_one()
        before = version()
        with self.assertRaisesRegex(RuntimeError, 'superseded'):
            publish_gold(self.conn, 'different')
        with self.assertRaisesRegex(RuntimeError, 'migration'), self.conn.begin_nested():
            self.sql(f'ALTER TABLE {self.schema}.{GOLD_NAMES[-1]} ADD COLUMN obsolete text')
            publish_gold(self.conn, self.fixture_id)
        self.assertEqual(version(), before)
        report = publish_gold(self.conn, self.fixture_id)
        after = version()
        self.assertNotEqual(after, before)
        self.assertEqual(publish_gold(self.conn, self.fixture_id), report)
        self.assertEqual(version(), after)
        self.assertIsNone(self.sql(f"SELECT to_regnamespace('{self.schema}')").scalar_one())
