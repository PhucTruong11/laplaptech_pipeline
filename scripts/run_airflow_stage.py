"""Run one pipeline stage against the explicitly configured local warehouse."""

import argparse
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

from dotenv import dotenv_values
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from streamlit_app.constants import GOLD_NAMES
from ingestion.settings import LOOKBACK_KEY, read_lookback_seconds


def lab_environment() -> dict[str, str]:
    config_path = Path('/run/laplaptech/pipeline.env')
    if not config_path.is_file():
        raise RuntimeError('Missing config volume: /run/laplaptech/pipeline.env')
    config = dotenv_values(config_path, interpolate=False)
    expected = {
        'POSTGRES_HOST': 'warehouse-laplaptech',
        'POSTGRES_PORT': '5432',
        'POSTGRES_USER': 'laplaptech_pipeline',
        'POSTGRES_DATABASE': 'laplaptech_pipeline_dev',
        'POSTGRES_SSLMODE': 'prefer',
        'POSTGRES_CREATE_DATABASE': 'false',
    }
    for key, wanted in expected.items():
        if config.get(key) != wanted:
            raise RuntimeError(f'Lab guard: {key} must equal {wanted}')
    if not config.get('POSTGRES_PASSWORD'):
        raise RuntimeError('Missing lab database password')

    env = os.environ.copy()
    for key, value in config.items():
        if key.startswith(('POSTGRES_', 'CLICKHOUSE_', 'INGESTION_')) and value is not None:
            env[key] = value
    env['DBT_SEND_ANONYMOUS_USAGE_STATS'] = 'false'
    threads = config.get('DBT_THREADS', env.get('DBT_THREADS', '2'))
    if not str(threads).isdigit() or not 1 <= int(threads) <= 16:
        raise RuntimeError('DBT_THREADS must be an integer from 1 to 16')
    env['DBT_THREADS'] = str(threads)
    env[LOOKBACK_KEY] = str(read_lookback_seconds(env))
    return env


def warehouse_url(env: dict[str, str]) -> URL:
    return URL.create(
        'postgresql+psycopg2',
        username=env['POSTGRES_USER'], password=env['POSTGRES_PASSWORD'],
        host=env['POSTGRES_HOST'], port=int(env['POSTGRES_PORT']),
        database=env['POSTGRES_DATABASE'],
        query={'sslmode': env['POSTGRES_SSLMODE']},
    )


def verify_database(env: dict[str, str]) -> None:
    engine = create_engine(warehouse_url(env), connect_args={'connect_timeout': 10})
    try:
        with engine.connect() as connection:
            database, username, admin = connection.execute(
                text('SELECT current_database(), current_user, rolsuper OR rolcreatedb OR rolcreaterole OR rolbypassrls FROM pg_roles WHERE rolname=current_user')
            ).one()
        if (database, username) != ('laplaptech_pipeline_dev', 'laplaptech_pipeline') or admin:
            raise RuntimeError('Lab database identity did not match')
    finally:
        engine.dispose()


def stage_command(stage: str, output: Path, *, full_refresh: bool = False,
                  backfill: tuple[str, str] | None = None) -> list[str]:
    if stage == 'ingest':
        command = [sys.executable, '-m', 'ingestion.clickhouse_to_postgres']
        if backfill is not None:
            command.extend(['--start', backfill[0], '--end', backfill[1],
                            '--backfill-report', str(output / 'backfill.json')])
        return command
    arguments = ['source', 'freshness'] if stage == 'freshness' else ['build']
    if full_refresh:
        arguments.append('--full-refresh')
    return ['dbt', *arguments,
            '--project-dir', '/app/dbt', '--profiles-dir', '/app/dbt',
            '--target-path', str(output / 'target'),
            '--log-path', str(output / 'logs')]


def candidate_schema(run_id: str) -> str:
    # dbt prefixes custom schemas with the target schema (public).
    return 'candidate_' + hashlib.sha256(run_id.encode()).hexdigest()[:20]


def reconcile_pipeline(env: dict[str, str]) -> dict:
    """Read-only verifier for the currently published snapshot."""
    engine = create_engine(warehouse_url(env), connect_args={'connect_timeout': 10},
                           isolation_level='REPEATABLE READ')
    try:
        with engine.connect() as connection:
            return reconcile_snapshot(connection, 'public_gold')
    finally:
        engine.dispose()


def reconcile_snapshot(connection, gold: str) -> dict:
    relations = connection.execute(text("""
        SELECT table_schema, table_name FROM information_schema.tables
        WHERE table_schema IN ('raw','public_bronze','public_silver',:gold)
        ORDER BY table_schema, table_name
    """), {"gold": gold}).all()
    tables = {name for schema, name in relations if schema == gold}
    if tables != set(GOLD_NAMES):
        raise RuntimeError('Unexpected Gold inventory')
    expected = {'raw': 6, 'public_bronze': 6, 'public_silver': 13, 'public_gold': 12}
    schema_counts = {
        schema: sum(s == (gold if schema == 'public_gold' else schema) for s, _ in relations)
        for schema in expected
    }
    if schema_counts != expected:
        raise RuntimeError(f'Unexpected model inventory: {schema_counts}')
    quote = connection.dialect.identifier_preparer.quote_identifier
    # Các view có thể mở rộng JSON và GROUP BY. Chỉ điều chỉnh transaction này.
    connection.execute(text("SET LOCAL jit = off"))
    connection.execute(text("SET LOCAL max_parallel_workers_per_gather = 0"))
    connection.execute(text("SET LOCAL work_mem = '32MB'"))
    counted_below = {('raw', 'user_event_tracking'), ('public_silver', 'silver_user_event_tracking'),
                     (gold, 'gold_daily_site_kpis')}
    row_counts = {
        f'{"public_gold" if schema == gold else schema}.{name}': connection.execute(text(
            f'SELECT COUNT(*) FROM {quote(schema)}.{quote(name)}'
        )).scalar_one() for schema, name in relations if (schema, name) not in counted_below
    }
    # Giới hạn riêng cho ba truy vấn tuần tự, không thay cấu hình server.
    connection.execute(text("SET LOCAL work_mem = '64MB'"))
    raw_events, duplicates, expected_silver = connection.execute(text("""
        SELECT count(*), count(*) - count(DISTINCT id),
               count(*) FILTER (WHERE event_name IS NOT NULL AND session_id IS NOT NULL)
        FROM raw.user_event_tracking
    """)).one()
    # Đối chiếu cả hai phía. ID bị thay thế vẫn có thể giữ nguyên tổng theo ngày.
    mismatched_events = connection.execute(text("""
        WITH valid_raw AS (
            SELECT id, session_id, event_name,
                   to_timestamp(event_received_on_server_timestamp) AS server_timestamp
            FROM raw.user_event_tracking
            WHERE event_name IS NOT NULL AND session_id IS NOT NULL
        )
        SELECT count(*) FROM valid_raw r
        FULL JOIN public_silver.silver_user_event_tracking s ON s.id = r.id
        WHERE r.id IS NULL OR s.id IS NULL
           OR (r.session_id, r.event_name, r.server_timestamp)
              IS DISTINCT FROM (s.session_id, s.event_name, s.server_timestamp)
    """)).scalar_one()
    daily, silver_events, gold_events, gold_days = connection.execute(text(f"""
        WITH per_day AS (
            SELECT (server_timestamp AT TIME ZONE 'Asia/Ho_Chi_Minh')::date AS day,
                   count(*) AS events, count(DISTINCT session_id) AS sessions,
                   count(*) FILTER (WHERE event_name = 'pageview') AS pageviews
            FROM public_silver.silver_user_event_tracking GROUP BY 1
        ), kpi AS (
            SELECT event_date, total_events, total_sessions, total_pageviews
            FROM {quote(gold)}.gold_daily_site_kpis
        )
        SELECT count(*) FILTER (
                   WHERE s.day IS NULL OR g.event_date IS NULL
                      OR s.events IS DISTINCT FROM g.total_events
                      OR s.sessions IS DISTINCT FROM g.total_sessions
                      OR s.pageviews IS DISTINCT FROM g.total_pageviews),
               (SELECT coalesce(sum(events), 0)::bigint FROM per_day),
               (SELECT coalesce(sum(total_events), 0)::bigint FROM kpi),
               (SELECT count(*) FROM kpi)
        FROM per_day s FULL JOIN kpi g ON g.event_date = s.day
    """)).one()
    row_counts['raw.user_event_tracking'] = raw_events
    row_counts['public_silver.silver_user_event_tracking'] = silver_events
    row_counts['public_gold.gold_daily_site_kpis'] = gold_days
    if duplicates or expected_silver != silver_events or mismatched_events or daily:
        raise RuntimeError('Raw/Silver event identity or Gold daily events, sessions, pageviews do not reconcile')
    if raw_events != row_counts['public_bronze.bronze_user_event_tracking'] or gold_events != silver_events:
        raise RuntimeError('Raw/Bronze or Silver/Gold event totals do not reconcile')
    return {'schema_counts': schema_counts, 'row_counts': row_counts,
            'raw_events': raw_events, 'silver_events': silver_events,
            'gold_daily_events': int(gold_events), 'duplicate_raw_ids': int(duplicates),
            'mismatched_events': int(mismatched_events), 'daily_metric_mismatches': int(daily)}


def require_build(base: Path, run_id: str) -> None:
    """Reject missing evidence, stale attempts and partial dbt builds."""
    summary = base / 'cosmos-summary.json'
    if summary.exists():
        from scripts.run_cosmos import MANIFEST, collect, release_nodes
        report = json.loads(summary.read_text(encoding='utf-8'))
        release = report['release']
        models, tests = release_nodes(MANIFEST, release)
        current = collect(base, release, run_id, models, tests, report['collector']['task_id'])
        if (len(models) != 31 or len(tests) != 47 or
                any(current[key] != report[key] for key in current if key != 'collector')):
            raise RuntimeError('Stale Cosmos build evidence')
        return
    # Legacy DAG and manual recovery run dbt build in one subprocess.
    paths = list((base / 'build').glob('*/report.json'))
    if not paths:
        raise RuntimeError('Missing successful dbt build')
    path = max(paths, key=lambda p: json.loads(p.read_text())['started_at'])
    report = json.loads(path.read_text())
    if report['status'] != 'success' or report['run_id'] != run_id:
        raise RuntimeError('Invalid dbt build')
    rows = json.loads((path.parent / 'target/run_results.json').read_text())['results']
    results = {row['unique_id']: row['status'] for row in rows}
    if len(rows) != len(results):
        raise RuntimeError('Incomplete dbt build: duplicate result ID')
    # dbt may report the dashboard exposure as metadata alongside executable nodes.
    dashboard = 'exposure.laplaptech_pipeline.laplaptech_analytics_dashboard'
    if results.get(dashboard) == 'no-op':
        del results[dashboard]
    if (len(results) != 78 or
            sum(k.startswith('model.') and v == 'success' for k, v in results.items()) != 31 or
            sum(k.startswith('test.') and v == 'pass' for k, v in results.items()) != 47):
        raise RuntimeError('Incomplete dbt build')


def publish_gold(connection, run_id: str) -> dict:
    """One transaction. Keep table OIDs, grants and old snapshots across publication."""
    key = candidate_schema(run_id)
    gold = 'public_' + key
    active, published = connection.execute(text(
        'SELECT active, published FROM lap_control.publication WHERE singleton FOR UPDATE'
    )).one()
    if active != key:
        raise RuntimeError('A newer ingestion superseded this build')
    if published:
        return reconcile_snapshot(connection, 'public_gold')
    result = reconcile_snapshot(connection, gold)
    connection.execute(text('CREATE SCHEMA IF NOT EXISTS public_gold'))
    for name in GOLD_NAMES:
        source, target = f'{gold}.{name}', f'public_gold.{name}'
        connection.execute(text(f'CREATE TABLE IF NOT EXISTS {target} (LIKE {source})'))
        columns = connection.execute(text("""
            SELECT attrelid, array_agg((attname, atttypid, atttypmod)::text ORDER BY attnum)
            FROM pg_attribute WHERE attrelid IN (to_regclass(:src), to_regclass(:dest))
              AND attnum > 0 AND NOT attisdropped GROUP BY attrelid
        """), {'src': source, 'dest': target}).all()
        if len(columns) != 2 or columns[0][1] != columns[1][1]:
            raise RuntimeError(f'Gold schema migration required for {name}')
        connection.execute(text(f'DELETE FROM {target}'))
        connection.execute(text(f'INSERT INTO {target} SELECT * FROM {source}'))
        connection.execute(text(f'DROP TABLE {source}'))
    connection.execute(text(f'DROP SCHEMA {gold}'))
    connection.execute(text('UPDATE lap_control.publication SET published = true WHERE singleton'))
    return result


def prepare_transform_schemas(connection, run_id: str) -> None:
    # Concurrent CREATE SCHEMA IF NOT EXISTS can still race on pg_namespace.
    for schema in ('public_bronze', 'public_silver', 'public_' + candidate_schema(run_id)):
        connection.execute(text(f'CREATE SCHEMA IF NOT EXISTS {schema}'))


def publication_stage(env: dict, run_id: str, *, publish: bool) -> dict:
    engine = create_engine(warehouse_url(env), isolation_level='REPEATABLE READ')
    try:
        with engine.begin() as connection:
            if publish:
                return publish_gold(connection, run_id)
            connection.execute(text('CREATE SCHEMA IF NOT EXISTS lap_control'))
            connection.execute(text("""
                CREATE TABLE IF NOT EXISTS lap_control.publication (
                    singleton boolean PRIMARY KEY CHECK (singleton),
                    active text NOT NULL, published boolean NOT NULL
                )
            """))
            connection.execute(text("""
                INSERT INTO lap_control.publication VALUES (true, :active, false)
                ON CONFLICT (singleton) DO UPDATE SET active = excluded.active, published = false
            """), {'active': candidate_schema(run_id)})
            prepare_transform_schemas(connection, run_id)
            return {}
    finally:
        engine.dispose()


def run_stage(stage: str, *, full_refresh: bool = False, backfill: tuple[str, str] | None = None,
              run_id: str | None = None, env: dict[str, str] | None = None) -> int:
    run_id = run_id or os.environ.get('PIPELINE_RUN_ID') or 'cli-' + uuid4().hex
    run_key = hashlib.sha256(run_id.encode()).hexdigest()[:20]
    attempt = os.environ.get('PIPELINE_ATTEMPT', '1')
    if not attempt.isdigit():
        raise RuntimeError('PIPELINE_ATTEMPT must be numeric')
    output = (Path('/artifacts') / run_key / stage /
              f'attempt-{attempt}-{uuid4().hex[:8]}')
    output.mkdir(parents=True, exist_ok=False)
    report = {
        'run_id': run_id, 'stage': stage, 'attempt': int(attempt),
        'started_at': datetime.now(timezone.utc).isoformat(),
        'status': 'failed', 'exit_code': 1,
    }
    cgroup = Path('/sys/fs/cgroup')
    report['resource_limits'] = {name: (cgroup/name).read_text().strip()
                                 for name in ('memory.max', 'cpu.max', 'pids.max') if (cgroup/name).is_file()}
    try:
        if env is None:
            env = lab_environment()
        verify_database(env)  # Read-only target check before every stage.
        report['lookback_seconds'] = read_lookback_seconds(env)
        if backfill is not None:
            report['backfill_range'] = {'start_inclusive': backfill[0], 'end_exclusive': backfill[1]}
        if stage == 'build':
            report['full_refresh'] = full_refresh
        print('Target verified: warehouse-laplaptech / laplaptech_pipeline_dev', flush=True)
        if stage == 'ingest':
            password = env.get('CLICKHOUSE_PASSWORD', '')
            if not password or password == 'REPLACE_WITH_PUBLIC_DATASET_PASSWORD':
                raise RuntimeError('Fill the public ClickHouse login before ingestion')
        if stage == 'preflight':
            code = 0
        elif stage == 'reconcile':
            require_build(output.parent.parent, run_id)
            report['reconciliation'] = publication_stage(env, run_id, publish=True)
            print(json.dumps(report['reconciliation'], default=str), flush=True)
            code = 0
        else:
            # Manual dbt-only runs build from existing Raw after writers are drained.
            if stage == 'ingest' or (stage == 'build' and not (output.parent.parent / 'ingest').exists()):
                publication_stage(env, run_id, publish=False)
            if stage in ('build', 'freshness'):
                # Parse with the same candidate schema as every model in this run.
                env = {**env, 'LAP_GOLD_SCHEMA': candidate_schema(run_id)}
            code = subprocess.run(
                stage_command(stage, output, full_refresh=full_refresh, backfill=backfill),
                cwd='/app', env=env, check=False,
            ).returncode
            if stage == 'freshness' and code == 0 and env.get('LAPLAPTECH_MANIFEST_SHA256'):
                cache = output / 'target/partial_parse.msgpack'
                try:
                    report.update(release=env['LAPLAPTECH_MANIFEST_SHA256'],
                                  parse_sha256=hashlib.sha256(cache.read_bytes()).hexdigest())
                except OSError:
                    pass  # Partial parsing is optional.
        if backfill is not None and code == 0:
            report['backfill'] = json.loads((output / 'backfill.json').read_text(encoding='utf-8'))
        report.update(status='success' if code == 0 else 'failed', exit_code=code)
        return code
    finally:
        report['finished_at'] = datetime.now(timezone.utc).isoformat()
        (output / 'report.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
        print(f'Stage artifacts: {output}', flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('stage', choices=['preflight', 'ingest', 'freshness', 'build', 'reconcile'])
    parser.add_argument('--full-refresh', action='store_true', help='Rebuild dbt incremental models; build stage only')
    args = parser.parse_args()
    if args.full_refresh and args.stage != 'build':
        parser.error('--full-refresh is only supported by the build stage')
    return run_stage(args.stage, full_refresh=args.full_refresh)


if __name__ == '__main__':
    raise SystemExit(main())
