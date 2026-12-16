"""Verify the local Docker stack; optionally run the real Airflow pipeline.

Requires Python 3.10+ and the Docker CLI, with no host Python packages.
Default: inspect the five core services, imports, data and images without running ETL.
--run-pipeline: trigger one incremental DAG run and validate its persisted artifacts.
--with-dashboard: also require the optional dashboard and run its live UI checks.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import time
from urllib.request import urlopen


PROJECT = Path(__file__).resolve().parents[1]
SERVICES = ('metadata', 'warehouse-laplaptech', 'airflow-api-server',
            'airflow-scheduler', 'airflow-dag-processor')
DAG_ID = 'laplaptech_pipeline'
RUNTIME_IMAGE = 'laplaptech-runtime:local-v1'


def command(arguments: list[str], *, stdin: str | None = None, timeout: int = 90) -> str:
    result = subprocess.run(arguments, input=stdin, capture_output=True,
                            text=True, encoding='utf-8', errors='replace', timeout=timeout)
    if result.returncode:
        # A partial inspect result can contain container environment secrets.
        output = '' if arguments[:2] == ['docker', 'inspect'] else result.stdout[-1500:]
        raise RuntimeError(f'{arguments[:4]} exited {result.returncode}: '
                           f'{output} {result.stderr[-1500:]}')
    return result.stdout.strip()


def container(service: str) -> str:
    return f'airflow-platform-{service}-1'


def metadata(sql: str) -> str:
    return command(['docker', 'exec', container('metadata'), 'psql', '-v',
                    'ON_ERROR_STOP=1', '-U', 'airflow', '-d', 'airflow_meta', '-Atc', sql])


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def validated_timetable(serialized: dict) -> dict:
    """Read the deployed timetable; desired constants alone are not evidence."""
    timetable = serialized.get('timetable') or {}
    values = timetable.get('__var', {})
    expected = ['0 7 * * *', '0 19 * * *']
    if (timetable.get('__type') != 'airflow.timetables.trigger.MultipleCronTriggerTimetable'
            or values.get('expressions') != expected
            or values.get('timezone') != 'Asia/Ho_Chi_Minh'
            or values.get('run_immediately') is not False):
        raise RuntimeError('Deployed timetable differs from 07:00/19:00 Vietnam schedule; wait for DAG parsing')
    return {'timezone': values['timezone'], 'cron': values['expressions'],
            'serialized_at_utc': serialized.get('last_updated')}


def validate_model_graph(graph: dict, models: dict) -> None:
    """Compare the deployed Cosmos edges to the release, not just its task count."""
    if len(graph) != 36 or len(models) != 31:
        raise RuntimeError('Expected 36 Airflow tasks including 31 dbt models')
    ids = {key: f"transform.{node['name']}_run" for key, node in models.items()}
    expected = {'ingest': {'freshness'}, 'freshness': set(), 'dbt_tests': {'collect_dbt_results'},
                'collect_dbt_results': {'reconcile'}, 'reconcile': set()}
    expected.update({task: set() for task in ids.values()})
    for key, node in models.items():
        parents = [ids[p] for p in node['depends_on']['nodes'] if p in ids]
        for parent in parents or ['freshness']:
            expected[parent].add(ids[key])
    for task in ids.values():
        if not expected[task]:
            expected[task].add('dbt_tests')
    if {key: set(children) for key, children in graph.items()} != expected:
        raise RuntimeError('Airflow dependency graph differs from the release manifest')


def health_snapshot(services: tuple[str, ...]) -> dict:
    details = json.loads(command(['docker', 'inspect', *map(container, services)]))
    return {item['Name'].lstrip('/'): {
        'state': item['State']['Status'],
        'health': item['State'].get('Health', {}).get('Status'),
        'image_id': item['Image'],
    } for item in details}


def wait_healthy(services: tuple[str, ...], timeout: int = 240) -> dict:
    deadline = time.monotonic() + timeout
    previous = None
    while True:
        snapshot = health_snapshot(services)
        states = {key: (value['state'], value['health']) for key, value in snapshot.items()}
        if states != previous:
            print('Services:', json.dumps(states), flush=True)
            previous = states
        if all(value == ('running', 'healthy') for value in states.values()):
            return snapshot
        if time.monotonic() >= deadline:
            raise RuntimeError('Services did not become healthy before the deadline')
        time.sleep(3)


def wait_run(run_id: str, timeout: int, *, dag_id: str = DAG_ID) -> dict:
    deadline = time.monotonic() + timeout
    query = f"""SELECT json_build_object('run_id',d.run_id,'state',d.state,
        'tasks',(SELECT json_agg(json_build_object('task_id',t.task_id,'state',t.state,
            'try_number',t.try_number) ORDER BY t.task_id)
            FROM task_instance t WHERE t.dag_id=d.dag_id AND t.run_id=d.run_id))
        FROM dag_run d WHERE d.dag_id={sql_literal(dag_id)} AND d.run_id={sql_literal(run_id)};"""
    previous = None
    while True:
        row = metadata(query)
        result = json.loads(row) if row else {'state': 'queued', 'tasks': []}
        if result != previous:
            states = {}
            for task in result['tasks'] or []:
                state = str(task['state'])
                states[state] = states.get(state, 0) + 1
            print(f"DAG {run_id}: {result['state']} {states}", flush=True)
            previous = result
        if result['state'] == 'success':
            if not result['tasks'] or any(t['state'] != 'success' for t in result['tasks']):
                raise RuntimeError('DAG succeeded without all tasks succeeding')
            return result
        if result['state'] == 'failed':
            raise RuntimeError(f'DAG run {run_id} failed; inspect its task logs in Airflow')
        if time.monotonic() >= deadline:
            raise RuntimeError(f'Timed out waiting for {run_id}; the run was left intact in Airflow')
        time.sleep(5)


def run_artifacts(run_id: str, tasks: list[dict] | None = None, *, full_refresh=False) -> dict:
    collector = '''
from collections import Counter
import hashlib, json
from pathlib import Path
import sys
base=Path('/artifacts')/hashlib.sha256(sys.argv[1].encode()).hexdigest()[:20]
stages={}
summary_path=base/'cosmos-summary.json'
cosmos=json.loads(summary_path.read_text()) if summary_path.is_file() else None
for stage in (('ingest','freshness','reconcile') if cosmos else ('ingest','freshness','build','reconcile')):
    reports=[(file,json.loads(file.read_text())) for file in (base/stage).glob('*/report.json')]
    if not reports: raise RuntimeError('Missing stage report: '+stage)
    file,report=max(reports,key=lambda pair:pair[1]['started_at'])
    report['artifact_path']=str(file.parent)
    if stage=='build':
        result=json.loads((file.parent/'target/run_results.json').read_text())
        report['dbt_status_counts']=dict(Counter(r['status'] for r in result['results']))
        report['full_refresh']=result['args'].get('full_refresh',False)
    if stage=='freshness':
        result=json.loads((file.parent/'target/sources.json').read_text())
        report['source_status_counts']=dict(Counter(r['status'] for r in result['results']))
    stages[stage]=report
print(json.dumps({'stages':stages,'cosmos':cosmos}))
'''
    output = command(['docker', 'run', '--rm', '--network', 'none', '--read-only',
                      '--entrypoint', 'python', '--mount',
                      'type=volume,source=laplaptech-lab-artifacts,target=/artifacts,readonly',
                      RUNTIME_IMAGE, '-c', collector, run_id])
    artifacts = json.loads(output)
    stages, cosmos = artifacts['stages'], artifacts['cosmos']
    if any(item['status'] != 'success' or item['exit_code'] != 0 for item in stages.values()):
        raise RuntimeError('A persisted stage report did not succeed')
    build = stages.get('build')
    if cosmos:
        build = {
            'dbt_status_counts': {'success': cosmos['model_count'], 'pass': cosmos['test_count']},
            'full_refresh': cosmos['full_refresh'],
        }
    if build['dbt_status_counts'].get('success') != 31 or build['dbt_status_counts'].get('pass') != 47:
        raise RuntimeError('Expected 31 successful models and 47 passing dbt data tests')
    if build['full_refresh'] is not full_refresh:
        raise RuntimeError('dbt artifacts have the wrong full-refresh mode')
    policy = json.loads(command(['docker', 'exec', container('airflow-scheduler'),
                                 'cat', '/opt/airflow/resources.json']))
    budget_checks = list(stages.items())
    expected_tasks = set(stages)
    tries = {}
    if cosmos:
        if cosmos['run_id'] != run_id or cosmos['status'] != 'success':
            raise RuntimeError('Cosmos summary identity or status failed')
        for row in [*cosmos['models'].values(), cosmos['tests'], cosmos['collector']]:
            expected_tasks.add(row['task_id'])
            budget_checks.append(('build', row))
            if 'attempt' in row:
                tries[row['task_id']] = row['attempt']
        grouped = set(cosmos['models']) == {'bronze', 'silver', 'gold'}
        if len(expected_tasks) != (8 if grouped else 36) or cosmos['model_count'] != 31:
            raise RuntimeError('Unexpected Cosmos task or model inventory')
    if tasks is not None:
        actual = {t['task_id']: t['try_number'] for t in tasks if t['state'] == 'success'}
        if set(actual) != expected_tasks or any(actual[task] != attempt for task, attempt in tries.items()):
            raise RuntimeError('Airflow task IDs or attempts differ from the verified artifacts')
    for stage, report in budget_checks:
        expected = policy['projects']['laplaptech']['tasks'][stage]
        limits = report.get('resource_limits', {})
        quota, period = limits.get('cpu.max', 'max 0').split()
        if (limits.get('memory.max') != str(expected['memory_mib'] * 1024**2)
                or quota == 'max' or int(quota)/int(period) != expected['cpus']
                or limits.get('pids.max') != '256'):
            raise RuntimeError(f'{stage}: effective cgroup limits differ from resource policy')
    if cosmos:
        stages['cosmos'] = {'release': cosmos['release'], **build}
    return stages


def verify(platform: Path, *, run_pipeline: bool, with_dashboard: bool,
           wait_seconds: int, report: dict) -> None:
    def record(key: str, value) -> None:
        report['checks'][key] = value
        print(f'{key}: PASS', flush=True)

    if command(['docker', 'info', '--format', '{{.OSType}}']) != 'linux':
        raise RuntimeError('Start Docker Desktop with Linux containers')
    compose = ['docker', 'compose', '--project-directory', str(platform), '--env-file',
               str(platform/'.env'), '-f', str(platform/'compose.yaml'),
               '-f', str(platform/'compose.laplaptech.yaml')]
    command([*compose, 'config', '--quiet'])
    record('compose_config', True)
    services = (*SERVICES, 'dashboard') if with_dashboard else SERVICES
    report['services'] = wait_healthy(services)
    record('services_healthy', {'count': len(services), 'dashboard': with_dashboard})
    if metadata('SELECT count(*) FROM import_error;') != '0':
        raise RuntimeError('Airflow has DAG import errors')
    record('dag_import_errors', 0)
    resource_audit = json.loads(command([sys.executable, str(platform/'check_resources.py'), '--platform-dir', str(platform)]))
    record('resource_limits_and_shared_pool', resource_audit)
    dag_state = metadata(f"SELECT json_build_object('is_paused',is_paused,'next_run_utc',next_dagrun_create_after) FROM dag WHERE dag_id={sql_literal(DAG_ID)};")
    if not dag_state:
        raise RuntimeError('LaplapTech DAG has not appeared in Airflow')
    deployed = metadata(f"""SELECT json_build_object('last_updated',last_updated,
        'timetable',jsonb_path_query_first(data,'$.**.timetable'))
        FROM serialized_dag WHERE dag_id={sql_literal(DAG_ID)} ORDER BY last_updated DESC LIMIT 1;""")
    if not deployed:
        raise RuntimeError('LaplapTech DAG has no serialized timetable')
    record('schedule', {**json.loads(dag_state), **validated_timetable(json.loads(deployed))})
    if metadata(f"SELECT count(*) FROM dag_run WHERE dag_id={sql_literal(DAG_ID)} AND state IN ('running','queued');") != '0':
        raise RuntimeError('A run is active; repeat verification after it finishes')

    release_dir = PROJECT / 'infra/laplaptech/dags/.cosmos'
    mode = release_dir / 'mode'
    if mode.is_file() and mode.read_text(encoding='utf-8').strip() == 'cosmos':
        nodes = json.loads((release_dir / 'manifest.json').read_bytes())['nodes']
        models = {k: n for k, n in nodes.items() if n['resource_type'] == 'model'}
        if not any(n['meta'].get('lap_layer_runs') for n in models.values()):
            graph = json.loads(metadata(f"""
                SELECT json_object_agg(t->>'task_id', coalesce(t->'downstream_task_ids','[]'::jsonb))
                FROM (SELECT data FROM serialized_dag WHERE dag_id={sql_literal(DAG_ID)}
                      ORDER BY last_updated DESC LIMIT 1) d,
                     LATERAL jsonb_array_elements(d.data::jsonb->'dag'->'tasks') item,
                     LATERAL (SELECT item->'__var' AS t) tasks;
            """))
            validate_model_graph(graph, models)
            record('cosmos_model_graph', {'tasks': len(graph), 'models': len(models)})

    if run_pipeline:
        if json.loads(dag_state)['is_paused']:
            raise RuntimeError('Unpause laplaptech_pipeline before requesting a real pipeline run')
        run_id = 'system_check_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
        # Starting from raw watermark is intentional: this verifies normal scheduled behavior.
        command(['docker', 'exec', container('airflow-scheduler'), 'airflow', 'dags',
                 'trigger', '--run-id', run_id, '--conf', '{"full_refresh":false}', DAG_ID])
        report['pipeline_run'] = wait_run(run_id, wait_seconds)
        report['pipeline_run']['stages'] = run_artifacts(run_id, report['pipeline_run']['tasks'])
        record('incremental_pipeline_and_dbt_tests', True)

    probe = '''
import importlib.metadata as metadata
import hashlib,json,os
from pathlib import Path
from scripts.run_airflow_stage import lab_environment,verify_database,reconcile_pipeline
env=lab_environment(); verify_database(env)
locked=dict(line.split('==',1) for line in Path('/app/requirements.lock.txt').read_text().splitlines() if '==' in line and not line.startswith('#'))
assert all(metadata.version(name)==version for name,version in locked.items())
assert os.getuid()==10001 and not Path('/app/.env').exists()
files=['/app/scripts/run_airflow_stage.py','/app/requirements.lock.txt']
print(json.dumps({'reconciliation':reconcile_pipeline(env),'locked_packages':len(locked),'uid':os.getuid(),
    'source_hashes':{f:hashlib.sha256(Path(f).read_bytes()).hexdigest() for f in files}}))
'''
    result = json.loads(command(['docker', 'run', '--rm', '--read-only', '--network',
        'laplaptech-lab', '--entrypoint', 'python', '--mount',
        'type=volume,source=laplaptech-lab-config,target=/run/laplaptech,readonly',
        RUNTIME_IMAGE, '-c', probe]))
    for source in ('scripts/run_airflow_stage.py', 'requirements.lock.txt'):
        if hashlib.sha256((PROJECT/source).read_bytes()).hexdigest() != result['source_hashes']['/app/'+source]:
            raise RuntimeError(f'Rebuild runtime image; {source} differs from the repository')
    record('runtime_identity_lock_and_reconciliation', result)

    http_services = [('airflow-api-server',8080,'/api/v2/monitor/health')]
    if with_dashboard:
        dashboard = json.loads(command(['docker', 'inspect', container('dashboard')]))[0]
        if any(value.startswith('CLICKHOUSE_') for value in dashboard['Config']['Env']):
            raise RuntimeError('Dashboard should not receive source ClickHouse credentials')
        record('dashboard_no_source_credentials', True)
        command(['docker', 'exec', container('dashboard'), 'python', '-m', 'streamlit_app.health'])
        http_services.append(('dashboard',8501,'/_stcore/health'))
    for service, internal_port, path in http_services:
        bindings = json.loads(command(['docker', 'inspect', container(service)]))[0]['NetworkSettings']['Ports'][f'{internal_port}/tcp']
        binding = next(item for item in bindings if item['HostIp']=='127.0.0.1')
        with urlopen(f"http://127.0.0.1:{binding['HostPort']}{path}", timeout=10) as response:
            if response.status != 200:
                raise RuntimeError(f'{service} HTTP health failed')
    record('http_health', True)
    if with_dashboard:
        app_test = '''
import json
from streamlit.testing.v1 import AppTest
app=AppTest.from_file('/app/streamlit_app/app.py').run(timeout=90)
assert not app.exception and len(app.tabs)==5
for period in ('Today','All available'):
    app.radio[0].set_value(period).run(timeout=60)
    assert not app.exception
app.text_input[0].set_value('[').run(timeout=60)
assert not app.exception
print(json.dumps({'tabs':len(app.tabs),'today_and_all_available':True,'literal_search':True,'exceptions':0}))
'''
        record('dashboard_app_test_live_gold', json.loads(command(
            ['docker','exec','-i',container('dashboard'),'python','-'], stdin=app_test,
            timeout=240).splitlines()[-1]))
    record('runtime_dependencies', command(['docker','run','--rm','--network','none',
        '--entrypoint','pip',RUNTIME_IMAGE,'check']))
    for service in ('airflow-scheduler','dashboard') if with_dashboard else ('airflow-scheduler',):
        record(service+'_dependencies', command(['docker','exec',container(service),'pip','check']))
    report['services'] = wait_healthy(services)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--platform-dir', type=Path, default=PROJECT.parent/'airflow-platform')
    parser.add_argument('--run-pipeline', action='store_true', help='Trigger real ingestion/freshness/build/reconcile')
    parser.add_argument('--with-dashboard', action='store_true', help='Also verify the optional dashboard')
    parser.add_argument('--wait-seconds', type=int, default=7200)
    parser.add_argument('--output', type=Path, default=PROJECT/'scratch/system-check.json')
    args = parser.parse_args()
    if args.wait_seconds <= 0:
        parser.error('--wait-seconds must be positive')
    report = {'started_at_utc':datetime.now(timezone.utc).isoformat(),
              'scope':'local Docker services, warehouse and Airflow; dashboard optional',
              'pipeline_requested':args.run_pipeline, 'checks':{}, 'status':'failed'}
    try:
        verify(args.platform_dir.resolve(), run_pipeline=args.run_pipeline,
               with_dashboard=args.with_dashboard,
               wait_seconds=args.wait_seconds, report=report)
        report['status'] = 'success'
        return 0
    except Exception as exc:
        report['error'] = str(exc)
        print('Verification failed:', exc, file=sys.stderr)
        return 1
    finally:
        report['finished_at_utc'] = datetime.now(timezone.utc).isoformat()
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report,indent=2,ensure_ascii=False),encoding='utf-8')
        print(f'Report: {args.output.resolve()}',flush=True)


if __name__ == '__main__':
    raise SystemExit(main())
