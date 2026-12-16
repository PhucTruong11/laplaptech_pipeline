"""Nạp ClickHouse vào PostgreSQL raw, atomic theo mỗi bảng.

Dimension dùng full refresh; event dùng watermark/lookback hoặc khoảng backfill.
Database managed như Neon phải được cấp sẵn, trừ khi bật provisioning rõ ràng.
"""

import argparse
import csv
from io import StringIO
import json
import logging
import math
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import clickhouse_connect
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import URL

from ingestion.settings import read_lookback_seconds

load_dotenv(Path(__file__).resolve().parents[1] / ".env")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

FULL_REFRESH_TABLES = [
    "brand", "cpu_model", "gpu_model", "laptop_model", "laptop_benchmark_result"
]
INCREMENTAL_TABLES = {"user_event_tracking": "event_received_on_server_timestamp"}
RAW_SCHEMA = "raw"


def require_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Thiếu biến môi trường bắt buộc: {name}")
    return value


def env_bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None or value == "":
        return default
    if value.lower() not in {"true", "false", "1", "0"}:
        raise ValueError(f"{name} phải là true/false hoặc 1/0")
    return value.lower() in {"true", "1"}


def get_clickhouse_client():
    port = int(os.getenv("CLICKHOUSE_PORT") or "80")
    return clickhouse_connect.get_client(
        host=require_env("CLICKHOUSE_HOST"), port=port,
        username=require_env("CLICKHOUSE_USER"),
        password=require_env("CLICKHOUSE_PASSWORD"),
        database=os.getenv("CLICKHOUSE_DATABASE") or "laplaptech",
        secure=env_bool("CLICKHOUSE_SECURE", default=port in {443, 8443}),
    )


def postgres_url(database: str | None = None) -> URL:
    """URL.create giữ nguyên password có @, /, : mà không cần escape thủ công."""
    return URL.create(
        "postgresql+psycopg2",
        username=require_env("POSTGRES_USER"),
        password=require_env("POSTGRES_PASSWORD"),
        host=os.getenv("POSTGRES_HOST") or "localhost",
        port=int(os.getenv("POSTGRES_PORT") or "5432"),
        database=database or os.getenv("POSTGRES_DATABASE") or "laplaptech_pipeline",
        query={"sslmode": os.getenv("POSTGRES_SSLMODE") or "prefer"},
    )


def get_postgres_engine():
    return create_engine(postgres_url(), pool_pre_ping=True)


def quote_ident(conn, name: str) -> str:
    return conn.dialect.identifier_preparer.quote_identifier(name)


def raw_relation(conn, table_name: str) -> str:
    return f"{quote_ident(conn, RAW_SCHEMA)}.{quote_ident(conn, table_name)}"


def ensure_database_exists():
    """Chỉ tạo DB khi POSTGRES_CREATE_DATABASE=true; Neon không cần bước này."""
    if not env_bool("POSTGRES_CREATE_DATABASE"):
        return
    database = postgres_url().database
    admin_engine = create_engine(postgres_url("postgres"), isolation_level="AUTOCOMMIT")
    try:
        with admin_engine.connect() as conn:
            exists = conn.execute(
                text("SELECT 1 FROM pg_database WHERE datname = :db"), {"db": database}
            ).scalar()
            if not exists:
                conn.execute(text(f"CREATE DATABASE {quote_ident(conn, database)}"))
    finally:
        admin_engine.dispose()


def ensure_schema_exists(engine):
    with engine.begin() as conn:
        conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {quote_ident(conn, RAW_SCHEMA)}"))


def lock_raw_table(conn, table_name: str):
    # Transaction lock tương thích pooler; không giữ session lock.
    conn.execute(text("SET LOCAL lock_timeout = '30s'"))
    conn.execute(
        text("SELECT pg_advisory_xact_lock(74621, hashtext(:resource))"),
        {"resource": f"{RAW_SCHEMA}.{table_name}"},
    )


def assert_same_columns(conn, table_name: str, df: pd.DataFrame):
    # Chỉ cần tên cột để phát hiện drift. PostgreSQL không cần trả dòng dữ liệu.
    existing = set(conn.execute(text(f"SELECT * FROM {raw_relation(conn, table_name)} LIMIT 0")).keys())
    incoming = set(df.columns)
    if existing != incoming:
        raise ValueError(
            f"Schema thay đổi ở {table_name}: "
            f"thiếu={sorted(existing - incoming)}, thừa={sorted(incoming - existing)}"
        )


def write_frame(df: pd.DataFrame, table_name: str, conn):
    if not df.columns.is_unique or len(df.columns) == 0:
        raise ValueError("Batch phải có tên cột duy nhất và ít nhất một cột")
    df.to_sql(
        table_name, con=conn, schema=RAW_SCHEMA, if_exists="append", index=False,
        chunksize=max(1, min(1000, 60000 // len(df.columns))),
    )


def normalize_events(
    df: pd.DataFrame,
    primary_key: str = "id",
    timestamp_col: str = "event_received_on_server_timestamp",
) -> pd.DataFrame:
    """Kiểm tra ID và watermark, chuẩn hóa JSON trước khi ghi staging."""
    if df.empty:
        return df.copy()
    if not df.columns.is_unique:
        raise ValueError("Batch có tên cột trùng nhau")
    if not {primary_key, timestamp_col}.issubset(df.columns):
        raise ValueError("Batch thiếu ID hoặc watermark")
    batch = df.copy()
    if batch[primary_key].isna().any() or batch[primary_key].astype("string").str.strip().eq("").any():
        raise ValueError("Event thiếu ID")
    batch[timestamp_col] = pd.to_numeric(batch[timestamp_col], errors="raise")
    if batch[timestamp_col].isna().any() or not batch[timestamp_col].map(math.isfinite).all():
        raise ValueError("Watermark phải là epoch giây hữu hạn, không được NULL")
    for column in ("event_data", "device"):
        if column in batch:
            batch[column] = batch[column].map(
                lambda value: json.dumps(value, sort_keys=True, ensure_ascii=False)
                if isinstance(value, (dict, list)) else value
            )
    return batch


def prepare_event_batch(df: pd.DataFrame, primary_key: str = "id",
                        timestamp_col: str = "event_received_on_server_timestamp") -> pd.DataFrame:
    batch = normalize_events(df, primary_key, timestamp_col)
    if batch.empty or batch[primary_key].is_unique:
        return batch.reset_index(drop=True)
    latest = batch.groupby(primary_key)[timestamp_col].transform("max")
    candidates = batch.loc[batch[timestamp_col].eq(latest)].drop_duplicates()
    if candidates.duplicated(primary_key).any():
        raise ValueError("Cùng ID/watermark mới nhất nhưng payload khác nhau; cần version từ nguồn")
    return candidates.reset_index(drop=True)


def extract_full_table(ch_client, table_name: str) -> pd.DataFrame:
    if table_name not in FULL_REFRESH_TABLES:
        raise ValueError(f"Không phải bảng full refresh: {table_name}")
    result = ch_client.query(f"SELECT * FROM {table_name}")
    frame = pd.DataFrame(result.result_rows, columns=result.column_names)
    logger.info("Extract %s: %s dòng", table_name, len(frame))
    return frame


def validate_range(start_epoch, end_epoch):
    if (start_epoch is None) != (end_epoch is None):
        raise ValueError("Backfill cần cả start và end")
    if start_epoch is not None:
        if not all(math.isfinite(v) for v in (start_epoch, end_epoch)) or start_epoch >= end_epoch:
            raise ValueError("Backfill cần start < end và epoch hữu hạn")


def incremental_query(
    table_name: str, timestamp_col: str, engine,
    *, start_epoch: float | None = None, end_epoch: float | None = None,
) -> tuple[str, dict]:
    if INCREMENTAL_TABLES.get(table_name) != timestamp_col:
        raise ValueError("Bảng hoặc watermark không thuộc cấu hình incremental")
    validate_range(start_epoch, end_epoch)
    lookback = read_lookback_seconds()
    query = f"SELECT * FROM {table_name}"
    parameters = {}
    if start_epoch is not None:
        query += f" WHERE {timestamp_col} >= {{start:Float64}} AND {timestamp_col} < {{end:Float64}}"
        parameters = {"start": start_epoch, "end": end_epoch}
    else:
        max_ts = None
        with engine.connect() as conn:
            if inspect(conn).has_table(table_name, schema=RAW_SCHEMA):
                max_ts = conn.execute(text(
                    f"SELECT MAX({quote_ident(conn, timestamp_col)}) FROM {raw_relation(conn, table_name)}"
                )).scalar()
        if max_ts is not None:
            max_epoch = float(max_ts)
            if not math.isfinite(max_epoch):
                raise ValueError("Watermark must be finite")
            query += f" WHERE {timestamp_col} >= {{watermark:Float64}}"
            parameters = {"watermark": max_epoch - lookback}
    # Lỗi quyền/kết nối khi đọc MAX phải fail, không âm thầm full extraction.
    return query, parameters


def extract_incremental(ch_client, table_name: str, timestamp_col: str, engine,
                        *, start_epoch=None, end_epoch=None) -> pd.DataFrame:
    """Dành cho các kiểm tra nhỏ, pipeline chính dùng stream_events."""
    query, parameters = incremental_query(table_name, timestamp_col, engine,
                                          start_epoch=start_epoch, end_epoch=end_epoch)
    result = ch_client.query(query, parameters=parameters)
    frame = pd.DataFrame(result.result_rows, columns=result.column_names)
    logger.info("Extract %s: %s dòng (backfill=%s)", table_name, len(frame), start_epoch is not None)
    return frame


def load_to_postgres(
    df: pd.DataFrame, table_name: str, engine,
    if_exists: str = "append", truncate_first: bool = False,
):
    if table_name not in FULL_REFRESH_TABLES or if_exists != "append":
        raise ValueError("Loader dimension chỉ hỗ trợ bảng cấu hình sẵn và append")
    if df.empty:
        raise ValueError(f"Nguồn {table_name} rỗng; giữ nguyên dữ liệu cũ")
    with engine.begin() as conn:
        lock_raw_table(conn, table_name)
        exists = inspect(conn).has_table(table_name, schema=RAW_SCHEMA)
        if exists:
            assert_same_columns(conn, table_name, df)
        if exists and truncate_first:
            conn.execute(text(f"TRUNCATE TABLE {raw_relation(conn, table_name)}"))
        write_frame(df, table_name, conn)
    logger.info("Commit %s: %s dòng", table_name, len(df))


def merge_staged(conn, table_name, staging, names, counts):
    target = raw_relation(conn, table_name)
    pk, ts = quote_ident(conn, "id"), quote_ident(conn, INCREMENTAL_TABLES[table_name])
    columns = ", ".join(quote_ident(conn, c) for c in names)
    staged_row = ", ".join(f"s.{quote_ident(conn, c)}" for c in names)
    target_row = ", ".join(f"t.{quote_ident(conn, c)}" for c in names)
    # Chỉ bỏ qua khi raw có đúng một bản khớp. ID trùng cần được ghi lại để sửa.
    older, unchanged, conflict = conn.execute(text(f"""
        WITH matched AS (
            SELECT s.{pk} AS event_id,
                   bool_or(s.{ts} < t.{ts}) AS older,
                   count(*) = 1 AND bool_and(s.{ts} = t.{ts}) AS same_version,
                   bool_or(s.{ts} = t.{ts} AND
                       ROW({staged_row}) IS DISTINCT FROM ROW({target_row})) AS conflict
            FROM {staging} s JOIN {target} t ON s.{pk} = t.{pk}
            GROUP BY s.{pk}
        ), summary AS (
            SELECT count(*) FILTER (WHERE older) AS older_count,
                   count(*) FILTER (WHERE same_version AND NOT conflict) AS unchanged_count,
                   bool_or(conflict AND NOT older) AS has_conflict
            FROM matched
        ), prune AS (
            DELETE FROM {staging} s USING matched m, summary a
            WHERE a.older_count + a.unchanged_count < :batch_size
              AND s.{pk} = m.event_id AND (m.older OR m.same_version)
        )
        SELECT * FROM summary
    """), {"batch_size": counts['source_ids']}).one()
    if conflict:
        raise ValueError("Raw và batch có cùng ID/watermark nhưng payload khác nhau")
    counts["older_ids_skipped"] = older
    counts["unchanged_ids_skipped"] = unchanged
    counts["written_ids"] -= older + unchanged
    if counts["written_ids"]:
        conn.execute(text(f"DELETE FROM {target} t USING {staging} s WHERE t.{pk} = s.{pk}"))
        conn.execute(text(f"INSERT INTO {target} ({columns}) SELECT {columns} FROM {staging}"))


def deduplicate_stage(conn, staging):
    """Chỉ so payload của các dòng đồng hạng mới nhất, kể cả khi nằm khác block."""
    conflicts, removed = conn.execute(text(f"""
        WITH duplicates AS (
            SELECT id, max(event_received_on_server_timestamp) AS newest
            FROM {staging} GROUP BY id HAVING count(*) > 1
        ), winners AS (
            SELECT s.id, (array_agg(s.ctid))[1] AS keep, count(DISTINCT s) AS variants
            FROM {staging} s JOIN duplicates d ON d.id = s.id
            WHERE s.event_received_on_server_timestamp = d.newest
            GROUP BY s.id
        ), removed AS (
            DELETE FROM {staging} s USING winners w
            WHERE s.id = w.id AND s.ctid <> w.keep RETURNING 1
        )
        SELECT count(*) FILTER (WHERE variants > 1), (SELECT count(*) FROM removed)
        FROM winners
    """)).one()
    if conflicts:
        raise ValueError("Cùng ID/watermark mới nhất nhưng payload khác nhau; cần version từ nguồn")
    return removed


def copy_events(conn, staging, frame):
    # QUOTE_NOTNULL giữ riêng NULL và chuỗi rỗng, escape dấu phẩy, xuống dòng và JSON.
    data = StringIO()
    values = frame.astype(object).where(frame.notna(), None)
    csv.writer(data, quoting=csv.QUOTE_NOTNULL).writerows(values.itertuples(index=False, name=None))
    data.seek(0)
    columns = ", ".join(quote_ident(conn, col) for col in frame.columns)
    with conn.connection.driver_connection.cursor() as cursor:
        cursor.copy_expert(f"COPY {staging} ({columns}) FROM STDIN WITH (FORMAT CSV)", data)


def load_event_blocks(blocks, table_name, engine):
    if table_name not in INCREMENTAL_TABLES:
        raise ValueError("Bảng event không hợp lệ")
    counts = dict(source_rows=0, source_ids=0, older_ids_skipped=0, unchanged_ids_skipped=0, written_ids=0)
    with engine.begin() as conn:
        lock_raw_table(conn, table_name)
        target = raw_relation(conn, table_name)
        exists = inspect(conn).has_table(table_name, schema=RAW_SCHEMA)
        staging = raw_relation(conn, "_stg_events_" + uuid4().hex[:12]) if exists else target
        names = None
        for frame in blocks:
            if frame.empty:
                continue
            batch = normalize_events(frame)
            if names is None:
                names = list(batch.columns)
                if exists:
                    assert_same_columns(conn, table_name, batch)
                    conn.execute(text(f"CREATE UNLOGGED TABLE {staging} (LIKE {target})"))
                else:
                    # Bảng mới cũng là staging, chỉ hiển thị sau COMMIT.
                    write_frame(batch.head(0), table_name, conn)
            elif set(names) != set(batch.columns):
                raise ValueError("Schema thay đổi giữa các block")
            copy_events(conn, staging, batch)
            counts["source_rows"] += len(batch)
        if not counts["source_rows"]:
            return counts
        removed = deduplicate_stage(conn, staging)
        counts["source_ids"] = counts["written_ids"] = counts["source_rows"] - removed
        if exists:
            merge_staged(conn, table_name, staging, names, counts)
            conn.execute(text(f"DROP TABLE {staging}"))
        conn.execute(text(f"CREATE INDEX IF NOT EXISTS raw_event_received_idx ON {target} "
                          "(event_received_on_server_timestamp)"))
        conn.execute(text(f"CREATE INDEX IF NOT EXISTS raw_event_id_idx ON {target} (id)"))
    logger.info("Commit batch %s: %s", table_name, counts)
    return counts


def load_incremental_to_postgres(df, table_name, engine, primary_key="id"):
    if primary_key != "id" or table_name not in INCREMENTAL_TABLES:
        raise ValueError("Loader event chỉ hỗ trợ bảng cấu hình sẵn và khóa id")
    if df.empty:
        return dict(source_rows=0, source_ids=0, older_ids_skipped=0, unchanged_ids_skipped=0, written_ids=0)
    return load_event_blocks([df], table_name, engine)


def event_frame(block, names, types):
    # Không để pandas chuyển Nullable(Int64) thành float rồi mất bit khi ID > 2**53.
    if len(set(names)) != len(names):
        raise ValueError("Batch có tên cột trùng nhau")
    if not types or not block:
        return pd.DataFrame(block, columns=names)
    columns = {}
    for name, kind, values in zip(names, types, zip(*block, strict=True), strict=True):
        if kind.base_type == 'Int64':
            values = pd.array(values, dtype='Int64')
        elif kind.base_type in ('DateTime', 'DateTime64'):
            values = pd.to_datetime(values)
        columns[name] = values
    return pd.DataFrame(columns)


def stream_events(client, table, timestamp, engine, *, start_epoch=None, end_epoch=None):
    query, parameters = incremental_query(table, timestamp, engine,
                                          start_epoch=start_epoch, end_epoch=end_epoch)
    with client.query_row_block_stream(query, parameters=parameters, settings={"max_block_size": 16384}) as stream:
        names = stream.source.column_names
        types = stream.source.column_types
        frames = (event_frame(block, names, types) for block in stream)
        return load_event_blocks(frames, table, engine)


def run_pipeline(*, start_epoch: float | None = None, end_epoch: float | None = None) -> dict:
    validate_range(start_epoch, end_epoch)
    report = {"lookback_seconds": read_lookback_seconds(), "events": {}}
    started = datetime.now(timezone.utc)
    ensure_database_exists()
    engine = get_postgres_engine()
    ch_client = None
    try:
        ensure_schema_exists(engine)
        ch_client = get_clickhouse_client()
        for table_name in FULL_REFRESH_TABLES:
            frame = extract_full_table(ch_client, table_name)
            load_to_postgres(frame, table_name, engine, truncate_first=True)
        for table_name, timestamp_col in INCREMENTAL_TABLES.items():
            report["events"][table_name] = stream_events(
                ch_client, table_name, timestamp_col, engine,
                start_epoch=start_epoch, end_epoch=end_epoch,
            )
        with engine.connect() as conn:
            for table in FULL_REFRESH_TABLES + list(INCREMENTAL_TABLES):
                if inspect(conn).has_table(table, schema=RAW_SCHEMA):
                    count = conn.execute(text(f"SELECT COUNT(*) FROM {raw_relation(conn, table)}")).scalar()
                    logger.info("%s: %s dòng", table, count)
        logger.info("Ingestion hoàn tất trong %s", datetime.now(timezone.utc) - started)
        return report
    finally:
        if ch_client is not None:
            try:
                ch_client.close()
            except Exception:
                logger.warning("Không đóng được ClickHouse client")
        engine.dispose()


def parse_epoch(value: str) -> float:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError("thiếu timezone")
        return parsed.timestamp()
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            "Dùng ISO-8601 có timezone, ví dụ 2026-10-01T00:00:00+07:00"
        ) from exc


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=parse_epoch, help="Đầu khoảng backfill (bao gồm)")
    parser.add_argument("--end", type=parse_epoch, help="Cuối khoảng backfill (không bao gồm)")
    parser.add_argument("--backfill-report", type=Path, help="Write committed batch counts for a bounded backfill")
    args = parser.parse_args()
    if args.backfill_report is not None and (args.start is None or args.end is None):
        parser.error("--backfill-report requires --start and --end")
    try:
        report = run_pipeline(start_epoch=args.start, end_epoch=args.end)
        if args.backfill_report is not None:
            args.backfill_report.write_text(json.dumps(report, indent=2), encoding="utf-8")
    except Exception as exc:
        logger.error("Pipeline thất bại: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
