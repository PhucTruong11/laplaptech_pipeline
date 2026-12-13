"""Đo loader hiện tại và các bản Python cục bộ tin cậy trên PostgreSQL test riêng."""
import argparse
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
from statistics import median
from time import perf_counter
from unittest.mock import patch
from uuid import uuid4

import pandas as pd
from sqlalchemy import create_engine, text

from ingestion import clickhouse_to_postgres as current
from scripts.run_dev_pipeline import validated_dev_url

TABLE = "user_event_tracking"
COLUMNS = ["id", "session_id", "event_name", "event_local_timestamp",
           "event_received_on_server_timestamp", "event_data", "device"]


def load_baseline(path):
    spec = importlib.util.spec_from_file_location("benchmark_baseline", path)
    if spec is None or spec.loader is None:
        raise ValueError("Cần đường dẫn tới module Python của loader cũ")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def events(size, changed, version):
    return [
        (i, None if i % 17 == 0 else f"s-{i % 100}", "pageview",
         1796057990.25 + i, 1796058000.25 + i + (version if i < changed else 0),
         '{"page_name":"So sánh","percent":"50%"}', '{"os_name":"Windows"}')
        for i in range(size)
    ]


def measure(db, loaders, size, changed):
    # Schema riêng cho từng phiên bản để không đọc kết quả của đối thủ.
    schemas = {name: "bench_event_" + uuid4().hex for name in loaders}
    samples = {name: [] for name in loaders}
    try:
        for name, loader in loaders.items():
            with patch.object(loader, "RAW_SCHEMA", schemas[name]):
                loader.ensure_schema_exists(db)
                loader.load_incremental_to_postgres(
                    pd.DataFrame(events(size, changed, 0), columns=COLUMNS), TABLE, db)
        for turn in range(22):
            expected = events(size, changed, turn + 1)
            frame = pd.DataFrame(expected, columns=COLUMNS)
            order = list(loaders)
            start_at = turn % len(order)
            for name in order[start_at:] + order[:start_at]:
                loader, schema = loaders[name], schemas[name]
                with db.connect() as conn:
                    lsn = conn.scalar(text("SELECT pg_current_wal_insert_lsn()"))
                with patch.object(loader, "RAW_SCHEMA", schema):
                    start = perf_counter()
                    counts = loader.load_incremental_to_postgres(frame, TABLE, db)
                    elapsed = (perf_counter() - start) * 1000
                with db.connect() as conn:
                    wal = conn.scalar(text(
                        "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :start)"
                    ), {"start": lsn})
                    rows = conn.execute(text(
                        f'SELECT {", ".join(COLUMNS)} FROM "{schema}"."{TABLE}" ORDER BY id'
                    )).all()
                if rows != expected:
                    raise RuntimeError(f"Sai dữ liệu {name}, batch {size}, lượt {turn}")
                if name == "current" and (counts["written_ids"] != changed or
                                          counts["unchanged_ids_skipped"] != size - changed):
                    raise RuntimeError(f"Sai số ID ghi hoặc bỏ qua: {counts}")
                if turn >= 2:
                    samples[name].append([round(elapsed, 3), int(wal), counts["written_ids"]])
    finally:
        for schema in schemas.values():
            with db.begin() as conn:
                conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
    return {
        name: {"median_ms": median(t for t, _, _ in values),
               "p95_ms": sorted(t for t, _, _ in values)[18],
               "median_wal_bytes": median(w for _, w, _ in values),
               "samples_ms_wal_bytes_written_ids": values}
        for name, values in samples.items()
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, action="append", default=[],
                        help="Chỉ dùng mã nguồn Python đã kiểm tra. Có thể lặp lại.")
    args = parser.parse_args()
    url = validated_dev_url(os.environ.get("TEST_DATABASE_URL"), source="fixture")
    loaders = {f"base_{i}": load_baseline(p) for i, p in enumerate(args.baseline)}
    loaders["current"] = current
    report = {"sha256": {name: sha256(Path(mod.__file__).read_bytes()).hexdigest()
                         for name, mod in loaders.items()}}
    db = create_engine(url)
    try:
        for size, changed in [(16, 0), (1000, 0), (5000, 0), (5000, 500), (5000, 5000)]:
            report[f"{size}_rows_{changed}_changed"] = measure(db, loaders, size, changed)
        print(json.dumps(report, indent=2))
    finally:
        db.dispose()
