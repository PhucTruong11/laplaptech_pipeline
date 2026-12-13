# Ghi batch và replay event · 13/12/2026

**Kết luận.** Với 5.000 ID không đổi, bản mới giữ nguyên mọi dòng Raw. Thời gian trung vị giảm 65,75% so với develop và 10,89% so với bản đã tối ưu batch. Lợi ích rõ nhất là giảm WAL khi đọc lại cửa sổ 7.200 giây. Không suy rộng ra toàn pipeline.

## Đo trực tiếp ba phiên bản

[Script](../../scripts/benchmark_event_load.py) nạp module thật theo thứ tự `base_0` = develop `e21a3da`, `base_1` = tối ưu batch `5fd30d4`, `current` = tối ưu replay `8bbe15d`. Chỉ thay schema đích để tách các bản. Không can thiệp tham số ghi của pandas. [300 mẫu và SHA-256](foundation-replay-2026-12-13.json) lưu từng lượt theo thứ tự thời gian (ms), WAL (byte), số ID được ghi vào Raw. Hash tính trên byte của file, có thể thay đổi theo LF/CRLF.

| ID / ID đổi version | Trung vị ms · gốc / batch / replay | p95 ms · gốc / batch / replay | ID ghi · batch → replay | WAL trung vị byte · batch → replay | Giảm WAL |
|---|---|---|---|---|---|
| 16 / 0 | 29,03 / 29,56 / 30,62 | 31,62 / 35,32 / 36,43 | 16 → 0 | 22.072 → 16.136 | 26,89% |
| 1.000 / 0 | 110,76 / 56,34 / 53,18 | 127,55 / 72,31 / 58,54 | 1.000 → 0 | 393.200 → 16.068 | 95,91% |
| 5.000 / 0 | 450,95 / 173,31 / 154,44 | 507,90 / 198,90 / 174,39 | 5.000 → 0 | 1.901.480 → 15.984 | 99,16% |
| 5.000 / 500 | 435,36 / 178,49 / 166,83 | 538,61 / 273,08 / 238,94 | 5.000 → 500 | 1.901.404 → 124.268 | 93,46% |
| 5.000 / 5.000 | 436,17 / 173,36 / 175,94 | 578,28 / 193,23 / 282,93 | 5.000 → 5.000 | 1.901.488 → 1.099.108 | 42,20% |

**Đánh đổi.** So với bản batch, lượt 16 ID chậm thêm 1,07 ms. Khi mọi ID đổi, trung vị tăng 1,49% và p95 tăng từ 193,23 lên 282,93 ms. Chưa có căn cứ kết luận cải thiện độ trễ ở hai tải này. Staging vẫn nhận toàn batch. Chỉ staging dùng `UNLOGGED` và được bỏ trước commit. Nếu tiến trình chết, nạp lại từ nguồn. Không dùng staging làm checkpoint.

**Phương pháp.** PostgreSQL 16.15 Docker riêng, 1 CPU, 768 MiB, bộ thư viện như lượt đầu. Tạo bảng ban đầu ngoài thời gian đo. Mỗi tải chạy xoay vòng 3 phiên bản, 2 lượt làm nóng và 20 lượt đo mỗi bản. p95 là mẫu thứ 19 sau sắp tăng. Event giả lập có 7 cột, ID từ 0, timestamp server bằng 1796058000,25 + ID giây Unix, cộng thêm số lượt cho nhóm ID đổi. So khớp cả 7 cột theo ID sau mỗi commit. Đo từ lúc gọi loader đến khi trả kết quả, không bao gồm truy vấn đối chiếu. Chênh lệch LSN là WAL trên toàn instance, có thể chứa tác vụ nền. Không đo nguồn thật, dbt, Airflow hay SLA trong các số ms trên.

**Điều kiện đúng.** [Test](../../tests/test_ingestion.py) kiểm tra `xmin` và `ctid` giữ nguyên, NULL và thứ tự cột, ID mới, phiên bản cũ, phiên bản mới, trùng Raw, rollback khi xung đột cùng timestamp và Raw vẫn là bảng bền vững. Chạy lại [các ca dữ liệu đến muộn](../../scripts/assess_late_data.py) trên DB fixture trống riêng. Ba giới hạn cũ cần lưu ý gồm event ngoài lookback, chỉ backfill Raw rồi chạy Silver incremental, và event hợp lệ chuyển thành không hợp lệ. Tối ưu này không thay đổi cách khôi phục Silver.

## Tái hiện phép đo trực tiếp

Dùng [hướng dẫn DB test](../guides/testing.md), Python trong venv của dự án và `TEST_DATABASE_URL` trỏ đến PostgreSQL localhost riêng tên `laplaptech_pipeline_test`. Chỉ chạy module baseline đã duyệt vì script thực thi mã Python từ đường dẫn truyền vào. Từ gốc repo có đủ lịch sử hai commit, chạy bằng PowerShell.

```powershell
$py = '.\venv\Scripts\python.exe'
$dir = New-Item -ItemType Directory -Path ("scratch/bench-" + [guid]::NewGuid())
foreach ($rev in 'e21a3da','5fd30d4') {
    & $py -c "from pathlib import Path; import subprocess,sys; Path(sys.argv[1]).write_bytes(subprocess.check_output(['git','show',sys.argv[2]+':ingestion/clickhouse_to_postgres.py']))" "$dir/$rev.py" $rev
    if ($LASTEXITCODE) { throw "Không lấy được loader $rev" }
}
& $py -m scripts.benchmark_event_load --baseline "$dir/e21a3da.py" --baseline "$dir/5fd30d4.py"
```

Chạy không có `--baseline` sẽ chỉ đo loader hiện tại. Muốn quay lại hành vi cũ, hoàn nguyên commit replay và kiểm lại bộ test tương ứng. Không cần migration bảng Raw.

## Lịch sử thử nghiệm ghi batch lần đầu

Phần dưới ghi nhận lần thử trước tối ưu replay, khi DE Foundation `2482831` còn cài riêng tại `.de-foundation/`. Nay dùng [đường dẫn tới kho chung](../../README.md). Các con số lịch sử chỉ so sánh hai tham số pandas.

## Thay đổi và điều kiện so sánh

Ở [write_frame](../../ingestion/clickhouse_to_postgres.py), bỏ tùy chọn `method="multi"` của pandas. Cả dimension và event đi qua hàm này. Giữ chunksize, transaction, advisory lock, staging, thời gian server nhận event, lookback 7.200 giây và quy tắc version theo ID.

Script cũ ép tham số pandas và chạy replay xen kẽ hai phương án trên cùng bảng. Mỗi cỡ có 2 lần làm nóng và 20 lần đo cho mỗi phương án. Đọc lại toàn bộ giá trị 7 cột theo ID sau từng commit ngoài thời gian đo. Chuỗi JSON, null, Unicode và timestamp phân số đều được kiểm tra.

| Số event | Trung vị multi / mặc định (ms) | p95 multi / mặc định (ms) | Giảm trung vị |
|---:|---:|---:|---:|
| 16 | 37,52 / 35,98 | 41,35 / 40,02 | 4,11% |
| 1.000 | 113,43 / 65,71 | 163,76 / 101,11 | 42,07% |
| 5.000 | 427,53 / 176,35 | 517,87 / 273,86 | 58,75% |

[Xem 120 số đo](foundation-benchmark-2026-12-13.json). PostgreSQL 16.15 Docker, 1 CPU, 768 MiB. Python 3.13.15, pandas 3.0.5, SQLAlchemy 2.0.52, psycopg2 2.9.12. p95 theo hạng 19/20. Đo từ chuẩn hóa đến commit, không tính đọc ClickHouse, dbt hay Airflow.

## Đối soát trên fixture

- DB trống trước và sau đều nhận 16 dòng thành 15 ID Raw. Silver còn 14 event hợp lệ, 6 phiên duy nhất và 8 phiên-ngày. Replay nhận 2 dòng của cùng một ID. Không có chênh lệch số dòng trên 37 quan hệ, 31 model và 47 data test đều đạt.
- Ngày nghiệp vụ có dữ liệu là 30/11, 01/12, 12/12 và 13/12/2026 giờ Việt Nam. Đối chiếu cả các cột KPI ngày trừ `latest_event_at` động và toàn bộ số bước reach theo ngày. Ngày cuối chỉ 1 trong 4 phiên xem chi tiết cũng đến trang so sánh. Tỷ lệ 25% có ý nghĩa reach cùng ngày, không đo conversion tuần tự.
- 65 test Python bản gốc và 66 test bản mới đạt. [Ca mới](../../tests/test_ingestion.py) kiểm tra lỗi hàng thứ 1.001 phải rollback cả chunk đã ghi trước đó. Bản gốc cũng qua ca này.
- Fixture từ DB trống mất 14,17 s trước và 13,25 s sau. Chỉ một lần mỗi bản, không kết luận tốc độ của toàn pipeline. Một lượt kiểm tra riêng chạy lại trên DB có dữ liệu và cho kết quả KPI trùng khớp.
- Báo cáo cục bộ trong `scratch/dev-e2e-20261213T040122Z`, `scratch/dev-e2e-20261213T040354Z`, `scratch/dev-e2e-20261213T040627Z`. Log và đối soát ở `scratch/foundation-2482831/`. Các artifact này nằm ngoài Git.

## Kiểm thử fixture

Dùng [hướng dẫn DB test](../guides/testing.md) và URL cô lập cho DEV_DATABASE_URL, TEST_DATABASE_URL, DASHBOARD_TEST_DATABASE_URL. Kiểm tra đúng database trước khi chạy.

```powershell
.\venv\Scripts\python.exe -m scripts.run_dev_pipeline --source fixture
.\venv\Scripts\python.exe -m unittest discover -s tests -v
```

**Giới hạn của lần thử đầu** · Chưa đo batch với bề rộng thực tế, WAL, RAM đỉnh, chi phí dashboard hoặc SLA lịch. Không gọi nguồn thật, không sửa warehouse dùng chung, không thay manifest hay lịch. Việc phát hành cần theo [runbook Cosmos](../plans/cosmos.md).
