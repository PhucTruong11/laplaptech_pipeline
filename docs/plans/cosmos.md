# Vận hành Cosmos cho LapLapTech

Mặc định Cosmos 1.15.1 dựng 31 task model từ manifest. Mỗi task dùng `BudgetDockerOperator` chạy đúng một model trong một container riêng. dbt và adapter PostgreSQL nằm trong runtime LapLapTech, còn SQL chạy trong warehouse.

```text
ingest → freshness → transform (31 task) → dbt_tests (47 tests)
       → collect_dbt_results → reconcile → validated Gold Asset
```

DAG chính giữ ID `laplaptech_pipeline`, một active run, tối đa hai task đồng thời và lịch 07:00 / 19:00 giờ Việt Nam. Các model, tests và collector dùng ngân sách `build`. Đọc `mode` và manifest của **release đang chạy** rồi đối chiếu Graph.

| Cấu hình | Dấu hiệu trên Graph | Số task |
|---|---|---:|
| `cosmos` với `lap_layer_runs: true` | `transform_bronze` → `transform_silver` → `transform_gold` | 8 |
| `cosmos` mặc định (`lap_layer_runs: false` hoặc thiếu cờ) | Nhóm `transform` gồm 31 task model | 36 |
| `legacy` hoặc thiếu file mode | `ingest` → `freshness` → `build` → `reconcile` | 4 |

Trong mode `trial`, DAG chính chạy legacy. DAG thử nghiệm chọn nhánh theo manifest, dùng chung warehouse và không phát Asset. Việc công bố Gold trong một giao dịch phụ thuộc vào **image runtime**. Không suy ra hành vi này chỉ từ số task hoặc code vừa pull.

Với release 36 task, `lap_model_concurrency: 2` cho phép chạy đồng thời hai model đã đủ dependency và slot. Mỗi task build dùng hai trong bốn slot. Giữ `max_active_runs=1`, giữ writer lock và không tăng pool khi thiếu chỗ. Manifest cũ thiếu cờ song song vẫn chạy tuần tự.

Các cờ trong `models.laplaptech_pipeline.+meta` của [dbt_project.yml](../../dbt/dbt_project.yml) được đóng vào image. Muốn thử chạy tuần tự, đặt `lap_model_concurrency: 1`. Muốn tắt cache, đặt `lap_parse_cache: false`. Chỉ bật `lap_layer_runs: true` khi chủ động thử lại 8 task. Mỗi thay đổi cần build và phát hành lại cả image và manifest. [Kết quả benchmark](../validation/cosmos-36-2026-12-16.md).

## 1. Chuẩn bị và phát hành runtime

Khi cài mới bằng `-InitializePlatform`, bootstrap build image Airflow và LapLapTech, xuất manifest, đặt mode `cosmos` và chờ DAG processor nhận release. Với workspace hiện có ở mode `cosmos` hoặc `trial`, bootstrap giữ Compose và image Airflow của platform, phát hành runtime LapLapTech và đợi serialized DAG nhận SHA mới trước khi khôi phục lịch. Nếu workspace đang dùng `legacy`, chuẩn bị image Airflow có Cosmos rồi chuyển mode theo mục 3. [Runbook Docker](../guides/docker.md).

Muốn tự làm đúng phần phát hành runtime, từ root repo, trong cửa sổ bảo trì đã pause/drain:

```powershell
docker build -f infra/laplaptech/runtime.Dockerfile -t laplaptech-runtime:local-v1 .
if ($LASTEXITCODE -ne 0) { throw 'Runtime build failed.' }
.\scripts\Publish-CosmosRelease.ps1
```

Dockerfile chạy `dbt parse` trong chính image, với profile giả cho parse. Script lấy manifest ra từ image, tính SHA256, gắn tag `laplaptech-runtime:cosmos-<32 ký tự SHA>` rồi mới thay file manifest. Runtime mỗi task xác minh SHA trước khi đọc danh sách model/test. Giữ image release cũ trong khi còn run hoặc retry phụ thuộc vào nó.

Manifest nằm ở `infra/laplaptech/dags/.cosmos/manifest.json` trong DAG bind mount. Thư mục này được loại khỏi Git và Docker build context. Sau phát hành, kiểm tra import errors, tag image và số task trong Graph. Khi nâng từ bảng Silver cũ, kiểm index trên `id` và `server_timestamp` trước khi bật lại lịch. Nếu thiếu, lên kế hoạch migration hoặc full refresh có kiểm soát. Xem [chi phí dựng lại](../validation/streaming-replay-2026-12-16.md).

## 2. Đọc graph và retry

1. Mỗi task chọn một model theo FQN. Có 6 Bronze, 13 Silver và 12 Gold. Mở nhóm `transform` trong Graph để xem từng model.
2. `dbt_tests` chạy sau Gold. Collector kiểm ID, trạng thái, release, run, attempt mới nhất và chế độ refresh. Với runtime mới, mỗi model cha phải kết thúc trước khi model con bắt đầu. Mọi model phải hoàn tất trước khi bắt đầu tests. Thiếu giờ hoàn tất, attempt hỏng hoặc kết quả cũ sẽ chặn công bố.
3. Runtime mới dựng Gold trong `public_candidate_<hash>`. Sau khi khóa và xác nhận run còn hiệu lực, `reconcile` kiểm lại dữ liệu và công bố 12 bảng trong một giao dịch. DAG chính chỉ phát Gold Asset khi task thành công.

| Khi gặp lỗi | Phạm vi xử lý |
|---|---|
| Lỗi model trước khi công bố | Airflow tự retry model một lần. Nếu Clear thủ công, chọn model đó và toàn bộ downstream, gồm tests, collector và reconcile. Không cần chạy lại nhánh độc lập |
| Release 8 task lỗi ở một tầng | Retry theo tầng và chạy lại các tầng sau, tests, collector và reconcile |
| Run đã công bố | Nếu cần dựng lại dữ liệu, tạo run mới. Không Clear model của run đã publish để ghi đè Gold |
| Lệch schema hoặc sai KPI | Điều tra ứng viên và bằng chứng trước khi dọn. Nếu sửa SQL hoặc manifest, phát hành lại và chạy run mới |
| Mất kết nối quanh commit | Kiểm tra run active và trạng thái published. Retry reconcile của run đã công bố, còn active và đủ bằng chứng chỉ đối soát lại |
| Run bị thay thế bởi ingestion mới | Không ép công bố ứng viên cũ. Kiểm tra run mới và các writer trước khi quyết định chạy lại |

Rollback giao dịch chỉ bảo vệ lần công bố chưa commit. Sau commit, đổi image không khôi phục dữ liệu hoặc watermark. Giữ backup, xác minh khoảng cần phục hồi và làm theo [quy trình recovery](../guides/ingestion.md#4-backfill-event-theo-khoảng-thời-gian).

Trước khi chia task, giao dịch khởi tạo run tạo sẵn schema Bronze, Silver và Gold ứng viên. Điều này tránh hai model cùng tạo một schema trống. Nếu ingest dừng giữa chừng có thể còn schema ứng viên rỗng. Xác minh run, writer và bằng chứng trước khi dọn.

Khi bật `lap_parse_cache`, freshness parse cùng schema ứng viên của run. Mỗi attempt sao chép riêng `partial_parse.msgpack` sau khi kiểm run ID, SHA release, trạng thái freshness và checksum. Nếu thiếu cache, checksum sai hoặc có nhiều attempt freshness, dbt parse lại. dbt vẫn kiểm tra thay đổi profile, biến môi trường và project. `cache_seeded` chỉ cho biết đã sao chép file. Kiểm log dbt để biết có dùng lại kết quả parse hay không.

Mỗi model ghi vào `/artifacts/<run-hash>/cosmos/<model-id>/attempt-...`. Bản 8 task dùng tên tầng thay cho ID model. Global test dùng `cosmos/tests/`. Summary là `/artifacts/<run-hash>/cosmos-summary.json`, có số model/test và thông tin task attempts. Verifier còn đối chiếu attempt trong Airflow và cgroup với resource policy:

```powershell
python scripts/verify_local_stack.py --run-pipeline --with-dashboard --output scratch/cosmos-verification.json
```

Tham số `--run-pipeline` thực hiện một lượt thật; bỏ tham số đó nếu chỉ kiểm stack đang chạy. Số lượng checkpoint hiện tại là **36 Airflow task (8 khi chủ động gom tầng), 31 dbt model, 47 data test**. Các lượt trước chuyển sang Cosmos vẫn có artifact `build` theo định dạng cũ.

## 3. Trial và quay lại luồng cũ

File mode local `infra/laplaptech/dags/.cosmos/mode` nhận `cosmos`, `trial` hoặc `legacy`. Nếu file chưa tồn tại, DAG chính dùng `legacy`. Đổi mode khi đã pause và drain. Để dùng `cosmos` hoặc `trial`, xác nhận platform đã chạy image có Cosmos và manifest đã được phát hành theo mục 1. Dùng PowerShell từ root repo, chọn mode cần áp dụng:

```powershell
$cosmosMode = Join-Path (Get-Location).Path 'infra/laplaptech/dags/.cosmos/mode'
$mode = 'trial' # Đổi thành 'cosmos' để dùng cho DAG chính, hoặc 'legacy' để rollback.
New-Item -ItemType Directory -Path (Split-Path -Parent $cosmosMode) -Force | Out-Null
[IO.File]::WriteAllText("$cosmosMode.next", $mode)
[IO.File]::Move("$cosmosMode.next", $cosmosMode, $true)
```

Khi thử `laplaptech_cosmos_trial`, pause DAG chính và đợi hết writer vì trial ghi cùng warehouse. Sau khi đối soát đạt, pause trial rồi đổi mode thành `cosmos` để DAG chính nhận graph mới. Nếu quay lại `legacy`, cũng phải pause, drain và xác nhận lại Graph. Đổi mode chỉ thay cách điều phối.

[Airflow guide](../guides/airflow.md) có lệnh thao tác thường ngày. [Tài liệu Cosmos về manifest](https://astronomer.github.io/astronomer-cosmos/guides/translate_dbt_to_airflow/parsing-methods.html) giải thích cách Cosmos chuyển dependency dbt thành graph.
