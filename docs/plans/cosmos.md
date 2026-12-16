# Vận hành Cosmos cho LapLapTech

Với manifest có `lap_layer_runs`, DAG dùng `BudgetDockerOperator` chạy một lệnh dbt mỗi tầng. dbt xếp dependency trong tầng. Cosmos 1.15.1 vẫn dựng task từng model cho manifest cũ. dbt và adapter PostgreSQL nằm trong runtime LapLapTech, còn SQL chạy trong warehouse.

```text
ingest → freshness → transform_bronze → transform_silver → transform_gold → dbt_tests (47 tests)
       → collect_dbt_results → reconcile → validated Gold Asset
```

DAG chính giữ ID `laplaptech_pipeline`, một active run, một active task và lịch 07:00 / 19:00 giờ Việt Nam. Các tầng, tests và collector dùng ngân sách `build`. Đọc `mode` và manifest của **release đang chạy** rồi đối chiếu Graph.

| Cấu hình | Dấu hiệu trên Graph | Số task |
|---|---|---:|
| `cosmos` với `lap_layer_runs` | `transform_bronze` → `transform_silver` → `transform_gold` | 8 |
| `cosmos` với manifest cũ | Nhóm `transform` gồm 31 task model | 36 |
| `legacy` hoặc thiếu file mode | `ingest` → `freshness` → `build` → `reconcile` | 4 |

Trong mode `trial`, DAG chính chạy legacy. DAG thử nghiệm chọn nhánh theo manifest, dùng chung warehouse và không phát Asset. Việc công bố Gold trong một giao dịch phụ thuộc vào **image runtime**. Không suy ra hành vi này chỉ từ số task hoặc code vừa pull.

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

1. Các tầng lần lượt chạy 6, 13 và 12 model. dbt sắp dependency trong từng tầng. Với manifest cũ, mỗi task chọn đúng một model theo FQN.
2. `dbt_tests` chạy sau Gold. Collector kiểm ID, trạng thái, release, run, attempt mới nhất và chế độ refresh. Nếu một tầng chạy lại sau downstream, kết quả downstream cũ không còn hợp lệ.
3. Runtime mới dựng Gold trong `public_candidate_<hash>`. Sau khi khóa và xác nhận run còn hiệu lực, `reconcile` kiểm lại dữ liệu và công bố 12 bảng trong một giao dịch. DAG chính chỉ phát Gold Asset khi task thành công.

| Khi gặp lỗi | Phạm vi xử lý |
|---|---|
| Lỗi tạm thời ở một tầng | Có một lần retry tự động. Khi Clear thủ công, chọn cả tầng lỗi và mọi bước sau nó, kể cả tests, collector và reconcile |
| Lệch schema hoặc sai KPI | Điều tra ứng viên và bằng chứng trước khi dọn. Nếu sửa SQL hoặc manifest, phát hành lại và chạy run mới |
| Mất kết nối quanh commit | Kiểm tra run active và trạng thái published. Retry reconcile của run đã công bố, còn active và đủ bằng chứng chỉ đối soát lại |
| Run bị thay thế bởi ingestion mới | Không ép công bố ứng viên cũ. Kiểm tra run mới và các writer trước khi quyết định chạy lại |

Rollback giao dịch chỉ bảo vệ lần công bố chưa commit. Sau commit, đổi image không khôi phục dữ liệu hoặc watermark. Giữ backup, xác minh khoảng cần phục hồi và làm theo [quy trình recovery](../guides/ingestion.md#4-backfill-event-theo-khoảng-thời-gian).

Mỗi tầng dùng thư mục `/artifacts/<run-hash>/cosmos/<layer>/attempt-...`. Release cũ dùng ID model thay cho tên tầng. Global test dùng `cosmos/tests/`. Summary là `/artifacts/<run-hash>/cosmos-summary.json`, có số model/test và thông tin task attempts. Verifier còn đối chiếu attempt trong Airflow và cgroup với resource policy:

```powershell
python scripts/verify_local_stack.py --run-pipeline --with-dashboard --output scratch/cosmos-verification.json
```

Tham số `--run-pipeline` thực hiện một lượt thật; bỏ tham số đó nếu chỉ kiểm stack đang chạy. Số lượng checkpoint hiện tại là **8 Airflow task (36 với manifest cũ), 31 dbt model, 47 data test**. Các lượt trước chuyển sang Cosmos vẫn có artifact `build` theo định dạng cũ.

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
