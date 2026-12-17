# Chạy và hiểu DAG Airflow

**Dùng khi:** muốn trigger DAG, đọc trạng thái task hoặc sửa lịch/retry. Nếu chỉ cần bật/tắt Docker, xem [Docker guide](docker.md). [Sơ đồ data flow](../architecture/data_flow.md#1-toàn-hệ-thống-ai-làm-việc-gì) giúp đọc trước phần chi tiết.

## 1. Điều kiện và vai trò

Stack dùng Docker Desktop ở chế độ Linux containers. Kiểm tra năm service nền healthy trước khi chạy DAG. Image Airflow pin **Airflow 3.3.2 / Python 3.13 / LocalExecutor**, Docker provider **4.6.1** và Cosmos **1.15.1**. [Hướng dẫn Docker](docker.md).

| Thành phần | Việc thực hiện |
|---|---|
| API server | UI tại [localhost:8080](http://localhost:8080), API và execution API cho task |
| DAG processor | Import source DAG và lưu định nghĩa vào metadata |
| Scheduler + LocalExecutor | Lập lịch, chạy Airflow task process và gọi Docker Engine |
| Metadata PostgreSQL | Giữ user, DAG/run/task state, Connections/Variables; tách khỏi warehouse |
| BudgetDockerOperator (dựa trên DockerOperator) | Tạo runtime container, thu stdout/stderr và chờ exit code |
| Runtime Python/dbt | Đọc ClickHouse, nạp raw, kiểm tra và biến đổi dữ liệu trong warehouse |

Airflow quản lý thứ tự và trạng thái task; dependency SQL giữa 31 model vẫn do dbt quản lý. Xem [dbt](dbt.md) để chạy/chọn model và [data flow](../architecture/data_flow.md) để hiểu grain/metric.

Manifest quyết định chạy theo tầng hay từng model. Xem [hướng dẫn Cosmos](../plans/cosmos.md) để phát hành và retry đúng phạm vi.

## 2. Source, workspace và cấu hình

Source chuẩn là [`infra/laplaptech/dags/laplaptech_pipeline.py`](../../infra/laplaptech/dags/laplaptech_pipeline.py). Compose mount thư mục DAG này read-only vào `/opt/airflow/dags/laplaptech` của API, scheduler và DAG processor qua `LAPLAPTECH_PROJECT_DIR`.

| Nơi làm việc | Nội dung |
|---|---|
| Root repo `laplaptech_pipeline` | Sửa DAG, ingestion/dbt, Dockerfiles, tests và tài liệu |
| Workspace sibling `airflow-platform` | Compose vận hành, `.env` Airflow keys, diagnostic tùy chọn ngoài DAG mount và backups |

Không copy thêm một file Python cùng DAG ID vào workspace platform. Sửa DAG chỉ cần lưu source rồi đợi processor parse; sửa code ingestion/dbt cần rebuild runtime image.

Các lệnh dưới đây chạy tại **workspace platform**. Từ root repo có thể chuyển vào workspace mặc định:

```powershell
$platformDir = Join-Path (Split-Path -Path (Get-Location).Path -Parent) 'airflow-platform'
Set-Location -LiteralPath $platformDir
```

Nếu setup đã chọn workspace khác, dùng đúng đường dẫn đó. Luôn truyền đủ `compose.yaml` và `compose.laplaptech.yaml`.

## 3. Parse và chạy pipeline

Kiểm tra services, version và DAG import:

```powershell
docker compose --env-file .env -f compose.yaml -f compose.laplaptech.yaml ps
docker compose --env-file .env -f compose.yaml -f compose.laplaptech.yaml exec -T airflow-scheduler airflow version
docker compose --env-file .env -f compose.yaml -f compose.laplaptech.yaml exec -T airflow-dag-processor airflow dags list-import-errors
docker compose --env-file .env -f compose.yaml -f compose.laplaptech.yaml exec -T airflow-scheduler airflow dags list
```

**Checkpoint:** version 3.3.2, không có import error và thấy `laplaptech_pipeline`. UI mở được chưa chứng minh task đã chạy. Đăng nhập bằng `AIRFLOW_ADMIN_USERNAME`/`AIRFLOW_ADMIN_PASSWORD` trong `.env` **platform**, không dùng placeholder `.env.example`.

Trong UI, mở DAG, bật lịch và xem tab **Runs**. Nếu cần chạy ngay và chưa có lượt `Queued` hoặc `Running`, chọn **Trigger**. Các lượt thường để `full_refresh=false`. Chọn `true` khi cần rebuild Silver incremental từ Raw.

CLI tương đương cho một lượt thường, tại workspace platform:

```powershell
$runId = 'manual-' + (Get-Date -Format 'yyyyMMddTHHmmss')
docker compose --env-file .env -f compose.yaml -f compose.laplaptech.yaml exec -T airflow-scheduler airflow dags unpause laplaptech_pipeline
# Xem tab Runs sau khi unpause. Chạy dòng dưới khi cần thêm một lượt manual.
docker compose --env-file .env -f compose.yaml -f compose.laplaptech.yaml exec -T airflow-scheduler airflow dags trigger --run-id $runId laplaptech_pipeline
```

Mỗi run ID phải khác nhau. Khi lịch được bật lại hoặc scheduler khởi động, Airflow có thể tiếp tục lượt đã đến hạn còn chờ. Các run chạy tuần tự. Param của lượt thủ công chỉ áp dụng cho lượt đó.

## 4. Đọc DAG theo ý nghĩa vận hành

Luồng mặc định có 36 task. Nếu Graph hiển thị 8 hoặc 4 task, đối chiếu [mode và release](../plans/cosmos.md) trước khi chọn task để chạy lại.

```text
ingest → freshness → transform (31 task theo model) → dbt_tests → collect_dbt_results → reconcile
```

| Task | Công việc | Timeout / retry |
|---|---|---|
| `ingest` | 5 snapshot riêng và một giao dịch COPY cho toàn bộ các block event | 45 phút, retry 1 lần sau 2 phút |
| `freshness` | `dbt source freshness` | 5 phút; không retry; warn 24 giờ/error 48 giờ |
| `transform.<model>_run` | Một lệnh dbt theo FQN cho mỗi model | Mỗi model 30 phút, retry 1 lần sau 2 phút |
| `dbt_tests` và `collect_dbt_results` | Chạy 47 data test rồi kiểm artifact của từng model/test | Mỗi task 30 phút; không retry tự động |
| `reconcile` | Kiểm ID, phiên, thời gian, pageview, tổng ngày rồi công bố 12 bảng trong một transaction | 10 phút; không retry |

Lịch là **07:00 và 19:00**, timezone `Asia/Ho_Chi_Minh`, với hai cron `0 7 * * *` và `0 19 * * *`. `catchup=False` không tạo mọi lượt bị lỡ và không thay bounded backfill. Khi Docker tắt, scheduler dừng; GitHub CI không chạy ETL thay nó. Bật Docker không tự unpause DAG; lịch chỉ chạy khi DAG đã unpaused.

DAG giữ `max_active_runs=1`. Bản 36 task mặc định đặt `max_active_tasks=2` để hai model độc lập có thể chạy đồng thời. Bản gom tầng và manifest thiếu cờ song song chạy tuần tự. Pool RAM dùng chung `platform_memory=4` nhận task theo trọng số RAM; toàn run có timeout 2 giờ. Các cơ chế này không chặn người tự chạy CLI ngoài Airflow trên cùng warehouse.

Factory `pipeline_stage` dùng `BudgetDockerOperator`, image của release Cosmos, UID 10001. RAM/CPU/slot theo stage lấy từ policy dùng chung: ingest 2048 MiB/2 CPU/4 slot, freshness và reconcile 512 MiB/1 CPU/1 slot, build 1024 MiB/1 CPU/2 slot. Xem [quản lý tài nguyên](resources.md) để thêm project hoặc thay ngân sách. Config volume chỉ đọc; artifact volume cho phép ghi. `mount_tmp_dir=False` tránh cố mount đường dẫn tạm của scheduler vào sibling container. Dataset không truyền qua XCom.

`full_refresh=true` truyền `--full-refresh` cho các model dbt. Silver incremental được dựng lại từ Raw hiện có. Ingestion vẫn dùng snapshot và lookback.

Nếu ingest hoặc freshness thất bại, các tầng transform không chạy. Lỗi build/test chặn công bố Gold. Với runtime mới, các bảng ứng viên nằm ở `public_candidate_<hash>` tới khi công bố thành công. Retry không đảo ngược dữ liệu Raw hay Silver đã commit. Xem [cách chọn phạm vi Clear và xử lý run bị thay thế](../plans/cosmos.md#2-đọc-graph-và-retry).

## 5. Assets, logs và artifacts

| Asset | Được cập nhật khi |
|---|---|
| `LaplapTech raw` | Task ingest success |
| `LaplapTech validated Gold` | Task reconcile success |

Assets ghi metadata dữ liệu sẵn sàng, không chứa dataset. DAG hiện vẫn dùng lịch cron; chưa có consumer DAG nào được lập lịch bằng hai Assets này.

Trong UI, mở đúng **run → task → Logs**; xem try number để phân biệt attempt. Docker task container tự xóa khi kết thúc, nhưng Airflow logs và runtime artifacts vẫn nằm trên named volumes.

Mỗi run có thư mục `/artifacts/<sha256(run_id)[:20]>/` trên volume artifact. Mở đường dẫn chính xác trong log task.

| Task | Đường dẫn trong thư mục run |
|---|---|
| `ingest`, `freshness`, `reconcile` | `<stage>/attempt-<try>-<uuid>/report.json`. Freshness còn có `target/sources.json`. |
| Model dbt | `cosmos/<model-id>/attempt-<try>-<uuid>/report.json` cùng `target/run_results.json`. Với bản 8 task, dùng tên tầng thay cho ID model |
| `dbt_tests` | `cosmos/tests/attempt-<try>-<uuid>/report.json` và `target/run_results.json` trong attempt đó |
| `collect_dbt_results` | `cosmos-summary.json` sau khi xác nhận model/test của đúng release và run |
| `build` ở chế độ legacy | `build/attempt-<try>-<uuid>/report.json` cùng `target/manifest.json` và `target/run_results.json` |

Nếu lỗi xảy ra trước khi container hoặc dbt khởi động, đọc log Airflow để biết lỗi đầu tiên. Các file của attempt đó có thể chưa được tạo.

Kiểm tra log control plane tại workspace platform:

```powershell
docker compose --env-file .env -f compose.yaml -f compose.laplaptech.yaml logs --tail 80 airflow-scheduler airflow-dag-processor airflow-api-server
docker compose --env-file .env -f compose.yaml -f compose.laplaptech.yaml exec -T airflow-scheduler airflow pools list
```

**Checkpoint:** 36 task thành công với manifest mặc định hoặc 8 task với `lap_layer_runs: true`, artifact cùng run ghi đủ 31 model/47 data test và reconcile khớp. Xem [testing guide](testing.md) để nghiệm thu bằng verifier.

## 6. Sửa DAG hoặc runtime an toàn

Sửa DAG tại source trong repo rồi kiểm tra lại import errors. Tránh gọi mạng/truy vấn DB ở top-level file DAG vì processor import lặp lại.

Khi thay runtime/config, cách khuyến nghị là chạy lại bootstrap từ **root repo**:

```powershell
.\scripts\Start-LocalStack.ps1
```

Bootstrap tạm pause mọi DAG đang unpaused trên platform trước active-run check toàn platform, giữ pause suốt build/nạp config, rồi khôi phục trạng thái cũ khi thành công. Nếu còn active run, nó dừng trước cập nhật. Nếu lỗi sau khi bắt đầu cập nhật, DAG giữ paused để sửa lỗi trước khi unpause. Xem [Docker](docker.md) cho rebuild, partial-stack recovery và giữ keys/volumes.

Nếu thao tác thủ công, pause DAG, đợi hết queued/running runs, rồi mới thay runtime/config; chỉ unpause sau khi kiểm chứng. Không đồng thời chạy ingestion ngoài Airflow; [ingestion](ingestion.md) mô tả recovery/backfill có kiểm soát.

## 7. Smoke test tùy chọn và xử lý lỗi

`platform_smoke_test` kiểm control plane bằng `prepare_payload → validate_payload`, truyền dict nhỏ qua XCom, không truy cập warehouse. Nó không cần cho lượt pipeline thường ngày và **không còn nằm trong DAG mount mặc định**. Mẫu được giữ tại `diagnostics/platform_smoke_test.py` của platform, hoặc [template standalone](../../infra/airflow-platform/diagnostics/platform_smoke_test.py). Đưa file ra ngoài DAG folder để Airflow deactive; history được giữ, không purge metadata.

Khi cần kiểm riêng sau một lần nâng cấp, tại **workspace platform**, xác nhận file đích chưa tồn tại rồi opt-in:

```powershell
if (Test-Path -LiteralPath 'dags/platform_smoke_test.py') { throw 'Diagnostic is already deployed; inspect it first.' }
Copy-Item -LiteralPath 'diagnostics/platform_smoke_test.py' -Destination 'dags/platform_smoke_test.py'
```

Đợi parse, trigger manual và kiểm hai task success. Khi xong, pause smoke, đợi không còn active run rồi xóa đúng bản copy `dags/platform_smoke_test.py`; bản diagnostic vẫn ở ngoài mount. Không dùng nút xóa history nếu chỉ muốn gỡ DAG khỏi deployment. Không suy ra smoke kiểm được quyền warehouse, Docker task hoặc dữ liệu raw → Gold; dùng verifier cho các phần đó.

| Triệu chứng | Nơi kiểm tra |
|---|---|
| DAG không xuất hiện/import error | Source mount, `LAPLAPTECH_PROJECT_DIR`, log processor và imports |
| Task queued lâu | Scheduler health, pool, run trước và trạng thái paused |
| Freshness error | `sources.json` và timestamp nguồn; không bỏ kiểm tra để làm run xanh |
| Exit 137 | Đối chiếu OOM/log và RAM từng stage trong [resource policy](resources.md); SIGKILL không luôn là OOM |
| Build/reconcile lỗi | `run_results.json`, stage report, DB target và [dbt guide](dbt.md) |

Nâng Airflow cần pin core/provider/Python tương thích, pause/đợi active runs, backup metadata cùng `.env`, thử migration và restore trên môi trường riêng trước. Không chỉ đổi tag trên metadata đã migrate. Tham khảo [upgrade guide baseline 3.3.2](https://airflow.apache.org/docs/apache-airflow/3.3.2/installation/upgrading.html).

## 8. Có cần thêm DAG, task theo tầng hoặc Assets?

Xem [sơ đồ DAG và hai Asset](../architecture/data_flow.md#14-dag-lịch-dependency-retry-và-assets). Giữ một DAG cho lịch hằng ngày và chọn phạm vi mở rộng theo nhu cầu dưới đây.

| Ý tưởng | Quyết định hiện tại | Điều kiện để mở rộng |
|---|---|---|
| DAG ingestion riêng | Chưa cần; task ingest đã có trong pipeline | Nguồn có lịch/consumer độc lập và đã giải quyết writer coordination |
| Thêm task build raw | Raw được Python nạp, không phải một tầng dbt cần build lại | Chỉ thêm khi có xử lý raw riêng với hợp đồng/kiểm chứng rõ |
| Gom Bronze/Silver/Gold thành ba task | Chỉ khi chủ động bật `lap_layer_runs` và phát hành lại manifest | Chấp nhận retry theo tầng và kiểm tra test toàn graph |
| Một task cho từng model | Mặc định với [Cosmos](../plans/cosmos.md), 31 model có log và retry riêng | Giữ tests đa cha ở cuối graph, resource pool và artifact theo lần thử |
| DAG backfill/recovery manual | Hướng nâng cấp hữu ích sau fixture của [roadmap](../plans/roadmap.md) | Validate start/end và dùng chung writer lock với DAG thường/CLI; max_active_runs của hai DAG riêng không tự chặn nhau |
| Thêm Assets | Giữ hai Assets hiện có | Thêm khi có consumer độc lập cần biết dataset nào đã sẵn sàng; không tạo Asset cho mọi bảng chỉ để tăng số lượng |

Assets hiện là metadata cập nhật khi producer success, không tự thay lịch cron, khóa database hoặc khiến Gold publish atomic. Chưa có DAG nào schedule theo chúng. Sau này có thể cho một DAG báo cáo/ML độc lập consume **validated Gold**, kèm aggregate metadata như run_id, watermark và row count khi có nhu cầu; không đưa credentials/dataset thật vào Asset metadata.

Ưu tiên tiếp theo là xử lý correction làm event mất hiệu lực trong lượt incremental. Có thể cân nhắc alert khi đã cấu hình kênh nhận phù hợp.

Nguồn: [dbt build và dependency order](https://docs.getdbt.com/reference/commands/build), [Airflow Assets](https://airflow.apache.org/docs/apache-airflow/3.3.2/authoring-and-scheduling/assets.html), [deactivation và history](https://airflow.apache.org/docs/apache-airflow/3.3.2/concepts/dags.html#dag-pausing-deactivation-and-deletion).
