# Chạy và phát triển dbt

**Dùng khi:** muốn hiểu hoặc sửa SQL model, chạy `build`/`test`/`source freshness`, xem docs/exposure. Người chỉ muốn chạy pipeline từ đầu nên theo [Docker guide](docker.md); Airflow đã gọi dbt giúp bạn.

## 1. dbt làm gì trong project?

dbt đọc SQL/Jinja trong repo, sắp dependency bằng `source()`/`ref()`, gửi SQL đến PostgreSQL và chạy data tests. Nó không kéo dữ liệu ClickHouse; ingestion phải nạp `raw` trước. Lịch chạy và retry do [Airflow](airflow.md) quản lý.

| Tầng | Schema | Materialization hiện tại |
|---|---|---|
| Nguồn | `raw` | 6 bảng do ingestion quản lý |
| Bronze | `public_bronze` | 6 views ánh xạ nguồn |
| Silver | `public_silver` | 12 views + bảng incremental `silver_user_event_tracking` |
| Gold | `public_candidate_<hash>` → `public_gold` | Runtime mới dựng 12 bảng ứng viên rồi công bố sau đối soát. Fixture dùng `public_gold` trực tiếp |

Source hiện có **31 model, 47 data tests, 6 sources và 1 exposure**. Repo pin **dbt Core 1.12.3** và **dbt-postgres 1.11.0**. `dbt source freshness` đo timestamp mới nhất trong bảng event Raw đã nạp. Ngưỡng cảnh báo là 24 giờ, ngưỡng lỗi là 48 giờ.

| Lệnh / khai báo | Vai trò | Khi dùng trong project |
|---|---|---|
| `dbt run` | Tạo/cập nhật các model đã chọn; không chạy data tests | Thử SQL hoặc chạy lại một model khi phát triển |
| `dbt test` | Kiểm tra dữ liệu/model hiện có; không rebuild các model đó | Chạy lại invariant sau khi sửa lỗi hoặc kiểm tra bảng đã build |
| `dbt build` | Build model và chạy tests theo dependency; test error có thể chặn downstream | Recovery, fixture và chế độ legacy; Cosmos tách model và data tests thành các task riêng |
| `dbt source freshness` | Đối chiếu timestamp nguồn với ngưỡng warn/error | Stage `freshness`, trước build; không nằm trong `dbt build` |
| `exposures:` trong YAML | Khai báo ứng dụng/dashboard nào sử dụng các model | Ghi lineage của Streamlit và chọn upstream cần run/test/build |
| `dbt docs generate` / `dbt docs serve` | Sinh/mở tài liệu catalog và lineage, gồm exposure | Học model và xem dashboard phụ thuộc bảng nào |

DAG chạy theo tầng hoặc theo model tùy manifest, sau đó chạy data tests một lượt. Fixture và recovery dùng `dbt build` toàn graph. [Command reference](https://docs.getdbt.com/reference/dbt-commands) · [dbt build](https://docs.getdbt.com/reference/commands/build) · [source freshness](https://docs.getdbt.com/reference/commands/source).

Source cấu hình chuẩn: [`dbt_project.yml`](../../dbt/dbt_project.yml), [`profiles.yml`](../../dbt/profiles.yml), [`sources.yml`](../../dbt/models/sources.yml), [`model_tests.yml`](../../dbt/models/model_tests.yml) và [`dbt/tests/`](../../dbt/tests). Repo chưa dùng package dbt bên ngoài nên không cần bước `dbt deps`.

## 2. Chạy thường ngày qua Airflow

Sau khi [Docker stack](docker.md) đã được dựng:

1. Mở [Airflow](http://localhost:8080), chọn `laplaptech_pipeline`.
2. Xem **Runs** trước khi trigger. Đợi lượt đã đến hạn nếu scheduler vừa nhận việc. Khi cần chạy thêm, chọn `full_refresh=false` cho lượt thường. Chỉ dùng `true` khi cần dựng lại Silver incremental từ Raw.
3. Với [manifest mặc định](../plans/cosmos.md), theo dõi 31 task trong nhóm transform → `dbt_tests` → `collect_dbt_results` → `reconcile` sau ingest và freshness.
4. Mở log task để tìm đường dẫn artifacts, rồi xem dashboard.

Airflow gọi [run_airflow_stage.py](../../scripts/run_airflow_stage.py) cho ingest, freshness và reconcile. Các model, data test và collector gọi [run_cosmos.py](../../scripts/run_cosmos.py). Kiểm `cosmos-summary.json` của đúng release và run, tránh dùng lại kết quả downstream trước lần retry.

Khi sửa SQL hoặc runtime, [phát hành image cùng manifest](../plans/cosmos.md#1-chuẩn-bị-và-phát-hành-runtime) trước khi chạy run mới. Nếu chỉ sửa DAG Python, chờ DAG processor parse và kiểm tra Graph.

## 3. Chạy từng stage bằng Docker

Chỉ dùng khi cần chạy `dbt build` từ Raw đã có. DAG 36 task đã chạy các model và test, nên vận hành hằng ngày không cần build thêm. Trước khi chạy thủ công, ghi lại lịch đang bật, pause các DAG liên quan, đợi toàn platform hết run và task, kiểm tra writer SQL/CLI. Theo quy trình của platform dùng chung, dừng riêng scheduler trong cửa sổ bảo trì và kiểm tra ngân sách RAM. Các lệnh dưới đây không đi qua pool Airflow; chạy tuần tự, trong lúc toàn platform đã drain, để không chiếm thêm ngân sách task. Mẫu stage thủ công dùng tối đa 1 GiB/1 CPU; điều chỉnh theo [policy vận hành](resources.md) khi đổi ngân sách.

Từ **root repo**, sau khi stack/config/artifact volumes đã sẵn sàng:

```powershell
$runId = 'manual-dbt-' + [DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfffZ')
$runtime = @(
    'run', '--rm', '--network', 'laplaptech-lab',
    '--memory', '1024m', '--memory-swap', '1024m', '--cpus', '1', '--pids-limit', '256',
    '-e', 'DBT_THREADS=2', '-e', 'OMP_NUM_THREADS=1', '-e', 'OPENBLAS_NUM_THREADS=1', '-e', 'MKL_NUM_THREADS=1',
    '--mount', 'type=volume,source=laplaptech-lab-config,target=/run/laplaptech,readonly',
    '--mount', 'type=volume,source=laplaptech-lab-artifacts,target=/artifacts',
    '-e', "PIPELINE_RUN_ID=$runId",
    'laplaptech-runtime:local-v1'
)
function Invoke-DbtStage {
    docker @runtime @args
    if ($LASTEXITCODE -ne 0) { throw 'Runtime stage failed; inspect the output before continuing.' }
}
Invoke-DbtStage preflight
Invoke-DbtStage freshness
```

**Checkpoint:** preflight xác nhận `warehouse-laplaptech / laplaptech_pipeline_dev`; freshness không có error. Chỉ tiếp tục build nếu các bước trên đạt:

```powershell
Invoke-DbtStage build
Invoke-DbtStage reconcile
```

Với `dbt build`, kiểm tra đủ 31 model `success` và 47 test `pass` với ID không trùng. dbt có thể trả thêm một dòng `no-op` cho exposure `laplaptech_analytics_dashboard`. Đây là metadata của dashboard. Runtime chỉ cho phép đúng exposure đó ở trạng thái `no-op`, nên 79 dòng có thể hợp lệ nhưng 78 dòng thiếu một test và có một exposure vẫn bị chặn.

Nếu cần rebuild toàn bộ incremental model, dùng `Invoke-DbtStage build --full-refresh` thay cho lệnh build thường. Helper dừng khi stage có exit code khác 0; không chạy tiếp để che lỗi trước. Sau khi đối soát đạt, khởi động lại scheduler nếu đã dừng, kiểm tra health và import rồi khôi phục các lịch đã bật. Nếu `reconcile` lỗi, giữ nguyên artifact và kiểm tra trạng thái publish trước khi [chọn bước chạy lại](../plans/cosmos.md#2-đọc-graph-và-retry).

`--full-refresh` của dbt chỉ xử lý raw hiện có; nó không extract lại mọi event ClickHouse hoặc tự sửa dữ liệu nằm ngoài raw. Backfill xem [ingestion](ingestion.md).

Runtime mới đặt `LAP_GOLD_SCHEMA` cho từng run. `build` thủ công từ Raw cũng đăng ký run cần công bố, vì thế chỉ thực hiện khi không còn writer khác. Dùng cùng `PIPELINE_RUN_ID` xuyên suốt. `reconcile` kiểm đủ 31 model và 47 test, đối soát ứng viên và kiểm schema trước khi giao dịch cập nhật 12 bảng phục vụ được commit.

## 4. Dùng dbt CLI trên máy để học và sửa model

Lệnh dbt trực tiếp bỏ qua bước công bố của runtime. Chỉ thử lệnh ghi trên DB cô lập. Không dùng `dbt run/build` trực tiếp trên warehouse chia sẻ.

Thực hiện từ **root repo** trong terminal PowerShell riêng với Python 3.13. Nếu đã có `.venv`, dùng lại môi trường đó. Trước khi truy vấn dữ liệu hoặc chạy model, dựng [container test và fixture ở mục 3–4](testing.md#3-chuẩn-bị-python-và-postgresql-test-riêng).

```powershell
if (-not (Test-Path -LiteralPath '.venv/Scripts/python.exe')) {
    py -3.13 -m venv .venv
}
$python = '.\.venv\Scripts\python.exe'
& $python -m pip install -r requirements.txt
& $python -m pip check
```

[Profile](../../dbt/profiles.yml) lấy thông tin từ biến môi trường. Ví dụ dưới đây dùng đúng cổng, database và mật khẩu mẫu của container test. Không nạp `.env` của warehouse vận hành. Đóng terminal sau khi thử xong.

```powershell
$env:POSTGRES_HOST = '127.0.0.1'
$env:POSTGRES_PORT = '55435'
$env:POSTGRES_DATABASE = 'laplaptech_pipeline_test'
$env:POSTGRES_USER = 'postgres'
$env:POSTGRES_PASSWORD = 'local_test_only'
$env:POSTGRES_SSLMODE = 'prefer'
$env:LAP_GOLD_SCHEMA = 'gold'
```

Tạo thư mục artifact riêng cho phiên này.

```powershell
$dbt = '.\.venv\Scripts\dbt.exe'
$output = Join-Path (Get-Location).Path ('scratch/dbt-manual-' + [DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfffZ'))
$dbtArgs = @(
    '--project-dir', 'dbt', '--profiles-dir', 'dbt',
    '--target-path', (Join-Path $output 'target'),
    '--log-path', (Join-Path $output 'logs')
)
& $dbt parse @dbtArgs
& $dbt list --resource-type model --output name @dbtArgs
& $dbt debug --project-dir dbt --profiles-dir dbt --log-path (Join-Path $output 'logs')
```

**Checkpoint:** parse/list nhận đúng 31 model; debug kiểm tra profile và kết nối. Parse thành công chưa chứng minh SQL/model đã chạy trên dữ liệu.

Sau khi `dbt debug` xác nhận đúng `127.0.0.1:55435/laplaptech_pipeline_test`, có thể kiểm tra freshness và build trên fixture. Dừng nếu target khác hoặc bước trước thất bại.

```powershell
& $dbt source freshness @dbtArgs
if ($LASTEXITCODE -ne 0) { throw 'Freshness failed; inspect sources.json before build.' }
& $dbt build @dbtArgs
```

Fixture ghi trực tiếp vào `public_gold` trong DB test. Trên warehouse dùng chung, theo [luồng Airflow](#2-chạy-thường-ngày-qua-airflow) hoặc [runtime Docker](#3-chạy-từng-stage-bằng-docker) để giữ bước công bố có kiểm tra.

## 5. Chọn model, rebuild và chạy test riêng

Tiếp tục trong terminal fixture đã kiểm target ở mục 4.

```powershell
# Khi phát triển: chạy một model, rồi kiểm tra dữ liệu của model đó.
& $dbt run --select gold_brand_interest @dbtArgs
if ($LASTEXITCODE -ne 0) { throw 'Model run failed; inspect dbt logs before testing.' }
& $dbt test --select gold_brand_interest @dbtArgs
```

`run` chỉ chạy model đã chọn; upstream phải tồn tại. Dùng `+gold_brand_interest` khi cần chọn thêm ancestors. Hai lệnh trên giúp học riêng từng bước; khi nghiệm thu dùng `build` để model/tests tuân cùng dependency graph:

```powershell
# Xem tập model trước khi chạy: dấu + phía sau lấy downstream.
& $dbt list --select 'silver_user_event_tracking+' --resource-type model @dbtArgs

# Rebuild Silver event và các nhánh downstream từ raw hiện có.
& $dbt build --full-refresh --select 'silver_user_event_tracking+' @dbtArgs

# Sau khi sửa một invariant, chạy riêng test để điều tra.
& $dbt test --select assert_daily_event_counts @dbtArgs
```

`model+` chọn model và descendants; `+model` chọn model và ancestors. Build chọn một nhánh không phải nghiệm thu toàn pipeline. Không cần chạy lại toàn bộ `dbt test` ngay sau một full `dbt build` đã pass, vì build đã chạy data tests. [Graph selection](https://docs.getdbt.com/reference/node-selection/graph-operators).

Ngày/tháng nghiệp vụ dùng `Asia/Ho_Chi_Minh` qua [`business_time.sql`](../../dbt/macros/business_time.sql). Daily KPI và funnel dùng session-day; cộng daily sessions qua nhiều ngày là **session-days**, không phải distinct sessions toàn kỳ. Grain và giới hạn metric xem [data flow](../architecture/data_flow.md).

## 6. Tạo tài liệu dbt và đọc artifacts

Từ phiên CLI mục 4, với database đã có raw/models:

```powershell
& $dbt docs generate @dbtArgs
& $dbt docs serve --host 127.0.0.1 --port 8081 --no-browser @dbtArgs
```

Mở [localhost:8081](http://localhost:8081) để xem lineage/catalog; `Ctrl+C` dừng docs server. Generate tạo tài liệu, không thay lượt build/test. [dbt docs](https://docs.getdbt.com/reference/commands/cmd-docs).

Ảnh đã lưu để tham khảo: [lineage tổng hợp có exposure](../../assets/lineage/laplaptech-dbt-lineage.png) và [DAG xuất từ giao diện dbt](../../assets/lineage/dbt-dag.png). Đây là snapshot; chạy lại `docs generate` để xem graph theo code hiện tại.

| Artifact | Đọc để biết gì? |
|---|---|
| `manifest.json` | Model/source/test/exposure và dependency đã parse |
| `run_results.json` | Kết quả/timing từng resource của build hoặc test |
| `sources.json` | Kết quả freshness và timestamp nguồn |
| `catalog.json`, `index.html` | Catalog/tài liệu do docs generate sinh |
| `logs/dbt.log` | Chi tiết lỗi và SQL thực thi |

Phiên CLI lưu dưới `$output`; task Airflow lưu trên `laplaptech-lab-artifacts` theo đường dẫn trong task log. Không commit target/logs hoặc chép credential vào report.

## 7. Exposures: khai báo phần sử dụng dữ liệu

Exposure mô tả sản phẩm ở cuối lineage. Project có **`laplaptech_analytics_dashboard`**, khai báo trong [`dbt/models/exposures.yml`](../../dbt/models/exposures.yml): type `dashboard`, owner, description, URL tham chiếu và `depends_on` tới đủ **12 Gold model** mà Streamlit đọc.

Đọc YAML theo thứ tự: `name` để định danh → `type` để biết ứng dụng gì → `depends_on` để biết dữ liệu cần có → `owner` để biết ai phụ trách. URL hiện trỏ repository; dashboard chạy ở địa chỉ local trong Docker guide. `maturity: high` là metadata do tác giả khai báo, không phải kết quả tự động kiểm tra chất lượng.

Sau khi có các biến CLI của mục 4, liệt kê exposure và model upstream mà không chạy SQL model:

```powershell
& $dbt list --resource-type exposure --output name @dbtArgs
& $dbt list --select '+exposure:laplaptech_analytics_dashboard' --resource-type model --output name @dbtArgs
```

**Checkpoint:** lệnh đầu thấy `laplaptech_analytics_dashboard`; lệnh sau hiện chọn **29 model upstream, gồm đủ 12 Gold**. Dấu `+` phía trước lấy upstream. Hai Silver model chưa có Gold downstream không tự được chọn chỉ vì cùng project. Đây là kết quả kiểm tra selector, chưa chạy SQL/build hay xác nhận các bảng đã tồn tại.

Chỉ build nhánh dashboard sau khi xác nhận đang kết nối DB fixture theo mục 4.

```powershell
& $dbt build --select '+exposure:laplaptech_analytics_dashboard' @dbtArgs
```

Lệnh trên build/test **các dependency được chọn**. Exposure không tạo table/view, không mở Streamlit, không lập lịch và không tự kiểm tra dashboard có hoạt động hay không; không có lệnh `dbt exposure` để chạy dashboard. Mở docs ở mục 6 để xem exposure trong lineage; chạy AppTest/verifier theo [testing guide](testing.md) để kiểm tra ứng dụng thực tế. Khi app dùng thêm/bớt Gold model, cập nhật cả `depends_on` để tài liệu khớp query thật. [Hướng dẫn exposures của dbt](https://docs.getdbt.com/docs/build/exposures).

## 8. Xử lý lỗi

| Lỗi | Cách kiểm tra |
|---|---|
| Thiếu biến hoặc sai profile | Kiểm `--project-dir dbt`, `--profiles-dir dbt` và các biến của mục 4 bằng `dbt debug` |
| Connection refused | Kiểm container test và cổng 55435 khi chạy ví dụ CLI. Warehouse của Airflow có endpoint riêng |
| `relation raw... does not exist` | Dựng dữ liệu fixture theo [hướng dẫn test](testing.md#4-fixture-full-build-replay-và-python-tests) trước khi chạy SQL |
| Freshness error | Mở `sources.json`, đối chiếu timestamp nguồn; không bỏ kiểm tra để làm run xanh |
| Model/test lỗi và downstream `SKIP` | Sửa resource lỗi đầu tiên; đọc `run_results.json`/`dbt.log`, rồi chạy lại phạm vi cần thiết |
| Sửa SQL nhưng task vẫn chạy code cũ | Đối chiếu tag runtime và SHA manifest theo [hướng dẫn phát hành](../plans/cosmos.md). DAG mount không tự cập nhật code dbt |
| Backfill raw xong nhưng Silver chưa đổi | Dữ liệu có thể ngoài lookback incremental; rebuild nhánh cần thiết và đối soát theo ingestion guide |
