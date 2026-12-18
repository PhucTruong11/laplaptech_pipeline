# LaplapTech Analytics Pipeline

[**Case study · Từ hành vi so sánh laptop đến 12 bảng Gold**](docs/case-study/README.md) — Câu hỏi sản phẩm, cách tính KPI, kiến trúc ELT và phục hồi khi đối soát lỗi.

Pipeline học Data Engineering: đọc ClickHouse public, nạp PostgreSQL, biến đổi bằng dbt và phục vụ phân tích qua Streamlit. Toàn bộ hệ thống chạy trên Docker local; Airflow điều phối ETL, GitHub Actions kiểm thử code bằng fixture.

**Nếu mới đến repo:** đọc mục 2 để hiểu luồng dữ liệu, làm mục 3 để chạy. Khi đã chạy được, chỉ mở guide đúng với công việc ở mục 4; không cần đọc hết tài liệu trước. Các giới hạn và kế hoạch nâng cấp được ghi riêng để không nhầm với chức năng hiện có.

### Hướng dẫn cho agent

[AGENTS.md](AGENTS.md) chứa quy tắc của dự án và dùng được ngay sau khi clone. Codex đọc trực tiếp. Claude, Gemini, Copilot và Cursor dùng cùng hướng dẫn. Cấu hình riêng trong `.agent-local/` và `.codex/config.toml` được Git bỏ qua.

Nếu muốn liên kết toolkit, chọn checkout tin cậy trên cùng ổ đĩa. Từ gốc repo, chạy trong PowerShell với DE Foundation v1.0.

```powershell
$Toolkit = Read-Host "Thư mục gốc của toolkit"
New-Item -ItemType Directory -Force .agent-local | Out-Null
python -B "$Toolkit/tools/adopt.py" .agent-local --mode link --agent agents --apply
python -B "$Toolkit/tools/adopt.py" .agent-local --mode link --agent agents --check
```

Kỳ vọng `Pending 0`. Đích của `adopt.py` là `.agent-local` để liên kết chỉ nằm trên máy này. Lệnh này chỉ tạo liên kết tới bộ quy tắc. Nếu muốn tự động chọn skill, thêm cách gọi router của máy trước khối tự sinh trong `.agent-local/AGENTS.md`. Khi đổi vị trí toolkit, kiểm tra cả lệnh gọi và đường dẫn trong khối đó. Khi thiếu toolkit, dùng quy tắc dự án. Xem [kết quả thử nghiệm](docs/validation/foundation-trial-2026-12-13.md).

## 1. Hệ thống hiện tại

| Thành phần | Cấu hình |
|---|---|
| Điều phối | Airflow 3.3.2 / LocalExecutor và Cosmos 1.15.1, DAG `laplaptech_pipeline` |
| Lịch | 07:00 và 19:00 giờ Việt Nam · 1 DAG run · tối đa 2 model độc lập cùng chạy |
| Warehouse | PostgreSQL 16, `127.0.0.1:55434/laplaptech_pipeline_dev` |
| Transformation | 31 dbt model: 6 Bronze views, 13 Silver relations, 12 Gold tables |
| Data quality | Source freshness, 47 dbt data tests và đối soát raw → Gold |
| Runtime | Python 3.13, 85 dependency được pin; task UID 10001 |
| Dashboard | Streamlit Docker, 5 tab sử dụng đủ 12 Gold model |
| CI | PostgreSQL fixture, full build/replay và Python/AppTest; không cần nguồn thật |

Xem [kết quả đo trên ClickHouse](docs/validation/streaming-replay-2026-12-16.md) và [danh sách báo cáo theo ngày](docs/guides/testing.md#8-báo-cáo-kiểm-chứng-theo-ngày). Để kiểm tra bản đang chạy trên máy, dùng [verifier](#6-kiểm-tra-hệ-thống).

## 2. Data flow

![Kiến trúc LapLapTech với Airflow, runtime Docker, warehouse PostgreSQL và UI](assets/data-flow.svg)

[Manifest mặc định](docs/plans/cosmos.md) tạo **36 task** gồm 31 model với log và retry riêng cùng 5 task điều phối. Cosmos chạy `dbt run` theo dependency rồi kiểm thử toàn graph. Khi bật lại Docker, xem **Runs** trước khi trigger để tránh nạp lại lượt vừa được scheduler tiếp nhận.

```text
ingest → freshness → transform (31 task theo dependency của dbt)
       → dbt_tests → collect_dbt_results → reconcile
```

- **Raw** nạp lại 5 bảng danh mục, mỗi bảng một giao dịch. Event được đọc theo block và COPY vào PostgreSQL. Loader chọn phiên bản mới nhất của từng ID trên toàn bộ lượt nạp.
- **Silver** dùng cùng lookback mặc định 2 giờ với Raw nhưng tính watermark riêng. Replay bỏ qua event giống hệt trên 18 cột. Freshness kiểm Raw, cảnh báo sau 24 giờ và báo lỗi sau 48 giờ.
- **Gold** được dựng trong schema ứng viên của từng run. Sau khi kiểm đủ 31 model, 47 test và đối soát dữ liệu, runtime cập nhật 12 bảng phục vụ trong một giao dịch. Dashboard đọc một snapshot và cache 5 phút.

### Hiệu năng của DAG 36 task

[Benchmark ngày 16/12/2026](docs/validation/cosmos-36-2026-12-16.md) dùng dữ liệu ClickHouse thật và PostgreSQL riêng. Trung vị ba lượt replay giảm từ **319,2 xuống 184,8 giây** khi cho phép hai model chạy đồng thời và dùng lại cache parse. Bản 8 task đạt 95,2 giây nhưng phải retry cả tầng. Bản mặc định giữ khả năng retry từng model.

### Các đợt thử nghiệm trước đó ngày 16/12/2026

| Phạm vi | Trước | Sau |
|---|---:|---:|
| [Gom task theo tầng](docs/validation/clickhouse-live-2026-12-16.md) · DAG full / replay | 411,56 / 401,41 giây | 218,67 / 119,88 giây |
| [Tối ưu streaming và replay](docs/validation/streaming-replay-2026-12-16.md) · DAG full / replay | 233,102 / 121,660 giây | 159,325 / 95,416 giây |
| Đỉnh RAM ingestion full, đợt 2 | 1.991,9 MiB | 302,6 MiB |
| Đối soát lịch sử, trung vị 5 lượt, đợt 2 | 9,604 giây | 6,016 giây |
| Dựng lại model Silver event, đợt 2 | 18,81 giây | 22,51 giây |

Hai đợt đo riêng trên 800.570 event ClickHouse, mỗi trường hợp DAG chạy một lần. Bản giữa được đo lại. Full A đợt 2 trùng một phần thời gian với một bài test khác. Bốn index chiếm thêm 66,7 MiB. Cả 37 bảng và view khớp checksum, KPI khớp cả 700 ngày.

[Sơ đồ kiến trúc, ingestion, watermark, dbt và cách xử lý lỗi](docs/architecture/data_flow.md) giải thích từng bước bằng Mermaid. Nguồn logo của ảnh tổng quan ở [tool-logos.json](assets/tool-logos.json).

## 3. Chạy nhanh bằng Docker

Cần Git, PowerShell 7, Docker Desktop đang chạy **Linux containers** và credential nguồn ClickHouse public. Runtime đã đóng gói nên không cần tự cài Python/dbt/PostgreSQL trên host để chạy pipeline và dashboard. Hướng dẫn hiện hỗ trợ Windows Docker Desktop; [Docker guide](docs/guides/docker.md) ghi cấu hình RAM/cổng và phạm vi kiểm chứng.

Nếu chưa có repo, mở PowerShell tại thư mục muốn chứa project:

```powershell
git clone https://github.com/PhucTruong11/laplaptech_pipeline.git
if ($LASTEXITCODE -ne 0) { throw 'Clone failed; inspect Git output before continuing.' }
Set-Location -LiteralPath laplaptech_pipeline
```

Nếu đã clone thì chuyển vào **root repo** hiện có, không clone lồng thêm. Tiếp theo:

```powershell
if (-not (Test-Path -LiteralPath '.env')) {
    Copy-Item -LiteralPath '.env.example' -Destination '.env'
}
# Mở .env bằng editor, điền CLICKHOUSE_PASSWORD và lưu trước khi chạy.
.\scripts\Start-LocalStack.ps1 -InitializePlatform
```

`-InitializePlatform` chỉ dùng cho workspace mới/rỗng. Đã có platform thì chạy `.\scripts\Start-LocalStack.ps1` không kèm cờ đó: giữ nguyên cấu hình chung, chỉ cập nhật runtime/config của dự án. Hai login pipeline/dashboard có mật khẩu sinh riêng trong `.env` platform. Không cần tài khoản Neon.

Dataset public vẫn yêu cầu login: `.env.example` đã có host/user/database, còn password phải lấy từ người duy trì dataset/repo. Nếu chưa có credential này thì chưa chạy được ingestion nguồn thật; [testing guide](docs/guides/testing.md) có lựa chọn fixture không cần login ClickHouse.

1. Mở [Airflow](http://localhost:8080), đăng nhập bằng `.env` của **platform**.
2. Unpause `laplaptech_pipeline` và kiểm tra tab **Runs**. Nếu Airflow chưa tạo lượt chạy và bạn muốn kiểm tra ngay, chọn **Trigger** với `full_refresh=false`. Dùng `true` khi cần rebuild Silver incremental từ Raw.
3. Đợi `reconcile` thành công, bật dashboard và mở địa chỉ host mặc định hoặc cổng đã chọn. [Lệnh bật/tắt dashboard](docs/guides/docker.md#bật-tắt-riêng-dashboard) · [Dashboard mặc định](http://localhost:8501).

Dashboard chỉ cần bật khi xem. Tắt riêng dashboard thì Airflow vẫn chạy lịch **07:00 và 19:00 giờ Việt Nam** nếu DAG đang unpaused và warehouse còn chạy. [Lệnh bật/tắt dashboard](docs/guides/docker.md#bật-tắt-riêng-dashboard).

Các lượt thường để `full_refresh=false`. Khi tạm nghỉ, dùng `.\scripts\Set-LocalStack.ps1 -State Off` từ root repo để tắt Airflow, warehouse và dashboard; `-State On` bật lại Airflow/warehouse, dashboard vẫn bật riêng khi cần. Công tắc này tác động đến toàn bộ Airflow dùng chung, nên khi có project khác tham gia cần kiểm tra run của tất cả project trước khi tắt. Khi Docker/laptop tắt, lịch ETL và dashboard dừng; CI không chạy ETL thay Airflow. Named volumes giữ dữ liệu qua stop/recreate. Hướng dẫn đầy đủ và đăng nhập PostgreSQL: [Docker](docs/guides/docker.md).

## 4. Hướng dẫn theo công việc

README là điểm bắt đầu. Mỗi guide là tài liệu tra cứu cho **một việc**, không phải bài đọc bắt buộc theo thứ tự.

| Bạn muốn làm gì? | Hướng dẫn |
|---|---|
| Setup, start/stop, kết nối DB, rebuild và backup | [Docker](docs/guides/docker.md) |
| Giới hạn RAM/CPU, pool dùng chung và thêm project | [Tài nguyên](docs/guides/resources.md) |
| Chạy DAG, đọc logs/Assets, hiểu retry và pool | [Airflow](docs/guides/airflow.md) |
| Run/test/build, source freshness, exposures và dbt docs | [dbt](docs/guides/dbt.md) |
| Điều tra ingestion, replay và backfill có kiểm soát | [Ingestion](docs/guides/ingestion.md) |
| Kiểm tra full system, fixture và regression/CI | [Testing](docs/guides/testing.md) |
| Hiểu Compose, Dockerfiles, mounts và volumes | [Cấu trúc hạ tầng](infra/README.md) |
| Hiểu Airflow/PostgreSQL dùng chung, thêm project, bảo trì và dung lượng ổ | [Kiến trúc platform dùng chung](docs/architecture/shared_platform.md) |

[Roadmap](docs/plans/roadmap.md) phân biệt phần đã kiểm chứng và việc còn mở. [Hướng dẫn Cosmos](docs/plans/cosmos.md) mô tả phát hành manifest, phạm vi retry và cách quay lại luồng cũ.

## 5. Model và giới hạn

| Nhóm | Gold models |
|---|---|
| KPI và hành vi | `gold_daily_site_kpis`, `gold_behavior_funnel_daily`, `gold_user_os`, `gold_search_analytics` |
| Thương hiệu | `gold_brand_interest`, `gold_brand_comparison` |
| Cấu hình/xu hướng | `gold_cpu_trend`, `gold_gpu_trend`, `gold_spec_popularity` |
| Benchmark/pin | `gold_performance_ranking`, `gold_performance_efficiency`, `gold_battery_vs_interest` |

**Today** dùng ngày server nguồn nhận event theo giờ Việt Nam. Một lượt chạy hôm nay vẫn có thể bổ sung event cho các ngày trước. Cộng daily sessions qua nhiều ngày là **session-days**. Funnel đo reach trong cùng session-day, chưa chứng minh thứ tự chuyển đổi. Search volume không tự chứng minh zero-result/product gap.

Raw giữ phiên bản mới nhất theo ID. Nếu event nằm ngoài lookback, cần [backfill theo khoảng](docs/guides/ingestion.md#4-backfill-event-theo-khoảng-thời-gian) khi nguồn còn dữ liệu. Chỉ nạp lại Raw có thể để Silver cũ. Khi event đã hợp lệ bị sửa thành thiếu tên hoặc phiên, cần dựng lại Silver từ Raw rồi đối soát trước khi công bố. Xem [giới hạn và phục hồi](docs/architecture/data_flow.md).

## 6. Kiểm tra hệ thống

Từ root repo, với Python 3.10+ và Docker CLI:

```powershell
python scripts/verify_local_stack.py --output scratch/system-check.json
```

Mặc định verifier kiểm stack và dữ liệu hiện có. Thêm `--run-pipeline` để chạy một lượt incremental và xác nhận artifacts của đúng run. Thêm `--with-dashboard` khi dashboard đã bật. Fixture/reset dùng database `laplaptech_pipeline_test` riêng. [Hướng dẫn kiểm thử](docs/guides/testing.md).

## Dataset attribution

Dataset contributed by **Nguyễn Ngọc Duy Luân (Duy Luân Dễ Thương)** to the [Xóm Data community](https://www.facebook.com/groups/xomdata). Used for educational analytics and portfolio development.

License: [MIT](LICENSE).
