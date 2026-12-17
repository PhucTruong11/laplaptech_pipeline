# Kiến trúc Docker và Airflow của LapLapTech

Tài liệu công khai này giải thích cấu hình trong repository: Airflow, task
containers, PostgreSQL, network, volumes và giới hạn tài nguyên. Người clone tạo
stack trên máy của mình theo [Docker guide](../guides/docker.md); không cần truy
cập hạ tầng của người duy trì.

Đọc [data flow](data_flow.md) để hiểu ingestion → dbt → dashboard. Phần chia sẻ
platform cho nhiều project là lựa chọn mở rộng, không phải điều kiện để chạy
LapLapTech. Cấu hình vận hành riêng máy, đăng ký project khác và quy ước nội bộ
được giữ ngoài repo public. [Resource guide](../guides/resources.md) mô tả policy
mẫu đi kèm source.

## 1. Tư duy thiết kế: một control plane, workload riêng

```mermaid
---
config:
  look: classic
---
flowchart TB
    subgraph P[Airflow platform dùng chung]
        UI[API server + UI]
        DP[DAG processor]
        SC[Scheduler + LocalExecutor]
        META[(PostgreSQL metadata<br/>airflow_meta)]
        POOL[Pool platform_memory]
        UI <--> META
        DP --> META
        SC <--> META
        SC --> POOL
    end
    SC --> ENGINE[Docker Engine trên máy]
    ENGINE --> A[Container task LapLapTech<br/>Python + dbt]
    ENGINE --> B[Container task Project B<br/>dependencies riêng]
    A -->|role/database LapLapTech| W[(Một PostgreSQL warehouse<br/>nhiều DB, hiện có LapLapTech)]
    B -.->|role/database Project B khi onboard| W
```

**Control plane** là nơi Airflow đọc DAG, lên lịch, ghi trạng thái và hiển thị UI. **Workload** là code Python/dbt/ML thật của từng project: mỗi project tự đóng image, có DAG ID, môi trường, database/user, config/artifact và resource policy riêng. Scheduler gọi Docker Engine tạo container cho từng task; container task tự xóa sau khi kết thúc. Chia sẻ Airflow không có nghĩa cài mọi thư viện project vào image Airflow.

Node warehouse mô tả **một PostgreSQL instance với database riêng cho từng project**, không phải một container cho mỗi project. Hiện Compose chỉ tạo database LapLapTech; database/user của Project B chỉ tồn tại sau khi onboard. Đây là local platform tin cậy, **không phải cách ly tenant mạnh**: Airflow UI/metadata và Docker Engine là failure domain chung.

## 2. Các thành phần Airflow: cái nào có ở đây?

| Thành phần | Vai trò | Stack hiện tại |
|---|---|---|
| `metadata` PostgreSQL | Lưu DAG runs, task states, users/config Airflow | **Có**; DB `airflow_meta`, volume riêng, không chứa raw/Gold |
| `airflow-init` | Migrate metadata DB, tạo admin ban đầu rồi thoát | **Có**; `Exited (0)` là bình thường |
| `airflow-api-server` | Airflow 3 UI và API, cổng host `127.0.0.1:8080` | **Có**; thay vị trí webserver trong nhiều sơ đồ Airflow cũ |
| `airflow-scheduler` | Quyết định run/task nào sẵn sàng; LocalExecutor chạy task Airflow cục bộ | **Có**; được mount Docker socket để DockerOperator tạo runtime container |
| `airflow-dag-processor` | Parse file DAG được mount read-only | **Có** |
| Cosmos 1.15.1 | Dựng graph task dbt từ manifest của project | **Có** trong image Airflow dùng chung |
| Redis/broker | Hàng đợi phân tán cho CeleryExecutor | **Không dùng** với LocalExecutor |
| `airflow-worker` riêng | Celery worker nhận task từ broker | **Không có**; Docker task container của project **không phải** Celery worker |
| Flower | UI theo dõi Celery workers | **Không có** vì không dùng Celery |
| `airflow-webserver` | Tên service trong nhiều bản/sơ đồ cũ | **Không có**; stack Airflow 3 này dùng `airflow-api-server` |

`LocalExecutor` là cách Airflow thực thi operator process trong môi trường scheduler. `BudgetDockerOperator` sau đó yêu cầu Docker Engine tạo **một container riêng cho workload**. Hai lớp này cùng tồn tại; không cần Celery để chạy task bằng Docker. Platform đặt `parallelism=2` và mặc định `max_active_tasks_per_dag=1`. [DAG LapLapTech](../../infra/laplaptech/dags/laplaptech_pipeline.py) đặt riêng `max_active_tasks=2` khi tất cả model trong manifest 36 task khai báo `lap_model_concurrency: 2`. Mỗi model dùng 2 trong 4 slot của `platform_memory`. Ingestion dùng cả 4 slot. Docker giới hạn RAM và CPU từng container. Các lệnh `docker run` thủ công ngoài Airflow không bị pool chặn.

## 3. Docker: image, container, network, volume

```mermaid
---
config:
  look: classic
---
flowchart LR
    SRC[Source repo + Dockerfile] --> IMG[Image<br/>bản đóng gói code/dependency]
    IMG --> CON[Container<br/>một lần chạy image]
    CON --> NET[Docker network<br/>trao đổi bằng DNS service]
    CON --> VOL[Volume<br/>dữ liệu còn sau stop/recreate]
```

- **Image** là bản đóng gói theo lần build. `airflow-platform:...` chứa Airflow, Docker provider và Cosmos. `laplaptech-runtime:...` chứa ingestion/dbt riêng, còn `laplaptech-dashboard:...` chứa Streamlit. Sửa Python/dbt trong runtime cần build và phát hành lại manifest. Sửa DAG Python đã bind mount thì chờ DAG processor parse. [Quy trình phát hành Cosmos](../plans/cosmos.md).
- **Container** là tiến trình chạy từ image. Airflow/metadata/warehouse là service thường trực khi stack bật. `airflow-init` là one-shot. Container ingest/build/freshness/reconcile chỉ xuất hiện khi task chạy và có `auto_remove='force'`. Container bị xóa **không** xóa volume.
- **Network**: Airflow control plane và metadata dùng Compose network mặc định. Runtime, dashboard, warehouse kết nối qua `laplaptech-lab`; từ container, warehouse là `warehouse-laplaptech:5432`, không phải `localhost`. Đưa project khác vào network chung cho phép kết nối mạng, còn quyền dữ liệu phụ thuộc user/database; network chung tự nó không phải hàng rào bảo mật.
- **Volume**: `airflow-metadata` giữ state Airflow; `airflow-logs` giữ task logs; `laplaptech-lab-warehouse` giữ PostgreSQL data; `laplaptech-lab-config` giữ env runtime read-only; `laplaptech-lab-artifacts` giữ report/dbt artifacts. Bind mount DAG lấy source từ repo, khác với named volume dữ liệu. `stop`/`up` giữ volumes; `down -v` có thể xóa dữ liệu nên không dùng để tắt thường ngày.

Compose [base](../../infra/airflow-platform/compose.yaml) khai báo control plane; [overlay LapLapTech](../../infra/airflow-platform/compose.laplaptech.yaml) thêm image/provider, mount DAG/socket, warehouse và dashboard. Hai file được ghép trong **một Compose project** `airflow-platform`. Repo chỉ cài template vào thư mục mới/rỗng bằng `-InitializePlatform`; platform đã có giữ nguyên Compose/operator/registry/docs khi bootstrap cập nhật runtime. Không commit `.env` thật, database dumps, config volume hay mật khẩu Airflow.

## 4. PostgreSQL nào thật sự dùng chung?

```mermaid
---
config:
  look: classic
---
flowchart TB
    META[(Container metadata<br/>DB airflow_meta)]
    WH[(Container warehouse-laplaptech<br/>PostgreSQL 16)]
    WH --> A[DB laplaptech_pipeline_dev<br/>pipeline + dashboard roles]
    WH -.-> B[DB project_b<br/>user project_b_user<br/>tạo khi onboard]
```

**Cấu hình mặc định trong repo:** một container PostgreSQL `metadata` dành riêng Airflow, một container `warehouse-laplaptech` dành dữ liệu LapLapTech. **Quy ước mở rộng:** tái sử dụng *warehouse instance* cho project tin cậy khác, tạo **database và role riêng**; không tạo thêm metadata DB/Airflow instance cho mỗi project. Project có MySQL/MinIO/ClickHouse đặc thù thì tự quản service riêng và chỉ bật khi cần.

Điểm cần biết trước khi gọi đây là “isolation”: `POSTGRES_USER=laplaptech` trong Compose khởi tạo role quản trị của warehouse. Project mới phải dùng role **không phải superuser** và database riêng; không phát tán credential LapLapTech cho project khác. LapLapTech dùng role laplaptech_pipeline sở hữu bốn schema và role laplaptech_dashboard chỉ SELECT Gold; laplaptech chỉ giữ cho quản trị. Cho đến lúc đó, đây là cách **chia sẻ tài nguyên và quy ước truy cập**, chưa phải biên an ninh production. Các DB vẫn chia CPU/RAM/I/O và cùng ngừng khi warehouse container tắt.

## 5. Onboard một project mới: cái gì chung, cái gì riêng?

| Dùng chung | Project phải có riêng |
|---|---|
| Airflow API/scheduler/DAG processor/metadata | Repo, DAG ID và schedule; prefix Connection/Variable/Asset ID |
| Docker Engine và Airflow pool `platform_memory` | Runtime image/requirements, task limits, secrets/config, artifact path |
| Warehouse PostgreSQL server (nếu phù hợp) | Database, non-superuser role, schema và backup/restore phạm vi project |
| Platform workspace và quy tắc audit | Network/service đặc thù, on/off, healthchecks và tài liệu chạy của project |

Project dùng Cosmos có thể tái sử dụng cùng image Airflow. Mỗi project cung cấp DAG, manifest, runtime có dbt và adapter của mình, cùng cấu hình kết nối và ngân sách task riêng.

Thứ tự triển khai: (1) xây/test project độc lập; (2) tạo DB/role riêng và kiểm quyền không đọc DB khác; (3) đóng runtime image và mount config/artifacts riêng; (4) thêm DAG vào Airflow, đăng ký task trong `resources.json`, dùng `BudgetDockerOperator`; (5) để DAG **paused** khi service nguồn/project chưa bật; (6) thử một run, xem logs, RAM và đối soát; (7) cập nhật README/AGENTS của **project đó**. [Resource guide](../guides/resources.md#5-thêm-project-tiếp-theo) có lệnh và mẫu cấu hình chi tiết. Đừng copy `network_mode='laplaptech-lab'` hoặc credential LapLapTech nguyên xi vào DAG mới; chọn network theo topology của project.

## 6. Bảo trì khi project nằm yên lâu

Không cần nâng version liên tục chỉ để tăng số phiên bản. Một project **đã tắt** vẫn cần biết cách tái tạo: source/lock/image tag, `.env.example`, backup, hướng dẫn start và một fixture smoke test. Khi quay lại sau nhiều tháng, kiểm tra image/dependency/CVE theo đợt, build lại trên môi trường sạch, chạy test/fixture, thử restore backup và chỉ nâng version **từng lớp** (Airflow/provider, Python/dbt, PostgreSQL) khi có lý do. Backup/restore và tương thích major version quan trọng hơn cập nhật liên tục mà không test.

Airflow/warehouse dùng chung tạo ảnh hưởng chéo: trước khi nâng platform, ghi lại DAG đang bật, đợi task của **mọi project** xong, backup metadata và từng DB, kiểm tra Compose + DAG import, rồi thử một run đại diện. Một project đã nghỉ nên pause DAG của nó và dừng service riêng; không phải xóa source hay volume. Nếu muốn lịch chạy khi laptop tắt, local Docker không đáp ứng; cần host thường trực.

## 7. Ổ đĩa: RAM limit không phải disk limit

| Nơi phát sinh | Chính sách hiện tại | Rủi ro |
|---|---|---|
| Docker stdout/stderr log (`json-file`) | `max-size=10m`, `max-file=3` cho Compose services và task DockerOperator | Tối đa xấp xỉ 30 MB/container cho loại log này; nhiều container/image vẫn cộng dồn |
| Airflow task logs | Named volume `airflow-logs` | **Chưa có retention tự động** trong cấu hình repo; tăng theo số run/task |
| dbt reports/logs | Volume `laplaptech-lab-artifacts`, đường dẫn theo run/stage/attempt | **Chưa có retention tự động**; mỗi run tạo artifact mới |
| PostgreSQL data | Metadata và warehouse volumes | Tăng theo dữ liệu, indexes, WAL/metadata history; dừng container không thu nhỏ volume |
| Images, build cache, backup files | Docker Desktop storage và thư mục `backups/` ở workspace | Rebuild/nâng version và backup lặp lại có thể làm đầy ổ |
| `/tmp` trong task container | Container filesystem, task auto-remove khi kết thúc | Dữ liệu tạm thường mất theo container; task lỗi/đang chạy vẫn chiếm dung lượng |

**Kiểm tra trước khi dọn** (PowerShell, không làm thay đổi dữ liệu):

```powershell
docker system df -v
docker volume ls
docker ps -a --size
# Từ root repo, xác định workspace mặc định cạnh repository.
$platformDir = Join-Path (Split-Path -Path (Get-Location).Path -Parent) 'airflow-platform'
Get-ChildItem (Join-Path $platformDir 'backups') -Directory -ErrorAction SilentlyContinue |
    Sort-Object LastWriteTime -Descending | Select-Object -First 10 Name,LastWriteTime
```

`docker system df` không cho biết đầy đủ dung lượng *bên trong* từng named volume; cần đo volume cụ thể khi thấy Docker Desktop phình lên. Chưa có script dọn logs/artifacts theo tuổi trong repo, nên **có nguy cơ đầy ổ nếu chạy lâu**. Đề xuất: đặt hạn giữ logs/artifacts theo số ngày hoặc số run, giữ backup đã kiểm restore, theo dõi dung lượng mỗi tháng và dọn theo **đúng volume/project** sau khi pause DAG, không dùng `docker system prune --volumes` như bước dọn định kỳ. Chính sách retention cần được triển khai và test riêng; hiện tài liệu chỉ nêu cách quan sát, chưa tự xóa dữ liệu.

## 8. Nên đưa gì lên GitHub?

Commit source/template: Compose, Dockerfiles, DAG, `resources.json` mẫu, `.env.example`, kiến trúc, runbook và test. Giữ ngoài Git: `.env` thật, platform workspace vận hành chứa keys, Docker volumes, dumps, task logs/artifacts và file backup. Người clone dùng source trong repo để tạo platform **riêng trên máy họ**; họ không thấy DAG/DB/credential ở Docker Engine của bạn. Cập nhật tài liệu và code platform cùng commit/PR để người đọc không gặp mô tả lệch cấu hình.
