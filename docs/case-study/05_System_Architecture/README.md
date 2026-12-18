# 05 · System architecture và đường công bố dữ liệu

## Hai luồng cần đọc riêng

```mermaid
flowchart TB
  subgraph Control["Điều phối · Airflow dùng chung"]
    DAG["DAG và manifest phát hành"] --> CO["Cosmos dựng phụ thuộc model"]
    CO --> SCH["Scheduler và LocalExecutor"]
    SCH <--> META[("PostgreSQL metadata Airflow")]
    SCH --> OP["BudgetDockerOperator"]
  end
  subgraph Runtime["Container chạy công việc"]
    PY["Ingestion Python"]
    DBT["dbt và adapter PostgreSQL"]
    REC["Thu kết quả và reconcile"]
  end
  OP -.-> PY
  OP -.-> DBT
  OP -.-> REC
  CH[("ClickHouse nguồn")] --> PY
  subgraph WH["PostgreSQL phân tích của LapLapTech"]
    RAW[("raw · 6 bảng")] --> B["public_bronze · 6 view"]
    B --> S["public_silver · 13 model"]
    S --> C["12 bảng Gold ứng viên theo run"]
    C --> T{"Đối soát và transaction"}
    L["lap_control.publication"] <--> T
    T -->|Commit| G[("public_gold · 12 bảng")]
  end
  PY --> RAW
  DBT -.-> B
  DBT -.-> S
  DBT -.-> C
  REC -.-> T
  G --> R["Reader chỉ đọc · một snapshot"]
  R --> UI["Streamlit · 5 tab"]
```

Nét đứt chỉ bước gọi hoặc điều khiển. ClickHouse cung cấp dữ liệu. PostgreSQL phân tích giữ dữ liệu và thực thi SQL của dbt. PostgreSQL metadata giữ trạng thái điều phối. Không dùng metadata Airflow để đối soát doanh số hay số phiên. Các tầng Bronze, Silver và Gold là vùng logic trong một warehouse.

## Một lượt chạy mặc định

[DAG chính](../../../infra/laplaptech/dags/laplaptech_pipeline.py#L93-L132) khai báo 07:00 và 19:00 theo giờ Việt Nam, `catchup=False`, một active run và khởi tạo ở trạng thái pause. Mốc lịch là lúc dự kiến bắt đầu. Lúc có thể đọc số còn phụ thuộc máy, nguồn, thời gian chờ, build, kiểm tra, commit và cache. Giới hạn đồng thời phụ thuộc manifest và slot còn trống.

```mermaid
flowchart LR
  I["ingest"] --> F["freshness"]
  F --> M["transform · 31 model theo DAG dbt"]
  M --> T["dbt_tests"]
  T --> C["collect_dbt_results"]
  C --> R["reconcile và publish"]
  I -.-> A["Raw Asset"]
  R -.-> B["Gold Asset"]
  T -->|Lỗi| H["Giữ Gold đã công bố"]
  R -->|Lỗi trước commit| H
```

- **36 task mặc định** gồm 31 model và 5 task còn lại. 47 data test trong bộ được ghi nhận chạy qua task kiểm thử chung. Số test không phải số task.
- **Cosmos** đọc manifest của release để dựng đồ thị trước khi chạy. [Cấu hình chuẩn](../../../dbt/dbt_project.yml) cho phép hai model đã đủ phụ thuộc chạy đồng thời. Chỉ sửa SQL local chưa chứng minh image và manifest phát hành đã khớp.
- **Asset** mang thông tin task thành công. Raw Asset phát sau ingest, Gold Asset sau reconcile. Quyền đọc dữ liệu mới phụ thuộc giao dịch database.
- **Artifact** tách theo run, stage và attempt. Khi điều tra, đối chiếu cùng run và đúng lần thử. Không ghép kết quả test hôm trước với ứng viên hôm nay.

## Tại sao không để dashboard đọc trực tiếp bảng ứng viên?

Giả sử Gold đang phục vụ bản R1, R2 vừa xây xong bảng KPI ngày nhưng đang lỗi ở bảng hãng. Nếu dashboard đọc thẳng các bảng trong lúc xây, người dùng có thể gặp hai thời điểm khác nhau. Mã [publication_stage và publish_gold](../../../scripts/run_airflow_stage.py#L225-L282) giải quyết bằng một giao dịch tại bước công bố.

```mermaid
sequenceDiagram
  participant D as Dashboard
  participant G as public_gold
  participant P as Publisher
  participant C as Gold ứng viên
  D->>G: Mở snapshot chỉ đọc R1
  P->>P: Khóa dòng điều khiển và kiểm run
  P->>C: Đối soát và kiểm cấu trúc
  P->>G: Thay nội dung 12 bảng trong giao dịch
  alt Có lỗi trước commit
    P->>P: Rollback
    G-->>D: R1 vẫn là bản đã công bố
  else Đạt toàn bộ
    P->>P: Dọn ứng viên, đánh dấu published và commit
    G-->>D: Snapshot đã mở vẫn đọc R1
    D->>G: Lượt đọc mới sau commit và cache miss
    G-->>D: R2
  end
```

R1, R2 là ký hiệu minh họa. Mã thực tế khóa dòng duy nhất của `lap_control.publication` bằng `FOR UPDATE`, so `active` với khóa của run và đối soát ứng viên. Khi bảng phục vụ đã tồn tại, kiểm cột rồi `DELETE` và `INSERT` vào chính bảng đó. Bảng ứng viên được dọn trong cùng giao dịch. Đây là thay nội dung bảng, không có kho lịch sử R1/R2 để tùy ý trỏ về. Khi run mới đăng ký `published=false`, Gold cũ vẫn có thể đọc được.

## Từ commit đến giao diện

[Streamlit](../../../streamlit_app/app.py#L96-L133) dùng năm tab Overview, Brands & hardware, Behavior, Performance và Catalog. [Hàm load_gold](../../../streamlit_app/data.py#L39-L76) đọc cả bộ trong một transaction `REPEATABLE READ, READ ONLY`, cache 300 giây. Một lần đọc nhất quán vẫn có thể trả dữ liệu cũ. Bấm Refresh data đọc lại Gold sau khi xóa cache, không khởi chạy DAG.

Overview lọc ngày theo giờ Việt Nam. `Today` là phần ngày đã được ghi nhận ở server nguồn và đã đi đến Gold. Bộ lọc này không áp tự động lên bảng hãng toàn kỳ. Dashboard lấy top 25 từ khóa theo lượt tìm với quy tắc phá hòa theo từ khóa. Đường xuất riêng theo tên bảng có thể trả đầy đủ bảng. Vì vậy không cộng 25 dòng trên màn hình để suy ra mọi lượt tìm.

### Từ màn hình về đúng bảng

Đối chiếu [exposure dbt](../../../dbt/models/exposures.yml) với [các phép lọc trong app](../../../streamlit_app/app.py#L100-L251). Mỗi tên dưới đây có tiền tố `gold_` trong warehouse.

| Tab | Model | Chi tiết cần kiểm trước khi so số |
| --- | --- | --- |
| Overview | `daily_site_kpis` | Ngày Việt Nam, tổng tử và mẫu sau khi chọn khoảng |
| Brands & hardware | `brand_interest`, `cpu_trend`, `gpu_trend`, `brand_comparison`, `spec_popularity` | Hãng toàn kỳ, xu hướng theo tháng, cặp hãng theo phiên-ngày |
| Behavior | `behavior_funnel_daily`, `search_analytics`, `user_os` | Các bước cộng phiên-ngày trên toàn kỳ, từ khóa chỉ lấy top 25 trên màn hình, OS theo phiên toàn kỳ |
| Performance | `performance_ranking`, `performance_efficiency`, `battery_vs_interest` | Biểu đồ pin và điểm cần cả hai giá trị. Biểu đồ pin và lượt xem loại dòng thiếu giờ pin |
| Catalog | `performance_ranking` và `battery_vs_interest` | Ghép lượt xem theo `laptop_model_id`. Kiểm khóa duy nhất ở hai bên nếu số dòng tăng |

**Ví dụ kiểm độ phủ benchmark.** Muốn biết máy nhiều lượt xem nào chưa đo pin thì bắt đầu từ bảng `gold_battery_vs_interest` đầy đủ và tìm `office_battery_hours IS NULL`, sau đó kiểm catalog và kết quả thử. Biểu đồ pin đã loại chính các dòng cần điều tra. NULL có thể do chưa đo, thiếu ánh xạ hoặc thiếu trường của bản đo được chọn.

[Kiến trúc trong repo](../../../docs/architecture/data_flow.md) · [Hướng dẫn release](../../../docs/plans/cosmos.md) · [Tiếp theo · đường đi của event](../06_Ingestion_And_Modeling/README.md) · [Mục lục](../README.md)
