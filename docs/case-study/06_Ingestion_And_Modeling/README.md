# 06 · Theo một sự kiện từ ClickHouse tới hai KPI

Giả sử phiên S7 mở trang chi tiết máy 101 lúc 09:00 ngày 20/05 theo giờ Việt Nam. Năm phút sau, server nhận pageview có tên trang gốc `DeviceComparison` và danh sách `[101,101,102]`. Hai máy thuộc hai hãng khác nhau. Đây là ví dụ giản lược với ID giả, không phải payload lấy từ hệ thống.

## 1. Hai loại input, hai cách nạp

| Đầu vào ClickHouse | Đường ghi Raw | Điều giữ được và điều mất |
| --- | --- | --- |
| `brand`, `cpu_model`, `gpu_model`, `laptop_model`, `laptop_benchmark_result` | Mỗi bảng đọc đủ vào DataFrame. Kiểm trước khi thay nội dung, TRUNCATE và ghi lại trong cùng giao dịch của bảng | Có trạng thái hiện tại. Không lưu lịch sử hiệu lực của từng cấu hình. Năm truy vấn không có cùng một snapshot toàn nguồn |
| `user_event_tracking` | Đọc theo mốc nhận, chuẩn hóa từng block, COPY vào staging rồi xét ID trên cả lô | Raw giữ phiên bản thắng theo ID. Các phiên bản cũ bị thay. Việc một ID biến mất ở nguồn không tự tạo thông báo xóa |

Nguồn là ClickHouse qua client Python. Không có bước bắt buộc gọi REST, crawl web, ghi Parquet hay dùng Kafka trong đường chính này. JSON nằm trong payload event. CSV được dùng trong [COPY qua luồng nhập của PostgreSQL](../../../ingestion/clickhouse_to_postgres.py#L322-L369).

[Hàm run_pipeline](../../../ingestion/clickhouse_to_postgres.py#L407-L425) lặp qua năm snapshot trước phần event, kể cả khi truyền khoảng backfill event. Do đó một lần sửa lịch sử hành vi cũng có thể nạp danh mục mới. Nếu cần giữ catalog “đúng như ngày 20/05”, phải có lịch sử tương ứng.

## 2. Từ block đến ID duy nhất

```mermaid
flowchart TD
  A["ClickHouse · SELECT theo mốc nhận"] --> B["Đọc block và chuẩn hóa"]
  B --> S["COPY vào staging trong giao dịch"]
  S --> D["Xét ID qua tất cả block"]
  D --> X{"Cùng ID và mốc mới nhất nhưng khác nội dung?"}
  X -->|Có| R["Báo lỗi và rollback bảng event"]
  X -->|Không| C["So phiên bản thắng với Raw"]
  C -->|Cũ hơn hoặc giống hệt| K["Bỏ qua ghi thừa"]
  C -->|Cùng mốc nhưng xung đột| R
  C -->|Mới hoặc mới hơn| U["Thêm ID hoặc thay dòng cũ"]
  U --> M["Commit bảng event"]
  K --> M
```

Mã [stream_events](../../../ingestion/clickhouse_to_postgres.py#L397-L405) yêu cầu `max_block_size=16384`. Kích thước block thực có thể khác. Khi bảng đích đã tồn tại, staging là bảng UNLOGGED riêng. Lần đầu, bảng mới đóng vai trò staging trong transaction. `normalize_events` kiểm khóa và epoch hữu hạn, chuẩn hóa dict/list trước khi ghi. Chuỗi JSON hỏng vẫn có thể gây lỗi ở SQL phía sau.

[merge_staged và deduplicate_stage](../../../ingestion/clickhouse_to_postgres.py#L261-L321) dùng thời gian server nhận làm tiêu chí ưu tiên. Ví dụ cùng ID 72 có bản 09:05 giống nhau ở hai block, chỉ giữ một. Đọc lại cùng bản khi Raw có đúng một dòng trùng khớp thì bỏ qua. Bản 09:04 đến sau không hạ phiên bản. Bản 09:06 thay dòng cũ. Hai nội dung khác nhau ở mốc mới nhất 09:06 cần xử lý xung đột. Thời gian nhận chỉ là quy ước chọn bản khi chưa có revision độc lập.

## 3. Hai watermark độc lập

Mặc định trong [Python](../../../ingestion/settings.py) và [macro dbt](../../../dbt/macros/event_lookback_seconds.sql) là `INGESTION_LOOKBACK_SECONDS = 7200`. Giá trị khi chạy cần đọc trong report của lượt tương ứng. Cửa sổ bắt đầu **bao gồm** mốc MAX của từng đích trừ lookback. [Truy vấn backfill](../../../ingestion/clickhouse_to_postgres.py#L201-L228) chọn `[start, end)` riêng.

| Giả định cùng ngày, giờ VN | Mốc bắt đầu | Hệ quả |
| --- | --- | --- |
| Trước ingest, MAX Raw = 11:00 | 09:00 | Event đúng 09:00 được đọc lại. 08:59:59 bị bỏ qua ở lượt thường |
| Trước build, MAX Silver = 10:30 | 08:30 | Event đã có trong Raw lúc 08:45 vẫn có thể vào Silver |
| Backfill bổ sung event 08:15 | Ngoài cả hai cửa sổ thường | Dù Raw đã có dòng, incremental Silver vẫn có thể bỏ qua. Cần dựng lại phần phụ thuộc phù hợp |

Hai tiếng là khoảng chồng lùi, không phải độ dài mỗi batch. Nếu nguồn có dữ liệu mới sau MAX, lượt đọc thường còn lấy phần mới đó. Cấu hình 07:00 và 19:00 không khiến mười tiếng ở giữa biến mất. Rủi ro nằm ở bản xuất hiện muộn với **mốc nhận cũ** hoặc sửa đổi nằm ngoài cửa sổ.

## 4. Bronze và Silver biến đổi gì?

- [Bronze event](../../../dbt/models/bronze/bronze_user_event_tracking.sql) là view dùng `source('raw', 'user_event_tracking')`. Các model sau qua `ref()` để tham chiếu và khai báo phụ thuộc. Bronze không sao lưu thêm lịch sử.
- [Silver event](../../../dbt/models/silver/silver_user_event_tracking.sql) là incremental theo `id`. Lọc `event_name` hoặc `session_id` NULL, tách giờ client và server, giữ tên trang nguồn, quy `DeviceComparison` về `CompareDevice`. Kiểm ID máy là số nguyên hợp lệ trước khi dùng. Có ID hợp lệ chưa chắc nối được danh mục.
- Khi incremental, Silver dùng cận epoch thô và điều kiện thời gian chính xác. `ROW_NUMBER` chọn một bản mỗi ID. `EXCEPT` loại dòng giống hệt trong cửa sổ khi đích có một bản. Khi thiếu tên hoặc phiên sau khi nguồn sửa, dòng mới có thể bị lọc trước cập nhật khiến bản cũ còn lại. Đối soát hai chiều giúp phát hiện.
- [Danh mục Silver](../../../dbt/models/silver/silver_laptop_model.sql) chuẩn hóa tên và ghép hãng, CPU, GPU. [Benchmark](../../../dbt/models/silver/silver_laptop_benchmark_result.sql) chọn ID lớn nhất cho từng máy. Không suy luận đây là phép đo đúng thời điểm xem.

## 5. Tra lineage của 13 model Silver

Bảng rút từ các lệnh `ref()` trong 31 model SQL tại commit tham chiếu. Cột cuối chỉ liệt kê **model phụ thuộc trực tiếp**. Ví dụ sửa `silver_session_day` ảnh hưởng trực tiếp KPI ngày và gián tiếp bảng funnel thông qua `silver_session_funnel`.

| Silver | Đọc từ | Model dùng kết quả |
| --- | --- | --- |
| [`silver_brand`](../../../dbt/models/silver/silver_brand.sql) | `bronze_brand` | `gold_brand_comparison`, `gold_brand_interest`, `silver_laptop_model` |
| [`silver_comparison_event_device`](../../../dbt/models/silver/silver_comparison_event_device.sql) | `silver_user_event_tracking` | `gold_battery_vs_interest`, `gold_brand_interest`, `silver_comparison_session_device` |
| [`silver_comparison_session_device`](../../../dbt/models/silver/silver_comparison_session_device.sql) | `silver_comparison_event_device` | `gold_brand_comparison` |
| [`silver_comparison_sort_event`](../../../dbt/models/silver/silver_comparison_sort_event.sql) | `silver_user_event_tracking` | Không có model SQL nào tham chiếu trực tiếp |
| [`silver_cpu_model`](../../../dbt/models/silver/silver_cpu_model.sql) | `bronze_cpu_model` | `silver_laptop_model` |
| [`silver_device_traffic_event`](../../../dbt/models/silver/silver_device_traffic_event.sql) | `silver_user_event_tracking` | Không có model SQL nào tham chiếu trực tiếp |
| [`silver_gpu_model`](../../../dbt/models/silver/silver_gpu_model.sql) | `bronze_gpu_model` | `silver_laptop_model` |
| [`silver_laptop_benchmark_result`](../../../dbt/models/silver/silver_laptop_benchmark_result.sql) | `bronze_laptop_benchmark_result` | `gold_battery_vs_interest`, `gold_performance_efficiency`, `gold_performance_ranking` |
| [`silver_laptop_model`](../../../dbt/models/silver/silver_laptop_model.sql) | `bronze_laptop_model`, `silver_brand`, `silver_cpu_model`, `silver_gpu_model` | `gold_battery_vs_interest`, `gold_brand_comparison`, `gold_brand_interest`, `gold_cpu_trend`, `gold_gpu_trend`, `gold_performance_efficiency`, `gold_performance_ranking`, `gold_spec_popularity` |
| [`silver_session_activity`](../../../dbt/models/silver/silver_session_activity.sql) | `silver_user_event_tracking` | `gold_user_os` |
| [`silver_session_day`](../../../dbt/models/silver/silver_session_day.sql) | `silver_user_event_tracking` | `gold_daily_site_kpis`, `silver_session_funnel` |
| [`silver_session_funnel`](../../../dbt/models/silver/silver_session_funnel.sql) | `silver_session_day` | `gold_behavior_funnel_daily` |
| [`silver_user_event_tracking`](../../../dbt/models/silver/silver_user_event_tracking.sql) | `bronze_user_event_tracking` | `gold_battery_vs_interest`, `gold_brand_interest`, `gold_cpu_trend`, `gold_gpu_trend`, `gold_search_analytics`, `gold_spec_popularity`, `silver_comparison_event_device`, `silver_comparison_sort_event`, `silver_device_traffic_event`, `silver_session_activity`, `silver_session_day` |

Hai model không có model SQL dùng tiếp trong danh sách này vẫn có thể được truy vấn riêng hoặc dùng khi kiểm tra. Trước khi bỏ, đối chiếu cả manifest, test, số quan hệ kỳ vọng và consumer ngoài dbt.

## 6. Trở lại phiên S7

| Sau bước | Kết quả phải thấy trong ví dụ |
| --- | --- |
| Silver event | 2 ID pageview, một chi tiết, một trang so sánh đã chuẩn hóa |
| `silver_session_day` | 1 phiên-ngày, 2 pageview, hai cờ chi tiết và so sánh cùng đúng |
| `silver_comparison_event_device` | 2 cặp event × laptop. ID 101 lặp trong mảng được loại |
| `silver_comparison_session_device` | 2 máy trong cùng phiên-ngày |
| `gold_daily_site_kpis` | Nếu chỉ có S7, tử và mẫu đều 1, tỷ lệ 100% |
| `gold_brand_comparison` | 1 cặp hãng chéo khi cả hai máy nối được đúng catalog |

Nếu 102 mất ánh xạ catalog, phiên-ngày vẫn có thể đạt cả hai bước trong khi cặp hãng biến mất. Đây là lý do kiểm tỷ lệ ID nối được trước khi suy diễn thị hiếu thay đổi. Xem [từ điển toàn bộ Gold](../03_Grain_And_Metrics/README.md).

[Tiếp theo · chất lượng và phục hồi](../07_Quality_And_Recovery/README.md) · [Mục lục LapLapTech](../README.md)
