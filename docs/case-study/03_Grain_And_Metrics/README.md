# 03 · Grain, khóa và 12 bảng Gold

**Quy tắc đọc bảng.** Viết thành câu “một dòng đại diện cho … tại …”. Sau mỗi JOIN kiểm lại khóa đó. Trong case này, một event có thể đề cập nhiều máy, một phiên có thể xuất hiện nhiều ngày và một máy có thể có nhiều bản benchmark.

## Hai nhánh cùng xuất phát từ Silver event

```mermaid
flowchart TD
  E["Event · id"] --> S["session_id × ngày VN"]
  S --> K["KPI theo ngày"]
  S --> F["Reach từng bước theo ngày"]
  E --> D["Trang chi tiết × ID laptop"]
  E --> X["Event so sánh × laptop"]
  X --> Y["Session-day × laptop"]
  Y --> P["Cặp máy trong phiên-ngày"]
  P --> B["Cặp hãng không hướng"]
  D --> A["Hãng × phiên toàn kỳ"]
  X --> A
  A --> I["Tổng theo hãng"]
```

[Quy tắc ngày](../../../dbt/macros/business_time.sql) lấy thời điểm server nguồn nhận theo `Asia/Ho_Chi_Minh`. [Cờ phiên-ngày](../../../dbt/models/silver/silver_session_day.sql) được tính bằng phép “có ít nhất một”. Tập phiên của ngày gồm cả phiên có event hợp lệ nhưng thiếu pageview. `has_select_compare` bao gồm cả click trên trang chi tiết theo quy tắc hiện có. Vì thế tên bước chưa đủ làm bằng chứng về một nút cụ thể.

## Từ điển Gold

| Bảng và mã nguồn | Một dòng | Cách dùng và giới hạn |
| --- | --- | --- |
| [`gold_daily_site_kpis`](../../../dbt/models/gold/gold_daily_site_kpis.sql) | Ngày nhận tại Việt Nam | Đếm event, pageview, phiên và giao hai tập. Cộng phiên qua ngày thành session-days |
| [`gold_behavior_funnel_daily`](../../../dbt/models/gold/gold_behavior_funnel_daily.sql) | Ngày nhận tại Việt Nam | Đếm phiên đạt từng bước độc lập. Không lấy bước sau chia bước trước để gọi là chuyển đổi |
| [`gold_brand_interest`](../../../dbt/models/gold/gold_brand_interest.sql) | Brand ID có sản phẩm trong danh mục | Phiên phân biệt toàn kỳ theo hãng, có thể tham gia nhiều hãng. Tỷ lệ cần cùng hãng |
| [`gold_brand_comparison`](../../../dbt/models/gold/gold_brand_comparison.sql) | Cặp brand ID sắp tăng, cho phép trùng hãng | Đếm cặp máy trong cùng phiên-ngày. Tách số cặp, số phiên và số phiên-ngày |
| [`gold_cpu_trend`](../../../dbt/models/gold/gold_cpu_trend.sql) | Tháng × tên CPU × tên hãng | Lượt xem chi tiết nối danh mục hiện tại, loại CPU trống |
| [`gold_gpu_trend`](../../../dbt/models/gold/gold_gpu_trend.sql) | Tháng × tên GPU × tên hãng | Lượt xem chi tiết có tên GPU. Không suy ra nhu cầu mua |
| [`gold_spec_popularity`](../../../dbt/models/gold/gold_spec_popularity.sql) | Tên CPU × GPU × cỡ màn hình × dung lượng pin | Số mẫu được xem trong nhóm, không phải tất cả mẫu đang bán. Grain không có RAM |
| [`gold_performance_ranking`](../../../dbt/models/gold/gold_performance_ranking.sql) | Laptop đang active | Xếp hạng điểm và pin. LEFT JOIN có thể giữ máy thiếu benchmark, kiểm giá trị trước khi dùng thứ hạng |
| [`gold_performance_efficiency`](../../../dbt/models/gold/gold_performance_efficiency.sql) | Laptop active, visible, có điểm đa nhân phù hợp | So điểm theo khối lượng hoặc dung lượng pin. Kiểm mẫu số và phạm vi lọc trước khi đối chiếu bảng ranking |
| [`gold_battery_vs_interest`](../../../dbt/models/gold/gold_battery_vs_interest.sql) | Laptop đang active | Ghép lượt xem và so sánh với benchmark. Tương quan chưa xác nhận pin làm tăng lượt xem |
| [`gold_search_analytics`](../../../dbt/models/gold/gold_search_analytics.sql) | Từ khóa đã trim và chuyển chữ thường | Lượt tìm và phiên toàn kỳ, bỏ từ trống. Không có số kết quả trả về |
| [`gold_user_os`](../../../dbt/models/gold/gold_user_os.sql) | OS × loại thiết bị truy cập | Phiên toàn kỳ. Lấy giá trị đầu tiên không rỗng cho từng thuộc tính theo thời gian rồi ID |

## Hai cột cùng tên nhưng khác nghĩa

**`gold_daily_site_kpis.comparison_rate_pct`** lấy số phiên-ngày có pageview ở cả hai trang chia số phiên-ngày có pageview chi tiết, nhân 100. Khi tổng hợp nhiều ngày, cộng mỗi vế rồi chia. Ngày có 1/1 và ngày có 1/9 cho kết quả kỳ là 2/10 = 20%. Trung bình hai tỷ lệ ngày khoảng 55,56% trả lời một câu hỏi khác.

**`gold_brand_interest.comparison_rate_pct`** dùng phiên toàn kỳ theo hãng. Cần có lượt xem chi tiết và tương tác so sánh quy được về hãng đó. Tập tương tác gồm chọn, thêm, một số thao tác biểu đồ và pageview so sánh có ID máy theo [quy tắc tách ID](../../../dbt/models/silver/silver_comparison_event_device.sql). Không bắt buộc cùng ngày, cùng máy hay theo thứ tự.

Ví dụ một phiên xem máy 101 hãng X lúc 23:59 và thêm máy 102 cùng hãng X vào so sánh lúc 00:01 hôm sau, không có pageview so sánh. Tại KPI ngày đầu, mẫu chi tiết là 1 và tử là 0. Ngày sau không có mẫu chi tiết nên tỷ lệ là NULL. Với riêng phiên đó, tỷ lệ theo hãng X là 100%.

## SQL đối chứng · grain phiên-ngày

Dữ liệu giả lập đã chuẩn hóa tên trang, chỉ gồm pageview và giờ UTC. `B` vào trang so sánh trước khi xem chi tiết. `C` qua nửa đêm Việt Nam. `D` có hai mốc bằng nhau. `E` chỉ vào trang so sánh. SQL DuckDB này kiểm nghĩa chỉ số và bổ sung phép đo thứ tự để so sánh.

```sql
WITH events(session_id, ts, page_name) AS (
  VALUES
    ('A', TIMESTAMPTZ '2026-05-20 09:00:00+00', 'DeviceDetail'),
    ('A', TIMESTAMPTZ '2026-05-20 09:01:00+00', 'CompareDevice'),
    ('B', TIMESTAMPTZ '2026-05-20 10:00:00+00', 'CompareDevice'),
    ('B', TIMESTAMPTZ '2026-05-20 10:02:00+00', 'DeviceDetail'),
    ('C', TIMESTAMPTZ '2026-05-20 16:59:00+00', 'DeviceDetail'),
    ('C', TIMESTAMPTZ '2026-05-20 17:01:00+00', 'CompareDevice'),
    ('D', TIMESTAMPTZ '2026-05-20 11:00:00+00', 'DeviceDetail'),
    ('D', TIMESTAMPTZ '2026-05-20 11:00:00+00', 'CompareDevice'),
    ('E', TIMESTAMPTZ '2026-05-20 12:00:00+00', 'CompareDevice')
), sessions AS (
  SELECT CAST(ts AT TIME ZONE 'Asia/Ho_Chi_Minh' AS DATE) AS vn_day,
         session_id,
         MIN(CASE WHEN page_name = 'DeviceDetail' THEN ts END) AS first_detail,
         MAX(CASE WHEN page_name = 'CompareDevice' THEN ts END) AS last_compare
  FROM events GROUP BY 1, 2
), totals AS (
  SELECT vn_day, COUNT(*) AS session_days,
         COUNT(first_detail) AS details, COUNT(last_compare) AS comparisons,
         COUNT(*) FILTER (WHERE first_detail IS NOT NULL AND last_compare IS NOT NULL) AS both_pages,
         COUNT(*) FILTER (WHERE last_compare > first_detail) AS ordered_pairs
  FROM sessions GROUP BY vn_day
)
SELECT *, 100.0 * both_pages / NULLIF(details, 0) AS reach_pct
FROM totals ORDER BY vn_day
```

| Ngày VN | Phiên-ngày | Chi tiết | So sánh | Cả hai | So sánh sau chi tiết | Reach |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 20/05 | 5 | 4 | 4 | 3 | 1 | 75% |
| 21/05 | 1 | 0 | 1 | 0 | 0 | NULL |

Chỉ phiên `A` thỏa. Có 5 session ID nhưng 6 phiên-ngày. Tỷ lệ có so sánh sau chi tiết là 1/4 = 25%. Hiệu quả của nút vẫn chưa biết. Dùng MAX thời gian so sánh để kiểm sự tồn tại của ít nhất một lần muộn hơn. Muốn đo thời gian chờ, tìm [lần đầu sau chi tiết](https://github.com/PhucTruong11/DE-Journey/blob/fef367464845ac501a26ee1882e0f8e47e5692e5/01_Foundation/02_SQL/manual/07_ordered_funnel_and_cohorts.md).

## Cặp hãng và rủi ro nhân dòng

Một phiên-ngày có event e1 mang `[101,101,102]` và e2 mang `[103]`. 101 và 102 thuộc X, 103 thuộc Y. Sau khử lặp theo **event × máy**, còn ba dòng. [Gom theo phiên-ngày × máy](../../../dbt/models/silver/silver_comparison_session_device.sql) rồi self JOIN với ID máy trái nhỏ hơn phải cho ba cặp. X–X có 1 cặp, X–Y có 2 cặp, mỗi nhóm có đúng 1 phiên-ngày. Không event nào chứa đồng thời X và Y.

Nếu câu hỏi đổi thành “hai hãng được đặt cạnh nhau trong cùng thao tác”, giữ `event_id` khi tạo cặp và loại hành động không đại diện cho thao tác đó. Cần đổi grain trước khi cân nhắc đổi engine.

[Tiếp theo · chọn stack](../04_Tech_Stack/README.md) · [Mục lục LapLapTech](../README.md)
