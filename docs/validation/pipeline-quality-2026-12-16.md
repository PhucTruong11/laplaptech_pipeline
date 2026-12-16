# LapLapTech · Đối chiếu trước và sau ngày 16/12/2026

**Lợi ích lớn nhất trên fixture là giảm số lần khởi động dbt.** Full giảm 84,2%, replay giảm 82,2%. Riêng năm bước ingestion và dbt chạy trực tiếp chỉ giảm 5,5%. Với dữ liệu lớn, thời gian truy vấn, đối soát lịch sử và ghi Gold có thể chiếm tỷ trọng cao hơn.

[Bằng chứng JSON theo lượt](pipeline-quality-2026-12-16.json) · [Cách vận hành](../guides/airflow.md) · [Cách kiểm thử](../guides/testing.md)

## A/B trên Docker và Airflow

A là `88400db`. B là mã trong nhánh review. Mỗi bản chạy một lần full trên PostgreSQL 16 riêng mới tạo, rồi replay trên chính DB đó. Dùng cùng pool, giới hạn từng task, DB 1 CPU/512 MiB, 2 dbt threads và cùng fixture ClickHouse cố định tại 09:00 ngày 16/12 giờ Việt Nam. Hai DAG manual dùng mạng riêng, không phát Asset. Số đo theo giây từ metadata Airflow. Thời gian DAG bao gồm khoảng chờ giữa các task. Đây là quan sát từng lượt, chưa đủ để dự báo SLA.

| Bước | Full A | Full B | Replay A | Replay B |
|---|---:|---:|---:|---:|
| Ingestion | 4,73 | 2,90 | 3,59 | 3,16 |
| Freshness | 6,54 | 6,33 | 6,59 | 6,62 |
| Tổng task transform | 239,08 | 21,46 | 215,50 | 21,73 |
| dbt test | 7,88 | 7,70 | 7,56 | 7,50 |
| Collector | 1,97 | 1,45 | 2,06 | 1,49 |
| Reconcile, B gồm cả công bố | 2,11 | 1,83 | 2,09 | 1,61 |
| **DAG** | **284,52** | **44,86** | **258,93** | **46,15** |
| Task đạt | 36/36 | 8/8 | 36/36 | 8/8 |

Cả bốn lượt đạt 31 model và 47 test ngay lần đầu. Các image A/B dùng nền runtime cục bộ, thay mã và nguồn giả. Sau khi bổ sung kiểm tra thứ tự retry và hỗ trợ build thủ công từ Raw, đã build lại bằng Dockerfile chuẩn. Image kiểm chứng bổ sung thiếu module fixture ở lần đầu, Airflow retry sau khi bổ sung module, tổng 169,12 giây. Chạy sạch lần nữa đạt **42,95 giây, 8/8 task**. Hai lượt này tách khỏi A/B. Verifier kiểm task ID, attempt, báo cáo, trạng thái dbt và cgroup cả sáu lượt.

Đầu vào 16 dòng, 15 ID. Raw và Bronze có 15 event, 14 hợp lệ qua Silver, Gold cộng được 14 event trên 4 ngày. Replay đọc 2 dòng của 1 ID và ghi 0 ID ở Raw. Watermark server 1797386400. Sau replay A, full B, replay B và hai lượt xác minh cuối, checksum nội dung 37 bảng/view khớp. Không có schema ứng viên tồn đọng sau thành công.

## Logic cần review

| Mức | Trước | Thay đổi và điều kiện an toàn |
|---|---|---|
| P0 · [Đối soát](../../scripts/run_airflow_stage.py) | Sai ID vẫn có thể giữ tổng ngày đúng | FULL JOIN hai chiều giữa Raw hợp lệ và Silver theo ID, so session, tên và giờ nhận. So thêm pageview, event và phiên phân biệt theo ngày Việt Nam. Đây là lớp kiểm độc lập với test dbt có sẵn. |
| P0 · [Silver](../../dbt/models/silver/silver_user_event_tracking.sql) | dbt ghi lại toàn cửa sổ | Lấy MAX giờ server ở Silver trừ lookback, gồm cả biên. Chọn bản mới nhất mỗi ID rồi EXCEPT trên 18 cột, kể cả NULL. ID trùng trong cửa sổ không được bỏ qua, dbt xóa theo ID và chèn lại bản chuẩn. Lệch cột dừng trước khi ghi. |
| P1 · [Ingestion](../../ingestion/clickhouse_to_postgres.py) | Đọc metadata chi tiết và gom nhóm mọi batch | LIMIT 0 lấy tên cột. Chỉ bỏ groupby khi ID duy nhất sau kiểm tra dữ liệu và chuẩn hóa JSON. Giữ kiểm xung đột cùng version, staging, khóa writer và transaction. |
| P1 · [Điều phối](../../infra/laplaptech/dags/laplaptech_pipeline.py) | 31 task model nối tiếp | Manifest mới chọn 3 task theo tầng 6/13/12 model. dbt sắp dependency trong tầng. [Collector](../../scripts/run_cosmos.py) kiểm ID, trạng thái, SHA, run, attempt, thứ tự và chế độ refresh. Retry tốn cả tầng và phải chạy lại downstream. Manifest cũ giữ 36 task. |
| P1 · Công bố | dbt ghi thẳng từng bảng phục vụ | Runtime tạo Gold ứng viên theo hash run. Kiểm kết quả build, khóa dòng điều phối, từ chối run đã bị thay thế, đối soát, kiểm cột và thay dữ liệu 12 bảng trong một giao dịch. Giữ tên, quyền và snapshot cũ khi rollback. Retry reconcile đã thành công chỉ đọc lại. |
| P2 · [Dashboard](../../streamlit_app/data.py) | 12 cache riêng, tải hết từ khóa | Một snapshot chỉ đọc REPEATABLE READ, cache chung 300 giây. SQL chọn top 25 theo lượt tìm giảm dần rồi từ khóa tăng dần với collation C. Hàm đọc đích danh vẫn trả đủ bảng. |

## Ingestion và dbt trên DB test Docker

PostgreSQL 16 riêng tại loopback, 0,5 CPU và 256 MiB. Script host dùng fixture, ba cặp theo thứ tự AB, BA, AB. Trung vị giây từng bước. Tổng lấy trung vị của tổng từng lượt.

| Bước | A | B |
|---|---:|---:|
| Ingestion đầu | 0,231 | 0,192 |
| Freshness | 2,947 | 2,722 |
| dbt build full | 5,229 | 4,536 |
| Ingestion replay | 0,298 | 0,233 |
| dbt build incremental | 4,728 | 4,667 |
| **Tổng** | **13,093** | **12,372** |

### Loader Raw

Mỗi ô ghi trung vị / p95 theo ms, luân phiên thứ tự A và B, bỏ hai lượt làm nóng mỗi đợt. Kiểm từng dòng kết quả và số ID ghi mỗi lượt. Nhóm đầu gộp ba đợt khi máy có hoạt động khác, nhóm sau gồm hai đợt khi DAG đã xong. Tải host biến động giữa các đợt, chỉ so A với B trong cùng dòng.

| Số dòng / thay đổi | Lượt mỗi bản | A | B |
|---|---:|---:|---:|
| 16 / 0 | 60 | 39,03 / 50,23 | 33,05 / 43,94 |
| 1.000 / 0 | 60 | 61,18 / 72,66 | 55,12 / 87,37 |
| 5.000 / 0 | 60 | 172,48 / 263,35 | 157,16 / 212,43 |
| 5.000 / 500 | 60 | 174,17 / 278,95 | 163,07 / 276,82 |
| 5.000 / 5.000 | 60 | 196,79 / 347,00 | 197,29 / 296,19 |
| 1.000 / 0 sau DAG | 40 | 105,11 / 325,22 | 91,90 / 205,02 |
| 5.000 / 500 sau DAG | 40 | 269,81 / 537,20 | 265,06 / 371,99 |
| 5.000 / 5.000 sau DAG | 40 | 292,34 / 401,39 | 278,07 / 389,06 |

**Chưa có cải thiện đồng đều.** p95 lô 1.000 dòng đầu tăng 20,2%. Trung vị khi thay đổi toàn bộ 5.000 ID gần như ngang nhau. Với lô hỗn hợp, p95 gộp giảm chưa tới 1% trong nhóm đầu, một số đợt riêng lẻ chậm hơn.

### Replay Silver

SQL incremental và DML do dbt biên dịch trên 20.000 dòng tổng hợp. Mỗi lượt khôi phục cùng trạng thái ban đầu. Đo 10 lượt mỗi bản sau hai lượt làm nóng, kiểm ID, phiên bản vật lý xmin, checksum nội dung và watermark. WAL tính theo khoảng LSN của instance, gồm cả chi phí phụ.

| Tình huống | ID ghi A → B | Trung vị ms A → B | WAL byte A → B |
|---|---:|---:|---:|
| Replay y nguyên | 4.801 → 0 | 89,65 → 87,81 | 1.291.216 → 20.132 |
| Sửa 500, thêm 50 | 4.851 → 550 | 101,91 → 89,12 | 1.289.020 → 150.208 |

B vẫn phải đọc cửa sổ và parse JSON. Với replay, lợi ích chủ yếu là bớt ghi. Gold vẫn xây lại và thay dữ liệu 12 bảng trong mỗi run thành công.

## Dashboard trên dữ liệu thật

Chỉ SELECT bằng role dashboard. Đã so nội dung 11 bảng còn lại và cả thứ tự top 25, khớp 12/12. Cache lạnh là xóa cache dữ liệu ứng dụng, không xóa cache PostgreSQL. AppTest đo phía Python, không bao gồm trình duyệt.

| Chỉ số | A | B |
|---|---:|---:|
| Dòng truy vấn từ khóa | 36.349 | 25 |
| Tổng dòng tải | 42.089 | 5.765 |
| Tải lạnh, 10 lượt, trung vị ms | 138,67 | 64,99 |
| Cache nóng, 10 lượt, trung vị ms | 3,19 | 1,94 |
| AppTest mở 5 tab, 5 lượt, trung vị ms | 838,33 | 655,72 |
| Chọn Today, 5 lượt, trung vị ms | 421,40 | 356,45 |

## Kiểm chứng và rủi ro còn lại

- **73/73 test local đạt** gồm PostgreSQL, AppTest, kiểm [rollback và retry](../../tests/test_publication.py). Đã thêm bước CI sau build fixture. Chưa chạy CI GitHub.
- Riêng reconcile bắt **3/8 → 8/8** lỗi cài vào. A bắt sai tổng ngày, thiếu dòng, trùng dòng. B bắt thêm đổi ID, tên, giờ nhận, session, pageview. Cả hai nhận dữ liệu sạch. Không diễn giải 3/8 là tỷ lệ của toàn pipeline.
- [Bộ kiểm tra dữ liệu muộn](../../scripts/assess_late_data.py) ghi nhận 18 ca, 15 hỗ trợ và 3 giới hạn. Bốn lần dbt lỗi có chủ đích gồm backfill cũ, correction cũ, chuyển event hợp lệ thành thiếu session và lệch schema. Đã xác minh khôi phục full refresh. Kiểm biên 7.200 giây, lookback 3 giờ, client time cũ, version cũ, xung đột, trùng và replay không đổi.
- Ngoài lookback cần backfill có giới hạn rồi rebuild. Khi session bị xóa, incremental có thể giữ hàng cũ. Test chặn công bố, cần rebuild. Lệch schema Gold cần migration có review. Run lỗi có thể để lại schema ứng viên để điều tra.
- Chưa đo ghi trên ClickHouse và kho dùng chung, chưa đo chi phí quét lịch sử cùng giao dịch Gold ở quy mô thật. Không đổi lịch hay phát hành runtime. Giữ nguyên quy trình một writer và drain trước recovery. CLI dbt trực tiếp bỏ qua bước publish.
- Khi triển khai, phát hành image và manifest cùng phiên bản theo [runbook](../plans/cosmos.md), kiểm quyền reader, đối chiếu checksum và theo dõi p95. Nếu cần quay lại, dùng cặp image và manifest cũ đã lưu. Không tự phục hồi dữ liệu đã công bố chỉ bằng đổi image.
