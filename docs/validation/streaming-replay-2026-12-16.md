# LapLapTech · Ingestion, đối soát lịch sử và replay Silver

Ngày 16/12/2026 · Nhánh `dev-pipeline-quality` · [Số đo từng lượt và mã băm](streaming-replay-2026-12-16.json)

**Kết quả.** Đỉnh RAM ingestion full giảm 84,8%, còn 302,6 MiB so với mục tiêu dưới 1.024 MiB. DAG full giảm 31,7% và replay giảm 21,6% trong lần đo này. Đối soát toàn lịch sử giảm 37,4% theo trung vị, đạt ngưỡng giảm tối thiểu 30%. Model Silver event replay giảm 21,5% nhưng full build tăng 19,7%.

## 1. So sánh trên Airflow

A là bản làm việc chưa commit ngay trước ba thay đổi này, trên nền `88400db`. Cả A và B đều đã có DAG 8 task, bỏ qua event giống hệt và publish Gold trong một giao dịch. B thêm streaming, tối ưu truy vấn đối soát và đường đọc của Silver incremental. DAG chính đang dùng release khác.

Đơn vị giây, tính từ metadata Airflow. Chạy A full → A replay → B full → B replay. Mỗi bản bắt đầu trên DB trống, replay trên chính DB vừa nạp. Cả hai dùng Docker qua pool Airflow chung và PostgreSQL 16 cô lập, giới hạn 1 CPU và 512 MiB cho PostgreSQL.

| Chỉ số | Full A | Full B | Replay A | Replay B |
|---|---:|---:|---:|---:|
| Ingestion | 67,77 | 29,28 | 7,72 | 4,23 |
| Freshness | 12,03 | 7,64 | 8,06 | 7,32 |
| Bronze | 8,44 | 6,66 | 6,89 | 6,93 |
| Silver | 28,36 | 29,43 | 8,33 | 8,01 |
| Gold ứng viên | 34,53 | 27,58 | 29,36 | 24,03 |
| dbt tests | 50,25 | 38,74 | 41,67 | 30,40 |
| Collector | 3,44 | 2,23 | 1,63 | 1,47 |
| Reconcile và publish | 20,94 | 12,72 | 12,23 | 8,66 |
| Ngoài thời gian task | 7,36 | 5,05 | 5,78 | 4,37 |
| **Tổng DAG** | 233,102 | 159,325 | 121,660 | 95,416 |

Mỗi cột là **một lần chạy**. Lượt full A trùng một phần thời gian với kiểm thử fixture riêng trên máy. Cache, I/O, mạng và khởi động container cũng ảnh hưởng đến chênh lệch. Không dùng các tỷ lệ toàn DAG làm SLA. Các lần lấy checksum và kiểm thử lỗi nằm ngoài thời gian DAG.

| Chỉ số | Full A | Full B | Replay A | Replay B |
|---|---:|---:|---:|---:|
| Đỉnh RAM ingestion, MiB | 1.991,9 | 302,6 | 157,1 | 158,3 |
| Đọc và ghi event, s | 53,418 | 21,948 | 0,869 | 0,074 |
| Số block stream | — | 98 | — | 1 |
| Dòng đọc | 800.570 | 800.570 | 21 | 21 |
| ID ghi vào Raw | 800.570 | 800.570 | 0 | 0 |
| Dòng ghi Silver event | 800.570 | 800.570 | 0 | 0 |
| Model Silver event, s | 18,810 | 22,511 | 1,382 | 1,084 |
| Đối soát ứng viên, s | 15,969 | 8,463 | 9,656 | 6,153 |
| Publish ngoài đối soát, s | 0,471 | 1,286 | 0,162 | 0,156 |
| Dòng chèn Gold phục vụ | 42.089 | 42.089 | 42.089 | 42.089 |

Đỉnh RAM lấy từ `memory.peak` của cgroup ingestion. Thời gian đọc và ghi event gồm xử lý, đối chiếu version và tạo index nếu cần. Dòng ghi Raw chỉ tính bảng event đích. Thời gian publish ước tính từ hàm publish trừ đối soát, cộng commit, có cả tạo/dọn bảng và schema. Không cộng các phép đo lồng nhau vào tổng DAG. Publish full B tăng từ 0,471 lên 1,286 giây, riêng thời gian DROP tăng từ 0,024 lên 1,013 giây trong lượt này. Chi phí này không lặp lại ở replay B (DROP 0,015 giây).

## 2. Chi phí đối soát và Silver khi đo lặp

Đối soát toàn lịch sử trên hai DB sau replay, cùng PostgreSQL. Đảo thứ tự AB/BA từng cặp, bỏ cặp làm nóng rồi lấy trung vị 5 lượt mỗi bản. Các lần này đọc Gold đã công bố. Trong DAG, bước tương ứng kiểm Gold ứng viên trước khi ghi. Trung vị các thành phần có thể không cộng đúng bằng trung vị tổng.

| Thành phần | Trung vị A | Trung vị B | B so với A (%) |
|---|---:|---:|---:|
| Đếm riêng các relation, s | 5,567 | 2,906 | -47,804 |
| Kiểm tra Raw, s | 0,769 | 0,685 | -10,888 |
| So event hai chiều, s | 1,823 | 1,412 | -22,539 |
| Đối soát ngày, s | 1,233 | 0,951 | -22,853 |
| **Tổng đối soát, s** | 9,604 | 6,016 | -37,359 |
| SELECT Silver incremental, ms | 1.214,841 | 737,339 | -39,306 |

Khoảng dao động A từ 9,010 đến 11,897 giây, B từ 5,539 đến 6,642 giây. Trong nhóm đếm riêng ở B, hai truy vấn tốn nhiều thời gian nhất là `public_silver.silver_comparison_event_device` (0,541 giây) và `public_silver.silver_session_funnel` (0,541 giây). Kế hoạch B ghi 6.995 block tạm khi kiểm Raw và 6.603 block khi so theo ngày. Phép ghép ID hai chiều không ghi block tạm.

**Giới hạn của index.** Trong cả 6 kế hoạch B, PostgreSQL dùng index thời gian Silver để tìm MAX nhưng vẫn quét tuần tự Raw. Nhánh Silver đọc theo index ID và loại 800.549 dòng mới lấy được 21 dòng. Bỏ qua ghi lại event chưa loại hết việc đọc lịch sử. Không suy ra số dòng đọc bằng số dòng trả về. Các số dòng ở nút quét song song trong JSON là trung bình mỗi vòng lặp.

Dòng SELECT đo riêng SQL incremental đã biên dịch bằng `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)` theo thứ tự A rồi B, bỏ lượt đầu mỗi bản. Không gồm DML, biên dịch hoặc khởi động dbt. Hàng “Model Silver event” ở mục 1 lấy từ `run_results.json` và phản ánh chi phí thực thi model.

## 3. Ba thay đổi cần review

1. **[Ingestion event](../../ingestion/clickhouse_to_postgres.py)**. Trước đây toàn bộ kết quả nằm trong DataFrame. Nay một truy vấn ClickHouse trả từng block, mỗi block chuẩn hóa kiểu và COPY CSV sang PostgreSQL. Yêu cầu tối đa 16.384 dòng, quan sát lớn nhất 8.192 dòng. NULL khác chuỗi rỗng. ID Int64 nullable tránh đi qua float. Tất cả block dùng chung giao dịch và khóa writer trên bảng. Lần đầu bảng mới chỉ hiện sau commit. Các lần sau dùng staging UNLOGGED. PostgreSQL chọn timestamp nhận lớn nhất mỗi ID trên toàn batch. Nếu nhiều payload khác nhau ở version thắng thì rollback. Version cũ và bản đã khớp duy nhất được bỏ qua. Lỗi ở block cuối không đẩy watermark. Năm bảng danh mục vẫn nạp và commit riêng.
2. **[Đối soát](../../scripts/run_airflow_stage.py)**. Giảm 37 câu COUNT riêng xuống 34. Tổng Raw đi cùng kiểm trùng ID. Tổng Silver và số ngày Gold lấy từ hai tập riêng trước khi ghép theo ngày để tránh nhân số liệu. Giữ đối chiếu hai chiều ID, phiên, tên event, giờ nhận và ba KPI ngày. Trong giao dịch trên máy 1 CPU, tắt JIT và worker truy vấn song song, dùng `work_mem` 32 MiB khi đếm và 64 MiB cho phần kiểm chi tiết. Đây là ngân sách mỗi phép toán, nhiều phép toán có thể dùng RAM đồng thời. [View so sánh thiết bị](../../dbt/models/silver/silver_comparison_event_device.sql) chỉ mang 5 cột cần thiết qua CTE dùng nhiều lần.
3. **[Silver replay](../../dbt/models/silver/silver_user_event_tracking.sql)**. Tạo index thời gian và ID ở Raw lẫn Silver. Thêm cận epoch thô lùi một giây trên Raw để PostgreSQL có thể dùng index, rồi kiểm lại cận timestamp chính xác để giữ đúng phần lẻ. Mỗi tầng vẫn tính MAX riêng và lùi 7.200 giây. Giữ so sánh `EXCEPT` đủ 18 cột kể cả NULL. Chỉ loại bản khớp duy nhất, ID trùng trong cửa sổ vẫn được sửa. Lợi ích mới là giảm công tìm và so sánh, cả A và B vốn đã bỏ qua ghi lại event giống hệt.

**Chi phí và rollout.** Bốn index chiếm 66,7 MiB sau replay B. Lượt full đã bao gồm tạo index. Raw kiểm index khi có batch, Silver tạo index lúc dựng bảng. Kiểm tra index thực tế trước rollout trên bảng cũ và lên lịch full refresh có kiểm soát hoặc migration riêng nếu thiếu. Không tự chạy full refresh trên kho dùng chung.

## 4. Kiểm chứng kết quả

- Nguồn ClickHouse thật, lọc theo giờ nhận server trong `[1736879550, 1797352304)`, tương ứng 15/01/2025 01:32:30 đến trước 15/12/2026 23:31:44 giờ Việt Nam. Giới hạn cố định này dùng riêng cho benchmark. Năm bảng danh mục lấy snapshot hiện tại.
- Mỗi DAG hoàn tất 8 task, freshness đạt, 31 model thành công, 47 test dbt đạt. Tất cả lượt có 800.570 event từ Raw tới tổng Gold, 800.570 ID duy nhất, 90.967 phiên khác nhau, 92.582 lượt phiên theo ngày và 265.526 pageview.
- Truy vấn ClickHouse độc lập nhóm theo ngày Việt Nam, tính count, uniqExact(session_id) và countIf(pageview). So với Gold có 0/700 ngày khác ở cả bốn lượt. So checksum đa tập từng relation bằng MD5 của các hash dòng JSON đã sắp xếp, khớp 37/37 với A full. Raw giữ watermark 1797352303. Cả hai replay đọc 21 event, không ghi lại dòng event ở Raw và Silver. Replay này không có event mới.
- **Atomic Gold** vẫn thay 42.089 dòng trên 12 bảng dù event không đổi. Trên B, đo riêng 5 lượt sau làm nóng, trung vị 0,083 giây (từ 0,072 đến 1,065 giây) gồm commit, loại thời gian đối soát và chuẩn bị ứng viên. Chênh lệch WAL toàn cụm PostgreSQL tạm trong đoạn ghi có trung vị 6,30 MiB. Số này có thể bao gồm ghi nền.
- Cố ý làm sai schema bảng thứ 12 sau khi chuẩn bị ứng viên. Khi lỗi xảy ra, 11 bảng trước đã chèn 41.932 dòng trong giao dịch. Rollback giữ phiên bản cũ trên cả 12 bảng, cờ publish chưa bật và vẫn đủ bảng ứng viên. Thử lại thành công. Phiên REPEATABLE READ đang mở thấy bản cũ, phiên mới sau commit thấy 12 bảng cùng phiên bản mới. Gọi lại cùng run đã publish không đổi phiên bản. Sau thử nghiệm, checksum vẫn khớp, dashboard có SELECT trên 12/12 bảng, không còn schema ứng viên.
- **Fixture PostgreSQL riêng**. 77/77 test Python đạt, dbt full và replay đều đạt 31 model và 47 test. [Test ingestion](../../tests/test_ingestion.py) bao gồm xung đột xuyên block, lỗi cuối stream, schema thay đổi, NULL, dấu nháy và số nguyên lớn. [Test publication](../../tests/test_publication.py) so 37 số đếm với truy vấn độc lập và làm sai dữ liệu dù tổng dòng giữ nguyên. [Mô phỏng nguồn](../../scripts/dev_fixtures.py) đi qua đường stream.
- **Giới hạn**. Trong 18 kịch bản dữ liệu đến trễ, 15 được hỗ trợ và 3 tái hiện giới hạn. Event ngoài lookback cần backfill. Nếu chỉ backfill Raw thì Silver có thể còn cũ. Khi event hợp lệ chuyển thành không hợp lệ, incremental có thể giữ dòng cũ. Các trường hợp này cần phục hồi khoảng nguồn và rebuild phù hợp trước publish. Không coi replay 21 dòng là bằng chứng cho mọi backfill.

Đây là kết quả trên DAG thử nghiệm với kho tạm. Chưa triển khai vào runtime chính hoặc thay lịch chạy.
