# LapLapTech · Benchmark ClickHouse thật ngày 16/12/2026

**Full giảm 192,89 giây (46,9%). Replay giảm 281,53 giây (70,1%).** Phần lớn thời gian tiết kiệm được đến từ gom 31 task model thành ba tầng. Full ingestion chậm hơn 16,35 giây và sát trần RAM. Đối soát mới tốn thêm thời gian, nhưng cập nhật 12 bảng Gold chỉ chiếm dưới 0,4 giây mỗi lượt DAG đã đo.

[Số đo từng lượt và SHA](clickhouse-live-2026-12-16.json) · [So với kết quả thử nghiệm giả lập](pipeline-quality-2026-12-16.md) · [Quy trình vận hành](../guides/airflow.md)

## Điều kiện so sánh

- A là `88400db`. B là bản chưa commit trên `dev-pipeline-quality`. Hai DAG thủ công độc lập, cùng Airflow và ngân sách, không phát Asset. Mỗi bản nạp từ đầu vào DB mới rồi replay ngay trên DB của bản đó. Chạy tuần tự A trước B, không chạy song song. Đã xác minh SHA manifest, task ID, attempt, cgroup, freshness, 31 model và 47 test ở cả bốn lượt.
- PostgreSQL 16 trên Docker riêng, 1 CPU, 512 MiB, không swap. Kho dùng chung có giới hạn khác. Task ingestion 2 CPU/2.048 MiB, dbt 1 CPU/1.024 MiB, 2 thread, reconcile 1 CPU/512 MiB. Cùng pool Airflow và giới hạn một writer.
- Đọc ClickHouse thật cả bốn lượt. Bộ đo giới hạn event theo giờ server trong khoảng nửa mở `[1736879550, 1797352304)`, từ 01:32:30 ngày 15/01/2025 đến hết 23:31:43 ngày 15/12/2026 theo giờ Việt Nam. Năm bảng danh mục đọc snapshot đầy đủ. Cửa sổ replay tính từ watermark server trừ 7.200 giây. Đã so checksum để kiểm soát thay đổi nguồn giữa các lần đọc.
- Chỉ có **một lượt DAG cho mỗi ô**. Các lượt có thể khác về cache, tải máy, mạng và thứ tự chạy. Đo lặp riêng phần đối soát và publish trên cùng dữ liệu để đánh giá chi phí đó. Không dùng các kết quả này làm SLA hoặc kết luận nhân quả về tốc độ loader.

## 1. Thời gian toàn pipeline trên Airflow

Đơn vị giây. Tổng DAG lấy từ thời điểm bắt đầu và kết thúc trong metadata. Dòng ngoài các task gồm cả thời gian chờ điều phối. Không cộng thời gian kiểm tra độc lập sau DAG.

| Chỉ số | Full A | Full B | Replay A | Replay B |
|---|---:|---:|---:|---:|
| Ingestion | 59,21 | 75,56 | 10,15 | 6,61 |
| Source freshness | 10,55 | 10,58 | 10,39 | 8,12 |
| Transform, tổng các task | 263,82 | 72,48 | 290,70 | 51,18 |
| dbt tests | 43,26 | 38,86 | 52,79 | 35,32 |
| Collector | 2,06 | 1,72 | 3,47 | 1,47 |
| Reconcile, B gồm cả publish | 9,73 | 13,09 | 11,69 | 12,78 |
| Ngoài thời gian các task | 22,93 | 6,38 | 22,22 | 4,40 |
| **Toàn DAG** | 411,56 | 218,67 | 401,41 | 119,88 |
| Task thành công | 36 | 8 | 36 | 8 |
| Tổng số lần thử | 36 | 8 | 36 | 8 |

Tổng transform giảm 191,34 giây ở full và 239,52 giây ở replay. Khi gom model, dbt có thể dùng hai thread trong tầng và giảm số lần khởi động container. Kết quả đo bao gồm cả hai tác động. Đổi lại, retry một model có thể buộc chạy lại cả tầng.

## 2. Ingestion, Raw và Silver

| Chỉ số | Full A | Full B | Replay A | Replay B |
|---|---:|---:|---:|---:|
| Đọc event, giây | 11,576 | 7,495 | 0,503 | 0,547 |
| Nạp event, giây | 36,262 | 57,788 | 0,396 | 0,368 |
| Trong đó chuẩn hóa và chọn version, giây | 2,178 | 2,019 | 0,020 | 0,011 |
| Đỉnh RAM task, MiB | 1.964,8 | 2.010,0 | 157,4 | 157,4 |
| Dòng event đầu vào | 800.570 | 800.570 | 21 | 21 |
| ID ghi vào Raw | 800.570 | 800.570 | 0 | 0 |
| ID không đổi bỏ qua ở Raw | 0 | 0 | 21 | 21 |
| Dòng ghi vào Silver event | 800.570 | 800.570 | 21 | 0 |
| Model Silver event, giây | 17,72 | 22,91 | 1,72 | 5,01 |

- B đọc event nhanh hơn ở lượt full, nhưng nạp vào PostgreSQL lâu hơn. Đỉnh RAM B chỉ còn khoảng **38 MiB** dưới giới hạn. Việc nạp toàn bộ lịch sử vào DataFrame là rủi ro cần xử lý trước khi khối lượng tăng.
- Replay không có event mới. Raw đã bỏ qua 21 ID ở cả hai bản. Silver A ghi 21 dòng, B ghi 0, đã xác nhận bằng cả dbt và phiên bản vật lý PostgreSQL. Mức tiết kiệm ghi trên cửa sổ thật nhỏ hơn nhiều so với fixture 4.801 dòng.
- Model Silver event trên B chạy lâu hơn ở cả hai lượt. Riêng replay, so sánh thêm trên cửa sổ nhỏ có thể tốn hơn chi phí ghi 21 dòng. Số đo model bao gồm thời gian thực thi trong dbt với mức song song khác nhau, chưa cô lập nguyên nhân. Chưa thử riêng trường hợp incremental có dòng mới.

## 3. Chi phí đối soát và công bố trong DAG

| Chỉ số | Full A | Full B | Replay A | Replay B |
|---|---:|---:|---:|---:|
| Kiểm kết quả build | — | 0,009 | — | 0,009 |
| Đếm 37 relation | 4,921 | 5,933 | 6,192 | 5,705 |
| Kiểm trùng và điều kiện Raw | 0,629 | 0,889 | 0,888 | 0,756 |
| So ID và thuộc tính hai chiều | — | 2,195 | — | 1,978 |
| So KPI ngày | 0,815 | 1,217 | 0,866 | 1,407 |
| Đối soát trong code | 6,392 | 10,252 | 7,998 | 9,864 |
| Dòng xóa ở Gold phục vụ | — | 0 | — | 42.089 |
| Dòng chèn ở Gold phục vụ | — | 42.089 | — | 42.089 |
| Giao dịch publish ngoài đối soát, gồm commit | — | 0,278 | — | 0,346 |
| Trong đó commit, ms | — | 21,44 | — | 37,14 |
| Task reconcile tính cả startup | 9,733 | 13,089 | 11,688 | 12,777 |

Các dòng thành phần nằm bên trong tổng, không cộng lại lần hai. A ghi thẳng Gold trong dbt nên không có bước publish riêng. B đã dựng bảng ứng viên trong transform. Chi phí publish bên trên là thời gian `publish_gold` trừ `reconcile_snapshot` rồi cộng thời gian commit, gồm kiểm khóa, cấu trúc cột, xóa, chèn và dọn ứng viên. Phần đối soát chạy trong cùng giao dịch, do đó thời gian giữ khóa điều phối dài hơn thời gian sao chép bảng.

## 4. Đo lặp trên cùng DB sau replay B

DAG chẩn đoán chạy qua cùng pool, dùng ngân sách của reconcile. Sau một cặp làm nóng, chạy xen kẽ AB và BA năm cặp trên cùng snapshot dữ liệu đã công bố. Giá trị dưới đây là trung vị của từng cột, không cộng các trung vị thành tổng.

| Kiểm tra chỉ đọc | A (giây) | B (giây) |
|---|---:|---:|
| Đếm 37 bảng và view | 5,752 | 5,280 |
| Raw trùng và điều kiện hợp lệ | 0,866 | 0,756 |
| FULL JOIN theo ID, tên, session và thời gian | — | 1,994 |
| Đối chiếu ngày, B thêm pageview | 0,913 | 1,441 |
| **Toàn hàm, gồm kết nối** | **7,700** | **9,452** |
| Nhỏ nhất – lớn nhất | 6,925 – 14,257 | 8,035 – 13,392 |

Chênh lệch hai trung vị là **+1,75 giây (+22,8%)**. B chậm hơn ở 4/5 cặp. Hai view tốn nhiều thời gian đếm nhất là `silver_comparison_session_device` (0,992 giây) và `silver_comparison_event_device` (0,988 giây). Tiếp theo là `silver_session_funnel` và `silver_session_day` (0,558 và 0,552 giây).

Kế hoạch thực thi đo riêng sau benchmark cho thấy phép FULL JOIN chia hash thành 16 batch, ghi 17.604 block tạm 8 KiB, khoảng **137,5 MiB**. Truy vấn Raw và KPI ngày đều sắp xếp trên đĩa. DB test dùng `work_mem=4MB`. Số block tạm tính trên lượt EXPLAIN ANALYZE, tách khỏi WAL và khỏi thời gian DAG.

### Publish lặp khi 12 bảng đã tồn tại

Dùng bản sao 12 bảng Gold thật làm ứng viên. Tạo ứng viên trước khi bắt đầu đồng hồ, gọi chính hàm `publish_gold`, đo qua commit. Một lượt làm nóng, năm lượt lấy mẫu. Các lượt thay cùng 42.089 dòng. Phép đo này bỏ qua bước dbt tạo bảng và kiểm artifact, vốn đã được tính trong DAG.

| Chỉ số | Nhỏ nhất | Trung vị | Lớn nhất |
|---|---:|---:|---:|
| Đối soát ứng viên, giây | 8,479 | 8,846 | 10,228 |
| Xóa dòng cũ, ms | 28,63 | 34,73 | 47,04 |
| Chèn dòng mới, ms | 24,78 | 28,38 | 42,71 |
| Commit, ms | 6,10 | 25,85 | 31,41 |
| **Sau đối soát đến hết commit, giây** | **0,114** | **0,127** | **3,102** |
| Toàn giao dịch gồm đối soát, giây | 8,602 | 8,975 | 13,331 |
| WAL theo khoảng LSN, MiB | 6,30 | 6,30 | 9,31 |

Bốn lượt publish nằm trong khoảng 114–132 ms. Lượt cuối 3,102 giây có thời gian DELETE, INSERT và COMMIT lần lượt 34,73, 24,78 và 6,10 ms. Độ trễ nằm ở phần còn lại của giao dịch, chưa có bằng chứng để quy cho một lệnh DDL hay một loại khóa cụ thể. Năm mẫu chưa đủ để suy ra p95 ổn định.

Dung lượng vật lý 12 bảng theo `pg_total_relation_size` là 3,18 MiB sau replay A, 3,26 MiB sau full B, 6,19 MiB sau replay B và 17,76 MiB sau chuỗi thử lặp, gồm cả giao dịch rollback. PostgreSQL có thể tái sử dụng không gian của phiên bản cũ. Các số này chưa chứng minh tốc độ tăng dung lượng dài hạn. WAL đo trên cả instance test giữa hai mốc LSN, có thể gồm hoạt động nền.

## 5. Kiểm chứng dữ liệu và an toàn xuất bản

| Kiểm tra | Kết quả |
|---|---|
| Raw / Bronze / Silver / tổng event Gold | 800.570 ở mỗi tầng, không có ID Raw trùng |
| Watermark sau full và replay | 1797352303, không dịch chuyển |
| Phiên duy nhất / phiên-ngày | 90.967 / 92.582 |
| Pageview / ngày có dữ liệu | 265.526 / 700 |
| So KPI trực tiếp từ ClickHouse theo ngày Việt Nam | 0 ngày lệch về event, session hoặc pageview trong cả bốn lượt |
| Checksum theo nội dung, không phụ thuộc thứ tự dòng | 37/37 bảng và view khớp giữa A và B sau full và replay |
| Quyền SELECT của dashboard / schema ứng viên còn lại | 12/12 bảng, 0 schema sau mỗi lần thành công |

Trong DB tạm, cố tình thêm một cột ở bảng ứng viên thứ 12. Trước khi lỗi xảy ra đã chèn 41.932 dòng ở 11 bảng trước. Sau rollback, phiên bản đại diện ở cả 12 bảng giữ nguyên, cờ publish vẫn tắt và còn đủ ứng viên để thử lại. Giao dịch thử lại thành công. Một phiên REPEATABLE READ đang mở tiếp tục thấy bản cũ sau commit, phiên mới thấy 12 bảng cùng phiên bản mới. Gọi lại reconcile sau thành công không ghi thêm. Phiên kiểm tra dùng kết nối độc lập của role pipeline trên DB tạm. Quyền dashboard được kiểm qua PostgreSQL. Không chạy trình duyệt hay dashboard trong phép đo DAG. Checksum nội dung 37/37 bảng và view vẫn khớp sau toàn bộ các phép thử.

## 6. Đề nghị review

1. Giữ công bố Gold theo giao dịch và kiểm ID hai chiều. Khi thay đổi cấu trúc bảng phục vụ, chuẩn bị migration rõ ràng. Giữ cơ chế dừng publish khi lệch schema.
2. Ưu tiên giảm RAM ingestion full. Thử đọc ClickHouse theo lô vào staging, kiểm xung đột ID và version giữa các lô, chỉ cập nhật watermark sau khi cả lô logic đã ghi thành công. Đo lại trên cùng cửa sổ.
3. Tách chi phí đếm dòng khỏi kiểm tra nội dung. Có thể thử giảm lần quét view nặng bằng cách dùng chung kết quả đếm và kiểm tra KPI trong cùng snapshot. Giữ kiểm đầy đủ ở full, backfill và các lượt có thay đổi hợp đồng. Chưa loại bỏ kiểm tra nào.
4. Đo thêm replay hỗn hợp và tăng kích thước Gold trước khi thay đổi chính sách ghi. Theo dõi WAL, phiên bản cũ và autovacuum khi chạy liên tiếp.

Các phép đo và lỗi chủ đích đều nằm trong kho tạm. Chưa triển khai runtime mới lên lịch chính, chưa thay logic pipeline, chưa commit.
