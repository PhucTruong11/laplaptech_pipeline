# Kiểm chứng Airflow và Raw đến Gold · 13/12/2026

## Kết quả tổng thể

PASS trên stack cô lập với code working tree của nhánh `dev-foundation-trial`, base `e21a3da`. Hai lượt DAG thành công, một lượt lỗi có chủ đích đạt kỳ vọng. Các số đo hiệu năng vẫn lấy từ [benchmark trước đó](foundation-trial-2026-12-13.md). Lần này bổ sung bằng chứng orchestration thực tế, không đo lại throughput nguồn thật.

| Hạng mục | Kỳ vọng | Thực tế | Trạng thái |
|---|---|---|---|
| Code và dependencies runtime | Khớp bản đang review và lock | Hash loader, stage runner, Cosmos runner và lock khớp; 85 package khớp | PASS |
| Lượt đầu, full refresh | Chạy đủ ingest → freshness → model → test → collector → reconcile | 36 task thành công, 31 model, 47 data test | PASS |
| Lượt replay, incremental | Cùng graph, dữ liệu nguồn cố định | 36 task thành công, 31 model, 47 data test | PASS |
| Replay Raw | Giữ dòng vật lý không đổi | 15 ID giữ nguyên xmin/ctid; batch trả 2 dòng cho 1 ID, bỏ qua 1 ID, ghi 0 ID | PASS |
| Replay Gold | Giá trị không đổi | So toàn bộ cột và dòng của 12 bảng Gold, không khác biệt | PASS |
| Đối soát toàn luồng | Đúng inventory và KPI từ fixture | 37 quan hệ, 15 Raw, 14 Silver; 6 phiên và 8 phiên-ngày | PASS |
| Xung đột cùng ID/version | Rollback event, retry rồi chặn downstream | Ingest lỗi 2 lần; 35 task còn lại không chạy; Raw event và Gold giữ trạng thái đã seed | PASS |
| Giới hạn tài nguyên | Pool và cgroup khớp registry | Các task dùng platform_memory; RAM/CPU/PID khớp từng stage | PASS |
| Chạy nguồn thật / DAG trên warehouse dùng chung | Chưa nằm trong lượt kiểm chứng này | Không chạy | NOT_RUN |

## Môi trường và phạm vi

Airflow 3.3.2, Cosmos 1.15.1, Docker provider 4.6.1, PostgreSQL 16.15. Stack `lap-foundation-e2e-20261213` có metadata, warehouse, API server, scheduler, DAG processor, network và volume riêng. Dữ liệu fixture cố định tại `2026-12-13T10:00:46.461921+00:00`. Database trong container test giữ tên `laplaptech_pipeline_dev` và role non-admin `laplaptech_pipeline` để chạy nguyên guard của runtime. Đây là database mới trên instance thử nghiệm riêng, không phải warehouse hiện hành của máy.

DAG sao từ project, chỉ đổi image/network/volume đích và dùng cờ trial có sẵn để bỏ lịch tự động cùng asset announcements. Giữ nguyên dependency Cosmos, operators, retry, timeouts và resource policy. Ingest chỉ thay source client bằng FixtureClickHouse ở wrapper kiểm thử. Loader, SQL, dbt model, stage runner và Cosmos collector dùng code project. Source time được cố định để replay đúng cùng version. Diff adaptation và script được giữ local trong `DE_Foundation/tmp/airflow-e2e`.

## Bằng chứng từng lượt

- `foundation_first_load` mất 289.34 giây. Nhận 16 dòng nguồn, dedup thành 15 ID và ghi 15 ID Raw. Dựng đủ 31 model và đạt 47 data test.
- `foundation_identical_replay` mất 285.49 giây. Lookback 7.200 giây trả về 2 dòng giống nhau của ID gần nhất, dedup còn 1 ID. `unchanged_ids_skipped=1`, `written_ids=0`. So tất cả 15 dòng vật lý Raw và toàn bộ 12 bảng Gold đều không đổi.
- `foundation_expected_conflict` chủ động đổi nội dung Raw ID 15 nhưng giữ timestamp, rồi replay nguồn cũ. Hai lần ingest đều fail vì conflict. Các dimension có transaction riêng và được refresh trước lỗi event. Không có cam kết rollback toàn pipeline. Sau test đã khôi phục nội dung fixture và oracle toàn luồng đạt lại.

Thời gian DAG có overhead scheduler, khởi tạo container và gọi dbt cho từng model. Không so trực tiếp các số giây này với thời gian loader tính bằng ms hay fixture CLI trong cùng process.

## Đối soát dữ liệu và nghiệp vụ

Inventory là Raw 6, Bronze 6, Silver 13, Gold 12. Oracle đọc Raw, tự nhóm event theo ngày Asia/Ho_Chi_Minh bằng Python và so với Gold. Có 14 event hợp lệ, 6 phiên duy nhất, 8 phiên-ngày trên bốn ngày. Ngày 13/12 có 11 event và 5 phiên. `comparison_rate_pct=25%` đo việc cùng đạt bước trong ngày, chưa chứng minh hành trình theo thứ tự. Fixture kiểm điểm benchmark laptop ID 1 là 10.000, tránh nhân dòng từ nhiều kết quả benchmark.

## Đánh giá trước commit và phát hành

Bằng chứng hiện tại hỗ trợ giữ thay đổi batch/replay để dev review và commit. So với bản chỉ tối ưu batch, benchmark 5.000 event không đổi giảm trung vị từ 173,31 xuống 154,44 ms và WAL 99,16%. Tải đổi toàn bộ 5.000 version chậm hơn 1,49% ở trung vị và có p95 cao hơn. Chưa đo tải, payload, RAM đỉnh hoặc SLA trên nguồn thật.

Image `laplaptech-runtime:local-v1` hiện có trên máy chứa loader cũ. Image candidate đã được build riêng và kiểm hash. Muốn áp dụng thay đổi lên hệ dùng chung cần thực hiện quy trình phát hành runtime/manifest và kiểm release tương ứng theo [runbook Cosmos](../plans/cosmos.md). Lượt này chưa thay tag/runtime/manifest của hệ dùng chung.

Ba giới hạn late-data đã ghi nhận trước vẫn còn, gồm event ngoài lookback, chỉ backfill Raw rồi chạy Silver incremental, và event hợp lệ chuyển thành không hợp lệ. Lượt này không chạy lại 15 ca late-data. Gold vẫn materialize theo từng model, dashboard có thể thấy dữ liệu giữa chừng. Trial không kiểm phát Gold Asset hay lịch 07:00/19:00 trên hệ thật.

DE_Foundation giúp phát hiện thiếu bằng chứng Airflow, yêu cầu kiểm source image, oracle và ca thất bại. Hiệu năng đến từ code loader đã sửa. Chưa có phép đo riêng về token hay năng suất agent. Cách link dùng chung tiếp tục giữ 41 file mẫu ngoài project.

Oracle ban đầu so trực tiếp giá trị thiếu pandas NaN với SQL NULL nên báo lệch session của ID 12. Đã sửa riêng oracle để chuẩn hóa biểu diễn thiếu trước khi so. Nội dung Raw, SQL và loader không thay đổi vì bước sửa oracle này.

Stack thử nghiệm đã dừng sau kiểm chứng, giữ volume và artifact để xem lại. Khi bắt đầu, các container hệ dùng chung đều dừng. Trong lúc chạy xuất hiện warehouse, dashboard và metadata dùng chung được bật từ bên ngoài phiên kiểm thử. Phiên này chỉ dừng stack thử nghiệm riêng, không điều khiển các service đó hoặc thay lịch. Kết quả cgroup xác nhận hạn mức từng task, chưa đánh giá tổng ngân sách host khi nhiều project cùng bật. Không commit hoặc stage thay đổi LapLapTech trong lượt này.

[Bằng chứng JSON](foundation-airflow-e2e-2026-12-13.json) chứa task states, counters, cgroups, source hashes và oracle. Artifact đầy đủ cùng log nằm local tại `DE_Foundation/tmp/airflow-e2e/evidence/`.
