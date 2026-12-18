# 04 · Vì sao giữ stack này cho LapLapTech?

**Ràng buộc quan sát được** gồm nguồn ClickHouse công khai, hai đợt theo lịch một ngày, xử lý local bằng Docker, có truy vấn SQL và dashboard đọc nhiều bảng. Repo có luồng kiểm thử fixture độc lập với nguồn thật. Dưới đây là đánh giá kỹ thuật từ các ràng buộc đó. Chỉ các số liệu ghi rõ nguồn mới là kết quả đo trong dự án.

## Đặt từng công cụ đúng vai trò

| Lựa chọn trong dự án | Vì sao phù hợp | Cái giá và lựa chọn thay thế |
| --- | --- | --- |
| ClickHouse nguồn → bản sao phân tích | ClickHouse là giao diện nguồn có sẵn. Bản sao cho phép dựng lại model mà không truy vấn nguồn trong mỗi lần mở dashboard | Tốn chỗ và có độ trễ. Truy vấn trực tiếp chỉ hợp nếu quyền, tải, lịch sử và độ sẵn sàng của nguồn đáp ứng được |
| Python, clickhouse-connect, pandas, COPY | Hai chế độ snapshot và event cần kiểm payload, version và báo cáo số ID bỏ qua. Đọc event theo block giới hạn phần dữ liệu giữ cùng lúc | Tự chịu trách nhiệm về schema drift, retry và xóa. Connector quản lý sẵn đáng thử khi có nhiều nguồn cùng hợp đồng |
| PostgreSQL 16 | Một engine cho staging, SQL quan hệ, constraint, khóa và giao dịch khi thay 12 bảng. Tách quyền runtime với quyền dashboard | Ghi lại Gold tạo chi phí ghi, dọn phiên bản và I/O. DuckDB phù hợp hơn cho một bản xuất cá nhân nếu không cần cùng cơ chế phục vụ nhiều kết nối |
| dbt Core + dbt-postgres | `source()` và `ref()` biểu diễn phụ thuộc, mô hình có grain và test riêng. Phép tính chạy ở PostgreSQL | Chi phí parse, quản lý adapter và release. Một truy vấn tĩnh có thể chỉ cần SQL được kiểm trong Git |
| Airflow + Cosmos | Điều phối lịch, dependency, phân quyền thực thi và retry theo model. Có thể nhìn thấy lỗi ở nhánh cụ thể | Nhiều lần khởi động container. Nếu ưu tiên tốc độ hơn retry chi tiết, so phương án gom tầng đã có trong repo |
| Docker và GitHub Actions | Tách môi trường task, khóa dependency, thử full build và replay bằng fixture | Image, manifest và runtime phải đồng bộ. CI đạt vẫn chưa xác nhận nguồn live |
| Streamlit | Python có thể hiển thị nhiều góc nhìn từ Gold, kiểm lại tỷ lệ tổng hợp và dùng tài khoản đọc | Tải kết quả về bộ nhớ và giữ cache. Khi nhiều đội cần định nghĩa KPI dùng chung, đánh giá lớp ngữ nghĩa hoặc BI có quản trị |

Dấu vết phiên bản gồm [requirements.lock.txt](../../../requirements.lock.txt), [cấu hình dbt](../../../dbt/dbt_project.yml) và [chế độ phát hành Cosmos](../../../docs/plans/cosmos.md). Lock chỉ mô tả bộ phụ thuộc dự kiến. Trạng thái máy đang chạy cần bằng chứng độc lập.

## Hai quyết định có số đo từ chính repo

### Giảm RAM trước khi thay Python bằng Spark

[Báo cáo ingestion ngày 16/12/2026](../../../docs/validation/streaming-replay-2026-12-16.md) so hai bản trên đường thử 8 task. Cả hai nạp 800.570 event trong lần full. Bản B đọc 98 block, đỉnh RAM ingestion từ 1.991,9 xuống 302,6 MiB, giảm khoảng 84,8%. Lúc replay B đọc 21 dòng, ghi 0 ID vào Raw và 0 dòng vào Silver event.

**Bài học.** Tải quá nhiều vào RAM từng là vấn đề có thể giải quyết bằng thay đổi đường đọc và ghi. Phép thử thay nhiều thứ cùng lúc, không thể gán toàn bộ cải thiện cho một tham số. Đỉnh RAM chỉ thuộc ingestion, chưa đo tổng RAM của cả hệ thống. Silver full trong cùng báo cáo còn tăng từ 18,810 lên 22,511 giây. Phải nhìn từng stage trước khi mở rộng compute.

### Chấp nhận thời gian để đổi lấy khả năng retry

[Báo cáo Cosmos riêng ngày 16/12/2026](../../../docs/validation/cosmos-36-2026-12-16.md) ghi trung vị ba lượt mỗi ô, đơn vị giây.

| Dạng chạy | 36 tuần tự | 36 song song | 36 song song và cache | 8 task gom tầng |
| --- | ---: | ---: | ---: | ---: |
| Full | 373,6 | 236,5 | 218,2 | 148,0 |
| Replay | 319,2 | 196,3 | 184,8 | 95,2 |
| Thêm 24 event | 293,6 | 196,5 | 174,5 | 91,5 |

Bản 36 task song song có cache giảm 155,4 giây cho full so với tuần tự. So với 8 task, nó vẫn tốn thêm 70,2 giây cho full và 89,6 giây cho replay. Nếu một model lỗi, chế độ từng model giúp thu hẹp phạm vi retry khi đầu vào và ứng viên vẫn hợp lệ. Gom tầng sẽ chạy lại cả tầng tương ứng.

**Khuyến nghị cho dự án học DE.** Giữ khả năng quan sát từng model khi hạn bàn giao cho phép. Nếu Product cần rút ngắn thời gian, đo lại trên cùng dữ liệu và tính cả chi phí retry, thời gian chờ slot và thời gian đến lúc đọc được từ dashboard. Hai báo cáo trên có bố trí khác nhau, không cộng thời lượng giữa hai thử nghiệm thành một run.

## Những thành phần chưa có lý do để thêm ngay

- **Kafka và Flink.** Trước tiên xác nhận có sự kiện đẩy từ nguồn và người dùng nào phải can thiệp ngay. Đọc block trong một batch hữu hạn vẫn là batch.
- **Spark, Iceberg và Trino.** Xác định tác vụ cụ thể không vừa tài nguyên, nhu cầu lưu lịch sử hay nhiều engine dùng chung bảng. Không có số đo nào ở trên tự chứng minh cần một lakehouse.
- **Feast hoặc LLM.** Chốt mục tiêu dự đoán, nhãn và giá trị quyết định. Với câu hỏi tỷ lệ hiện có, SQL trên Gold và tài liệu định nghĩa đã có thể phục vụ.

[Khung so chi phí và ràng buộc](https://github.com/PhucTruong11/DE-Journey/blob/fef367464845ac501a26ee1882e0f8e47e5692e5/05_System_Design_And_Ops/manual/06_selecting_a_stack.md) · [Tiếp theo · kiến trúc hệ thống](../05_System_Architecture/README.md) · [Mục lục LapLapTech](../README.md)
