# 07 · Khi nào có thể tin bảng Gold?

## Đọc từng bằng chứng theo đúng phạm vi

| Bước | Kiểm gì trong phiên bản tham chiếu | Vẫn có thể sai ở đâu? |
| --- | --- | --- |
| Ingestion | Tên cột, khóa, epoch và xung đột ID. Snapshot rỗng bị từ chối, event không đổi có thể ghi 0 dòng | Nguồn trả thiếu một phần, thay đổi kiểu ngầm, sửa muộn ngoài lookback |
| Freshness | [Nguồn event trong Raw](../../../dbt/models/sources.yml#L20-L31) lấy MAX giờ server nhận. Quá 24 giờ cảnh báo, quá 48 giờ báo lỗi | Một event mới vẫn có thể che thiếu cả giờ trước. Năm snapshot không dùng phép kiểm này |
| dbt tests | [Kiểm cột và quan hệ](../../../dbt/models/model_tests.yml), [Raw và Silver](../../../dbt/tests/assert_raw_to_silver.sql), [taxonomy](../../../dbt/tests/assert_source_taxonomy.sql), [tỷ lệ ngày](../../../dbt/tests/assert_daily_rates.sql) | KPI đúng công thức chưa chứng minh tracking đo đúng thao tác người dùng |
| Thu artifact | [require_build](../../../scripts/run_airflow_stage.py#L190-L224) kiểm bằng chứng đúng run, release, lần thử và số node kỳ vọng. Nhánh Cosmos kiểm 31 model và 47 test | Đếm node chưa kiểm được dữ liệu nguồn bị thiếu |
| Reconcile | [reconcile_snapshot](../../../scripts/run_airflow_stage.py#L108-L187) kiểm inventory 6 Raw, 6 Bronze, 13 Silver, 12 Gold, trùng ID, tổng và chênh lệch khóa, số event, session, pageview theo ngày | Đối chiếu trong warehouse chưa xác nhận đã nhận đủ mọi event từ ClickHouse |
| Publish và đọc lại | Kiểm run còn hiệu lực, cấu trúc Gold và commit chung. Dashboard đọc snapshot | Lỗi nghiệp vụ qua hết các kiểm tra vẫn có thể được commit. Cache có thể chưa phản ánh bản mới |

**Tại sao cần so khóa?** Nguồn hợp lệ có ID {71,72,73}, Silver có {71,72,74}. Nếu 73 và 74 cùng phiên, ngày, loại pageview, cả ba tổng đều khớp. Phép FULL JOIN hai phía vẫn báo thiếu 73 và thừa 74. Nếu ID khớp nhưng payload mất trường máy, cần kiểm payload và độ phủ ID riêng.

## Bản đồ xử lý khi Today bằng 0

```mermaid
flowchart TD
  A["Overview · Today = 0"] --> B{"Đúng ngày VN và đã có lịch đọc?"}
  B -->|Chưa| C["Ghi rõ ngày chưa đủ và giờ cập nhật"]
  B -->|Có| D{"Bản Gold gần nhất có dòng ngày D?"}
  D -->|Có| E["Kiểm cache, filter và schema đang đọc"]
  D -->|Không| F{"Run đã công bố thành công?"}
  F -->|Không| G["Tìm stage lỗi đầu tiên và đúng attempt"]
  F -->|Có| H{"Có dữ liệu D ở nguồn và Raw?"}
  H -->|Không rõ| I["Xin bằng chứng đủ nguồn từ người phụ trách"]
  H -->|Nguồn có, Raw thiếu| J["Kiểm watermark, khoảng thời gian và sửa muộn"]
  H -->|Raw có| K["Kiểm điều kiện Silver, timezone và đối soát ngày"]
```

Với quyền dashboard chỉ đọc Gold, có thể kiểm ngày lớn nhất, tổng sự kiện ngày, thời điểm sự kiện gần nhất và số phiên. Đối với Raw, Silver hoặc nguồn, dùng báo cáo đã được cấp hoặc nhờ chủ dữ liệu xác nhận. Không chuyển sang tài khoản ghi để xem thêm.

## Phạm vi thất bại và cách khôi phục

| Tình huống | Trạng thái cần hiểu | Cách xử lý phù hợp |
| --- | --- | --- |
| Snapshot hãng xong, CPU lỗi | Hãng có thể đã commit. Raw không được rollback nguyên bộ | Ghi nhận bảng đã thay, kiểm hợp đồng CPU, chạy lại theo quy trình một writer rồi đối chiếu đủ nguồn |
| Event lỗi ở block cuối | Giao dịch bảng event chưa commit sẽ rollback. Snapshot trước đó vẫn có thể mới | Đối chiếu ID và mốc trước lần nạp, sửa lỗi nguồn rồi thử lại cùng phạm vi |
| Event cũ mới xuất hiện ở nguồn | Build dbt không tự đọc ClickHouse | Chọn khoảng backfill nguồn và rebuild từ Raw nếu vượt cửa sổ Silver. Xác nhận tác động lên snapshot catalog |
| Model hoặc test lỗi | Có thể có model trung gian đã commit. Gold phục vụ cũ vẫn giữ khi chưa publish | Sửa nguyên nhân, xác nhận cùng run, release và input trước khi quyết định retry hay dựng ứng viên mới |
| Run cũ muốn publish sau khi run mới đăng ký | Khóa active đã đổi | Publisher từ chối run cũ. Không tự sửa cờ điều khiển để ép công bố |
| Lỗi ở bảng Gold thứ 12 trước commit | Transaction có thể rollback mọi thay đổi phục vụ | Xác minh đủ 12 bảng cũ, ứng viên và schema, sau đó kiểm cơ chế retry được hỗ trợ |
| Phát hiện sai sau commit | Cờ published không chứa bản lịch sử | Khoanh vùng KPI, thông báo giới hạn sử dụng, dựng bản sửa từ nguồn tin cậy hoặc phục hồi từ backup đã kiểm chứng |

[Bằng chứng thử lỗi ngày 16/12/2026](../../../docs/validation/streaming-replay-2026-12-16.md#L75-L76) ghi nhận 41.932 dòng chèn ở 11 bảng được rollback khi gặp lỗi schema bảng thứ 12. Trong phép thử replay, Raw và Silver event không ghi thêm nhưng Gold vẫn thay 42.089 dòng. **Idempotency về kết quả và chi phí ghi vật lý là hai phép đo riêng.**

## Chốt điều kiện bàn giao sau sửa

Ví dụ thiếu một ID 72 ở ngày 20/05, sau khi bổ sung phải thấy đúng một phiên bản hợp lệ ở Raw và Silver, đúng ngày VN, đúng phiên, đúng máy liên quan. Kiểm cả hai ngày nếu correction chuyển phiên qua nửa đêm. Đối soát lại các hãng hoặc cấu hình bị gán lại. Nếu 72 là pageview so sánh thứ hai trong cùng phiên, số pageview tăng một nhưng số phiên có so sánh có thể không tăng.

Cần lưu nguồn và khoảng đã kiểm, số ID thêm, thay, bỏ qua, lý do chênh, kết quả theo ngày, bằng chứng publish, lượt đọc mới từ dashboard và phần còn thiếu. Trường hợp thiếu số nguồn độc lập, báo rõ giới hạn đó.

Đây là phân tích cơ chế. Khi thực sự cần thay đổi dữ liệu phải dùng [runbook recovery](../../../docs/guides/ingestion.md#L50-L65) và [hướng dẫn kiểm thử riêng](../../../docs/guides/testing.md). Không coi `max_active_runs=1` là khóa chống mọi writer CLI.

[Tiếp theo · khi nào đổi kiến trúc](../08_When_To_Change/README.md) · [Mục lục LapLapTech](../README.md)
