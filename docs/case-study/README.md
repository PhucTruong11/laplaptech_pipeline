# LapLapTech · từ câu hỏi sản phẩm đến 12 bảng Gold

**Có nên sửa nút so sánh laptop?** Dashboard cho thấy bao nhiêu phiên trong ngày đã xem chi tiết và mở trang so sánh. Để biết nút có hiệu quả hay không, còn cần biết người dùng nào đã thấy nút, thứ tự hành động và điều gì xảy ra nếu giữ giao diện cũ. Khoảng cách giữa hai câu hỏi này quyết định dữ liệu phải thu, grain phải giữ và chỗ đáng đầu tư vào pipeline.

Case study bám theo [mã nguồn LapLapTech ở commit e6ac781](https://github.com/PhucTruong11/laplaptech_pipeline/tree/e6ac781cab0fa3ba0f25ddadbf907a428231f8b3), đối chiếu với checkout cùng commit. Liên kết file trong bài mở mã tại nhánh đang đọc. Nếu mã đã đổi, dùng mốc commit trên để so sánh. Đây là pipeline học DE phục vụ phân tích sản phẩm. Những vai trò như Product, nội dung và vận hành là cách phân tích đề xuất cho dự án, chưa phải tuyên bố về cơ cấu hay mục tiêu thương mại của doanh nghiệp.

```mermaid
flowchart TD
  A["01 · Người dùng tìm và so sánh laptop"] --> B["02 · Quyết định và dữ kiện còn thiếu"]
  B --> C["03 · Đơn vị đo, nguồn và khóa"]
  C --> D["04 · Vì sao chọn stack này?"]
  D --> E["05 · Kiến trúc và các ranh giới ghi"]
  E --> F["06 · Một sự kiện đi qua ELT"]
  F --> G["07 · Test, đối soát, công bố và phục hồi"]
  G --> H["Streamlit · diễn giải đúng KPI"]
  H --> I["08 · Khi nào cần đổi thiết kế?"]
  I -.-> B
```

| Thư mục | Mở khi cần trả lời |
| --- | --- |
| [01 · Domain](01_Domain/README.md) | Người dùng đang giải quyết việc gì? Hai nguồn cho biết điều gì? |
| [02 · Business question và insight](02_Business_Questions_And_Insights/README.md) | Thấy tỷ lệ giảm thì ưu tiên sửa giao diện, tracking hay dữ liệu? |
| [03 · Grain và metric](03_Grain_And_Metrics/README.md) | Một dòng là gì? Vì sao hai cột cùng tên có thể trả số khác nhau? |
| [04 · Tech stack](04_Tech_Stack/README.md) | Vì sao dùng PostgreSQL sau ClickHouse, có đáng giữ 36 task không? |
| [05 · System architecture](05_System_Architecture/README.md) | Ai chạy SQL, ai giữ trạng thái, lúc nào dashboard được đọc bản mới? |
| [06 · Ingestion và modeling](06_Ingestion_And_Modeling/README.md) | Raw và Silver cùng lookback mà vẫn mất sự kiện ở đâu? |
| [07 · Data quality và recovery](07_Quality_And_Recovery/README.md) | Đối soát chặn gì? Lỗi ở bảng Gold thứ 12 hoặc sau commit thì sao? |
| [08 · Khi nào thay đổi](08_When_To_Change/README.md) | Đo gì trước khi đổi source, stack, cách publish hoặc thêm ML? |

## Đọc theo sự cố

- **Overview khác Brands & hardware** → [so phạm vi đo](03_Grain_And_Metrics/README.md) → [kiểm ánh xạ ID và taxonomy](06_Ingestion_And_Modeling/README.md).
- **Run thành công nhưng Today bằng 0** → [xác định đồng hồ và cache](05_System_Architecture/README.md) → [tách trễ nguồn khỏi lỗi xử lý](07_Quality_And_Recovery/README.md).
- **Muốn tăng tần suất hoặc thêm Kafka, Spark** → [xem số đo đã lưu](04_Tech_Stack/README.md) → [xác định điều kiện thay đổi](08_When_To_Change/README.md).

## Phạm vi bằng chứng

**Theo mã** nghĩa là logic trong phiên bản nêu trên, chịu ảnh hưởng cấu hình khi triển khai. **Đã đo** chỉ các thử nghiệm có báo cáo trong repo. **Minh họa** dùng ID và số dựng riêng để kiểm logic. **Đề xuất** cần thêm quyết định nghiệp vụ hoặc đo thử. Case này không xác nhận trạng thái Docker, lịch đang bật hay số liệu live.

Nguồn đối chiếu chính gồm [kiến trúc](../../docs/architecture/data_flow.md), [luồng DAG](../../infra/laplaptech/dags/laplaptech_pipeline.py), [hướng dẫn kiểm thử](../../docs/guides/testing.md) và [những giới hạn còn mở](../../docs/plans/roadmap.md). [Bản ghi kiến trúc cũ ngày 08/12](https://github.com/PhucTruong11/DE-Journey/blob/fef367464845ac501a26ee1882e0f8e47e5692e5/05_System_Design_And_Ops/cases/laplaptech_pipeline.md) chỉ dùng để theo dõi thay đổi.

[README dự án](../../README.md) · [Thư viện DE](https://github.com/PhucTruong11/DE-Journey/blob/fef367464845ac501a26ee1882e0f8e47e5692e5/README.md) · [Lộ trình](https://github.com/PhucTruong11/DE-Journey/blob/fef367464845ac501a26ee1882e0f8e47e5692e5/DE_Hub/README.md)
