# 01 · Domain của LapLapTech

Một người tìm laptop để đi học có thể quan tâm đến pin và cân nặng. Người khác cần so hiệu năng khi rút sạc. Cả hai có thể cùng mở hai máy và sắp xếp biểu đồ. Dữ liệu ghi thao tác cho phép đặt giả thuyết về nhu cầu. Động cơ, ngân sách và quyết định mua vẫn chưa quan sát được.

## Ranh giới sản phẩm

Theo [mô tả nguồn](../../../dbt/models/sources.yml) có năm bảng về thiết bị và một bảng sự kiện. Phạm vi phù hợp là **phân tích hành vi khám phá, tra cứu và so sánh laptop**. Chưa có sổ đơn, giao dịch thanh toán, tồn kho, giá vốn hoặc chi phí quảng cáo để đo doanh số, lợi nhuận hay hiệu quả thu hút khách.

| Phần nghiệp vụ | Đối tượng | Dữ kiện | Điều cần hỏi lại chủ nguồn |
| --- | --- | --- | --- |
| Danh mục | Hãng, CPU, GPU, mẫu laptop | ID, tên, cấu hình, cờ hoạt động và hiển thị | Đổi thông số cũ là sửa lỗi hay có thêm phiên bản máy? |
| Thử nghiệm thiết bị | Laptop × kết quả benchmark | Điểm, pin và các đại lượng dùng để chuẩn hóa | ID tăng có thật sự đồng nghĩa lần đo mới hơn? Điều kiện đo có tương đương? |
| Khám phá | Sự kiện và phiên | Tìm kiếm, pageview, tên trang, thiết bị truy cập | Khi nào session hết hạn? Một hành động có thể gửi mấy event? |
| So sánh | Sự kiện × laptop được nhắc | ID đơn hoặc danh sách ID, lựa chọn sắp xếp | Click nào đúng là bấm nút? Trang so sánh có thể mở trực tiếp qua link không? |

```mermaid
flowchart LR
  Q["Từ khóa tìm kiếm"] -.-> D["Trang chi tiết"]
  L["Link trực tiếp"] -.-> C["Trang so sánh"]
  D -.-> S["Chọn hoặc thêm máy"]
  S -.-> C
  C -.-> D
  C -.-> O["Sắp xếp biểu đồ"]
  M["Danh mục laptop"] --> B["Thông số và benchmark"]
  M --> J["Gắn ID máy với hành vi"]
  D --> J
  C --> J
```

Đường nét đứt là hành trình **có thể xảy ra**. Đường liền là quan hệ dữ liệu dùng để phân tích. Một phiên có thể quay lại trang chi tiết sau khi so sánh. Việc đánh số các bước trên biểu đồ không buộc người dùng đi theo thứ tự đó.

## Ba nhầm lẫn làm đổi cả mô hình

**Máy đang xem và máy dùng để xem.** Trong [Silver event](../../../dbt/models/silver/silver_user_event_tracking.sql#L39-L69), `event_data.device_id` là ứng viên để nối laptop trong catalog. JSON `device` chứa OS, browser và loại thiết bị truy cập. Người dùng iPhone xem laptop Windows có thể đóng góp một phiên iOS và một lượt xem laptop Windows. Lấy OS truy cập làm OS sản phẩm sẽ trả lời nhầm câu hỏi.

**Một phiên và một người.** `session_id` là khóa phân tích theo quy ước dữ liệu. Một người có thể xuất hiện qua nhiều phiên. Phiên kéo dài từ 23:59 đến 00:01 theo giờ Việt Nam đóng góp hai phiên-ngày. Không có cơ sở gọi tổng đó là hai khách hàng.

**Có trong danh mục và từng được nhìn thấy.** Danh mục phản ánh snapshot được nạp. Một máy không có lượt xem có thể chưa xuất hiện trong danh sách gợi ý, có ID lỗi hoặc không được hiển thị. Muốn đánh giá mức hấp dẫn khi đã được nhìn thấy cần dữ liệu lượt hiển thị đủ điều kiện, vị trí và thời gian hiển thị.

## Ai có thể dùng kết quả?

| Vai trò giả định | Quyết định phù hợp với dữ liệu | Thông tin cần thêm nếu muốn đi xa hơn |
| --- | --- | --- |
| Product | Chọn bước hành vi cần kiểm tracking và quan sát người dùng | Impression, thao tác có mã điều khiển, nhóm thử nghiệm và thời gian |
| Nội dung | Chọn nhóm máy được quan tâm để rà soát thông số | Ngày hiển thị, nguồn truy cập, trạng thái danh mục tại thời điểm xem |
| Phụ trách benchmark | Xác minh các máy nhiều lượt xem nhưng thiếu số đo | Quy trình test và danh sách model đủ điều kiện so sánh |
| DE | Khoanh vùng chênh do ID, ngày nhận, độ phủ hay công bố | Tổng độc lập từ nguồn và lịch sử thay đổi taxonomy |

Nếu cùng dữ liệu được chuyển cho nhà bán lẻ, quyết định nhập kho cần thêm SKU bán, tồn, đơn và hoàn trả. Xem [sự khác nhau giữa cửa hàng và sàn](https://github.com/PhucTruong11/DE-Journey/blob/fef367464845ac501a26ee1882e0f8e47e5692e5/00_Business_And_Insight/cases/same_data_different_decisions.md).

[Tiếp theo · câu hỏi và insight](../02_Business_Questions_And_Insights/README.md) · [Mục lục LapLapTech](../README.md)
