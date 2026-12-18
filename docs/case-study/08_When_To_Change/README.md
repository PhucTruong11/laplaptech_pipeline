# 08 · Khi nào LapLapTech nên đổi kiến trúc?

**Khuyến nghị từ phiên bản đã đọc.** Giữ batch ELT cho nhu cầu xem báo cáo theo hai đợt. Ưu tiên làm rõ tracking, đo dữ liệu đến muộn và kiểm khả năng phục hồi sau công bố. Đánh giá lại stack ở đúng tầng trượt yêu cầu. Chưa có phép đo live trong case này để kết luận hệ thống đã quá tải.

## 1. Cùng câu hỏi ban đầu, ba thay đổi khác nhau

| Yêu cầu mới của Product | Phần còn thiếu | Thay đổi nhỏ nhất và cách nghiệm thu |
| --- | --- | --- |
| “Bao nhiêu phiên mở so sánh **sau** chi tiết?” | Gold chỉ giữ cờ, mất thứ tự | Từ Silver event tính theo phiên-ngày, tìm lần B đầu sau A đầu. Kiểm trên [mẫu 75% cùng chạm, 25% đúng thứ tự](../03_Grain_And_Metrics/README.md) |
| “So sánh **đúng máy** vừa xem?” | Cờ phiên và cặp hãng đã gộp nhiều hành động | Giữ ID lần xem, ID lần so sánh, máy và giờ. Kiểm máy ở lần xem có trong tập ID của chính lần so sánh sau đó. Khử lặp trước khi đếm phiên |
| “Đổi nút có tác dụng?” | Thiếu exposure và đối chứng | Đề xuất ghi nhận hiển thị, thao tác theo ID nút, nhóm thử nghiệm và lỗi mở trang. Chốt đơn vị phân nhóm, chỉ số chính và chỉ số bảo vệ |

**Bẫy khi triển khai.** Thêm một bảng Gold mới sẽ ảnh hưởng danh sách model và test kỳ vọng, kiểm kê schema, manifest Cosmos, danh sách publish, quyền reader, dashboard và fixture. Cân nhắc thử logic dưới dạng truy vấn phân tích cô lập trước. Đổi cột bảng Gold đang có cũng cần kiểm migration vì publisher so cấu trúc nguồn và đích. Xem [hợp đồng build và publish](../../../scripts/run_airflow_stage.py#L190-L253) và [kiểm thử publication](../../../tests/test_publication.py).

## 2. Khi SLA thay đổi

Giả định một sự kiện có thể truy vấn ở nguồn lúc 07:01, ngay sau khi lượt sáng đã đọc xong. Nếu lượt kế tiếp bắt đầu 19:00 cùng ngày, riêng chờ lịch đã là 11 giờ 59 phút. Còn phải cộng thời gian nạp, biến đổi, kiểm, công bố và đọc lại. Điều này đủ loại lịch hiện tại nếu Product yêu cầu thấy sự kiện trong 15 phút.

```mermaid
flowchart TD
  A["Yêu cầu mới · thấy dữ liệu trong 15 phút"] --> B{"Nguồn có sẵn đủ sớm?"}
  B -->|Không| C["Đổi hợp đồng nguồn hoặc hạn ra quyết định"]
  B -->|Có| D["Đo thời gian chờ, xử lý, commit và cache"]
  D --> E{"Lô nhỏ đạt hạn ở tải đỉnh và khi phục hồi?"}
  E -->|Có| F["Cân nhắc lô nhỏ và phạm vi mart hẹp"]
  E -->|Không| G{"Có luồng sự kiện và hành động cần ngay?"}
  G -->|Có| H["Thử consumer riêng, thêm broker hoặc state khi cần"]
  G -->|Không| I["Tối ưu bước chậm hoặc thương lượng lại hạn"]
  H --> J["Đối chiếu lại với batch đã chốt"]
```

Ví dụ phân bổ 15 phút tính từ khi nguồn nhận gồm 2 phút nguồn sẵn sàng, 5 phút chờ đọc, 4 phút nạp và dựng, 2 phút kiểm và công bố, 2 phút cho màn hình. Nếu dùng trọn cache 300 giây thay cho 2 phút thì tổng thành 18 phút. Đây là ngân sách giả định, cần đo độ trễ đầu cuối. Cache hết hạn cũng cần một lượt đọc mới. Nếu thời gian chạy vượt chu kỳ, tăng lịch có thể làm backlog nặng hơn.

## 3. Bảng quyết định theo triệu chứng

| Quan sát cần xác nhận | Đo và xử lý trước | Khi nào cân nhắc thay đổi lớn |
| --- | --- | --- |
| Lookback bỏ sót bản muộn | So ID và phiên bản trên cửa sổ rộng với kết quả nạp thường. Tách độ trễ nguồn khỏi thời gian máy nghỉ | Nếu sửa muộn không có biên đủ tin cậy, cần luồng thay đổi có revision, manifest đối chiếu hoặc snapshot định kỳ. Tăng lookback không giải quyết xóa im lặng |
| Xu hướng CPU quá khứ đổi sau cập nhật catalog | Đối chiếu mapping trước và sau cho cùng ID. Chốt cần “đúng lúc xem” hay “theo danh mục hôm nay” | Khi bắt buộc tái hiện theo lịch sử, lưu snapshot hoặc SCD2 và JOIN theo hiệu lực. Nguồn chưa có thời điểm hiệu lực chỉ cho phép biết từ lúc quan sát |
| Nạp chậm hoặc quá RAM | Đo riêng năm snapshot, block event, thời gian COPY, lock và vùng tạm | Chỉ thử xử lý phân tán khi đã xác nhận tính toán lớn là nút thắt và phương án một máy không đạt. Spark không làm nguồn cấp nhanh hơn |
| Dựng bảng mất thời gian | So thời gian đợi, tạo container, parse dbt, SQL, spill và phần model trên đường găng | Nếu chi phí khởi động chiếm ưu thế, thử gom tầng. Nếu SQL chiếm ưu thế, kiểm kế hoạch truy vấn và materialization trước |
| Replay ghi Gold quá nhiều | Đo dòng thay thật, WAL, thời gian khóa, dung lượng và độ trễ reader | Khi vượt ngân sách, thử chỉ thay phần ảnh hưởng hoặc chuyển bản qua bảng có phiên bản. Phải giữ nhất quán 12 bảng và xử lý cả dòng bị xóa |
| Nhiều người đọc làm chậm build | Đo p95 lạnh và ấm, RAM Streamlit, số dòng mỗi bảng, thời gian truy vấn đồng thời lúc publish | Thử tổng hợp trước, phân trang và tách tải đọc. So kho OLAP riêng khi vẫn trượt. Không dùng ClickHouse công khai làm đích ghi |
| Cần trợ lý AI | Xác định câu hỏi nào SQL đã trả lời, quyền đọc và nguồn định nghĩa | Thử [trợ lý chỉ đọc](https://github.com/PhucTruong11/DE-Journey/blob/fef367464845ac501a26ee1882e0f8e47e5692e5/06_AI_ML_For_DE/cases/02_laptop_assistant.md) trên bộ câu có đáp án. Chưa có nhãn giao dịch để huấn luyện dự báo mua hàng |

## 4. Thử thay đổi mà không đánh mất bằng chứng

1. Chốt tập mẫu gồm phiên qua nửa đêm, event lặp, sửa ID máy, từ khóa rỗng, catalog đổi và một đợt dữ liệu trễ. Giữ cùng snapshot đầu vào, phiên bản metric và quyền.
2. Dựng phương án mới ở nơi cô lập. So khóa hai chiều và từng KPI trên cùng mốc. Nếu chủ đích đổi định nghĩa, đặt tên mới, giải thích lượng chênh theo từng nhóm.
3. Thử lỗi trước commit, sau commit và khi reader đang mở. Đo thời gian phục hồi bao gồm đọc lại giao diện. Chỉ xem xét chuyển nếu đạt độ đúng, hạn và chi phí đã thỏa thuận.
4. Ghi phiên bản có thể quay lại, người duyệt, điều kiện dừng và thời điểm đánh giá lại. Giữ nhánh cũ cho tới khi có bằng chứng phục hồi phù hợp.

**Kết luận cho câu hỏi về nút so sánh.** Bước hợp lý đầu tiên là kiểm tracking và dựng chỉ số có thứ tự trên Silver. Nếu nhu cầu vẫn là phân tích theo ngày, công việc này chưa đòi đổi PostgreSQL, Airflow hay thêm luồng sự kiện.

[Roadmap của dự án](../../../docs/plans/roadmap.md) · [Khung chọn stack](https://github.com/PhucTruong11/DE-Journey/blob/fef367464845ac501a26ee1882e0f8e47e5692e5/05_System_Design_And_Ops/manual/06_selecting_a_stack.md) · [Mục lục LapLapTech](../README.md)
