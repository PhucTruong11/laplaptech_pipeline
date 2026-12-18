# LaplapTech Analytics Pipeline

## Chọn cách làm

- Bám đúng yêu cầu. Chỉ review thì báo phát hiện, không sửa. Nếu cần chờ duyệt, dừng tại bước được phép. Trò chuyện, hỏi trạng thái và việc Fast rõ ràng bỏ qua bước nạp cấu hình.
- **Fast** cho sửa chính tả, liên kết hoặc nhãn hiển thị cục bộ không đổi hành vi hay lệnh vận hành. Kiểm đúng chỗ và diff rồi dừng. Không chạy router, lập plan hay nạp skill tùy chọn.
- **Trước khi chọn quy trình cho việc khác**, kiểm tra và đọc `.agent-local/AGENTS.md` nếu có trên máy tin cậy. Chỉ dùng liên kết đã cấu hình và đọc được. Đường dẫn trong khối liên kết tính từ thư mục chứa tệp local. Nếu thiếu tệp, mất liên kết hoặc công cụ lỗi, dùng trực tiếp các quy tắc dưới đây, không tự tìm hoặc cài công cụ. Cấu hình local không mở rộng quyền.
- **Standard** cho thay đổi hành vi thông thường hoặc chưa rõ phạm vi. Kiểm caller, tiêu chí nghiệm thu và test liên quan. Với lỗi, tái hiện trước khi sửa, sửa tối thiểu rồi kiểm lại.
- **Critical** khi ảnh hưởng lịch sử, state, watermark, replay, quyền, lịch chạy, hợp đồng SQL hoặc dữ liệu công bố. Nếu vừa phát hiện rủi ro, nâng mức trước khi sửa và giữ nguyên phần vượt phạm vi. Chốt nguồn, grain, khóa, thời gian, cửa sổ và ranh giới công bố. Kiểm đối soát theo khóa, retry sau lỗi, replay không đổi kết quả và cách phục hồi bằng fixture cô lập.
- Chỉ làm các bước được giao, theo thứ tự yêu cầu. Khi cần plan → code → review, dùng lại cùng tiêu chí và bằng chứng. Rà diff, báo lỗi theo mức tác động kèm vị trí, rủi ro và kiểm tra đã chạy hoặc còn thiếu. Job thành công chưa chứng minh dữ liệu đúng.
- Không ghi dữ liệu thật, chạy backfill, bật lịch, thay dịch vụ chung, commit hay push khi chưa được giao đúng phạm vi. Giữ khóa ghi và trạng thái của dự án khác. Không đưa secrets, dữ liệu riêng hoặc log thô vào Git hay báo cáo.

## Hợp đồng dữ liệu

- Theo [luồng dữ liệu](docs/architecture/data_flow.md) từ ClickHouse qua PostgreSQL và dbt tới dashboard. Chốt múi giờ nghiệp vụ, ngày phiên, ý nghĩa funnel và tìm kiếm. Không suy ra chuyển đổi tuần tự hoặc tìm kiếm không có kết quả chỉ từ số lượt tiếp cận.
- Giữ một writer cho ingestion và publish. Kiểm freshness, đối soát trước và sau replay, giữ Gold nhất quán khi lỗi. Dùng `data-pipeline-engineering` nếu có. Khi đọc warehouse qua agent, chỉ dùng reader được cấp cho Gold. Không đổi sang tài khoản runtime hay admin.
- Theo [hướng dẫn test](docs/guides/testing.md) và giữ các chốt bảo vệ test database. Thiếu `TEST_DATABASE_URL` hoặc `DASHBOARD_TEST_DATABASE_URL` thì báo phần tương ứng chưa chạy. Không dùng warehouse dev để chạy fixture hoặc test replay.

## Vận hành

- Đọc [runbook Docker](docs/guides/docker.md) và [kiến trúc platform](docs/architecture/shared_platform.md) khi thay hạ tầng. DAG `laplaptech_pipeline` ở `infra/laplaptech/dags`. Đọc [Cosmos](docs/plans/cosmos.md) nếu thay model hoặc dependency ảnh hưởng manifest phát hành.
- Với hạ tầng chung, đọc hợp đồng platform đang dùng trước khi thay đổi. Dùng `shared-airflow-operations` nếu có. Giữ ngân sách tài nguyên, đăng ký project, volumes và lịch DAG. Giữ nguyên tệp đã có khi bootstrap, chỉ khởi tạo platform mới trong thư mục trống.
