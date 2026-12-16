# Roadmap cải tiến LapLapTech

[Luồng hiện tại](../architecture/data_flow.md) đã có lookback chung, CLI recovery, streaming event, kiểm tra trước khi công bố 12 bảng Gold và DAG theo tầng. Các mục dưới đây phân biệt phần đã kiểm chứng trên môi trường thử với phần cần triển khai hoặc đo thêm.

Ưu tiên khả năng phục hồi và độ đúng dữ liệu. Các đường dẫn ghi **dự kiến tạo** mô tả đề xuất. Dùng [hướng dẫn Cosmos](cosmos.md) để nhận diện release thực tế.

## Chọn thứ tự và phạm vi

| Thứ tự | Hạng mục | Cải thiện điều gì? | Kiến thức chính | Ưu tiên |
|---|---|---|---|---|
| 1 | [Backup/restore có kiểm chứng](#1-backup-và-restore-có-kiểm-chứng) | Có thể phục hồi data, quyền và điều phối khi sự cố | RPO/RTO, logical backup, restore drill | Làm trước |
| 2 | [Lookback thống nhất và recovery backfill](#2-lookback-thống-nhất-và-recovery-backfill) | Event đến muộn/sửa dữ liệu cũ đi đúng từ nguồn đến Gold | Incremental correctness, idempotency, writer coordination | Đã có lookback chung và recovery CLI; còn correction incremental |
| 3 | [Công bố Gold và cache](#3-publish-gold-nhất-quán-và-cache-theo-phiên-bản) | Duy trì một snapshot cho dashboard | Giao dịch, cache, phục hồi | Đã kiểm chứng giao dịch, còn cache theo phiên bản |
| 4 | [Data contracts và quarantine](#4-data-contracts-và-quarantine-có-lý-do) | Biết dữ liệu nào bị từ chối và vì sao | Schema evolution, validation, audit | Sau khi recovery ổn định |
| 5 | [Đo và tối ưu extraction/query](#5-đo-và-tối-ưu-extraction-cùng-truy-vấn) | Giảm RAM và khối lượng quét khi replay | Streaming, index, kế hoạch truy vấn | Đã stream event, còn quét lịch sử |
| 6 | [Lịch sử catalog/SCD Type 2](#6-lịch-sử-catalog-và-scd-type-2) | Phân tích theo catalog tại thời điểm phù hợp | Temporal modeling, surrogate keys, as-of joins | Khi có nhu cầu lịch sử |
| 7 | [Cosmos và consumer theo Asset](#7-cosmos-và-consumer-theo-asset) | Gom model theo tầng và quản lý retry | dbt graph, Airflow Assets | Đã có 8 task, consumer tùy nhu cầu |

Trước khi thay đổi hạ tầng dùng chung, đọc hợp đồng platform hiện hành, đợi các writer liên quan kết thúc và giữ nguyên cấu hình cùng trạng thái lịch của các dự án khác. Chỉ thử lỗi trên PostgreSQL test hoặc môi trường cô lập.

## 1. Backup và restore có kiểm chứng

### Vấn đề và kết quả cần đạt

Đã có hướng dẫn và backup local, nhưng chưa có bài diễn tập hoàn chỉnh chứng minh có thể restore data/quyền/metadata. Named volume giữ dữ liệu qua stop không phải backup độc lập; Git private chỉ giữ source, không chứa database và secrets cần phục hồi.

Cần trả lời được: mất tối đa bao nhiêu dữ liệu chấp nhận được (**RPO**), mất bao lâu để phục hồi (**RTO**), và phục hồi từ những thành phần nào. Đặt mục tiêu thực tế sau lần đo đầu, không tự gắn nhãn có HA/DR.

```mermaid
---
config:
  look: classic
---
flowchart TB
    LIVE[("Warehouse + metadata đang dùng")] --> BACK["Backup từng database<br/>manifest và cấu hình cần thiết"]
    BACK --> COPY["Bản sao ngoài volume gốc<br/>quyền truy cập riêng"]
    COPY --> ISO[("PostgreSQL restore cô lập<br/>volume và network riêng")]
    ISO --> CHECK["Kiểm data / ownership / ACL"]
    CHECK --> APP["Thử reader và model checks"]
    APP --> REPORT["Restore report + thời gian thực tế"]
```

### Sửa ở đâu?

| Hiện có | Thay đổi dự kiến |
|---|---|
| [Docker guide](../guides/docker.md), [testing](../guides/testing.md) | Bổ sung quy trình restore và cách đọc kết quả |
| [Provisioning roles](../../scripts/provision_access.py) | Tham chiếu quyền mong đợi; không tự chạy admin migration lên target lạ |
| [System verifier](../../scripts/verify_local_stack.py) | Tách probe nào dùng được trên restore target khỏi probe bắt buộc live platform |
| Dự kiến tạo `scripts/restore_drill.py` | Wrapper/probe có allowlist target cô lập, manifest và report; không tự xóa volume |
| Tests trong `tests/` | Kiểm target guard, backup thiếu thành phần và quyền sau restore |

### Làm như thế nào?

1. Ghi source commit/image IDs, phiên bản PostgreSQL, inventory, counts, watermark, owners và quyền reader/pipeline. Ghi cả danh sách DAG/pause state trước bảo trì.
2. Backup riêng database LapLapTech và database metadata Airflow; lưu manifest checksum/thời gian/source version. `pg_dump` một database không chứa toàn bộ roles cấp cluster: cần phương án tạo lại đúng role/ACL và giữ bí mật credential cần thiết.
3. Giữ `.env`, Fernet/key/config cần phục hồi ở nơi private có quyền truy cập phù hợp, tách khỏi report công khai. Không upload database/role hashes/password vào CI artifact hay Git. Không restore toàn bộ globals của shared cluster chỉ để khôi phục LapLapTech.
4. Restore sang instance/volume/network riêng, host port riêng. Có thể giữ tên database trong instance cô lập để kiểm ownership; điều đó không làm wrapper live mặc nhiên chấp nhận endpoint mới. Viết guard restore riêng, không tắt guard production để chạy thử.
5. Kiểm row counts, ID/version/payload đại diện, schemas/views, ownership và default privileges. Thử reader SELECT Gold, bị chặn raw/ghi; thử pipeline không có quyền admin.
6. Diễn tập metadata ở đợt riêng: instance Airflow thử nghiệm tương thích, giữ DAG paused, không mount Docker socket hoặc source config cho phép ghi warehouse thật. Kiểm run history, login và khả năng giải mã thông tin cần Fernet key.
7. Ghi report: những gì đã restore, phần chưa thử, thời gian, sai khác và thao tác cần thiết. Dọn chỉ tài nguyên test do bài này tạo sau khi giữ bằng chứng.

**Nghiệm thu:** có restore thực sự và probe thành công, không chỉ liệt kê được archive; live data/keys/pause states và project khác không đổi. **Quay lại:** dừng target test, giữ source/backup gốc; không có bước ghi ngược vào live trong bài diễn tập.

Tài liệu nền: [PostgreSQL backup/restore](https://www.postgresql.org/docs/16/backup.html), [pg_dump và phạm vi roles](https://www.postgresql.org/docs/16/app-pgdump.html).

## 2. Lookback thống nhất và recovery backfill

**Baseline 29/10/2026:** [kiểm định chức năng](../validation/functional_check_2026-10-29.json) ghi các tình huống tái hiện bằng fixture trước khi sửa. Report lịch sử giữ nguyên để so sánh.

| Quan sát trên fixture | Quyết định tiếp theo |
|---|---|
| Event ngoài cửa sổ có thể bị bỏ trong lượt thường | Chọn khoảng và chạy recovery khi nguồn còn dữ liệu |
| Backfill đã vào Raw nhưng nằm ngoài cửa sổ Silver | Recovery chạy full build và reconcile sau backfill |
| Correction từ hợp lệ sang thiếu session để lại row Silver cũ | Full rebuild phục hồi; cần xử lý invalidation rõ nếu muốn recovery incremental |
| Baseline Raw đổi sang 10800 giây nhưng Silver vẫn 2 giờ | Raw và Silver giờ đọc cùng cấu hình đã validate; fixture 3 giờ phải qua incremental |
| Bốn lượt incremental gây lệch đều bị `assert_raw_to_silver` chặn | Giữ test này làm acceptance gate, không bỏ test để pipeline xanh |

Cách chạy lại fixture ở [testing mục 9](../guides/testing.md#9-kiểm-định-lookback-và-late-arriving-data). Thời gian fixture mô tả bài thử nhỏ và không dùng để chọn RAM/index hoặc suy tỷ lệ late data thật.

### Vấn đề và kết quả cần đạt

Raw và Silver dùng `INGESTION_LOOKBACK_SECONDS` mặc định 7200 và giữ MAX watermark riêng. Recovery CLI đọc nguồn theo `[start,end)` rồi full build từ Raw. Lịch Airflow tiếp tục dùng luồng incremental.

Correction từ hợp lệ sang thiếu name/session còn có thể để lại bản Silver cũ trong lượt incremental. Full rebuild trong recovery sửa được trường hợp correction đã vào Raw. Khi cần tự xử lý trong lượt thường, thêm test cho ID chuyển trạng thái rồi thiết kế cập nhật/xóa bản Silver theo tập ID thay đổi.

```mermaid
---
config:
  look: classic
---
flowchart TB
    CFG["Một cấu hình lookback đã validate"] --> RAW["Raw incremental window"]
    CFG --> SIL["Silver incremental window"]
    PAUSE["Pause và drain writers"] --> BASE["Baseline IDs / versions / totals"]
    BASE --> BF["Backfill nguồn theo start/end"]
    BF --> F["Freshness raw"]
    F --> BUILD["Full build toàn graph<br/>khi dimension cũng refresh"]
    BUILD --> REC["Đối soát ID/version và Gold/ngày"]
    REC --> READ["Kiểm dashboard bằng reader"]
    READ --> RESUME["Khôi phục pause state đã ghi"]
```

### Sửa ở đâu?

| Thành phần | Trạng thái |
|---|---|
| [Ingestion](../../ingestion/clickhouse_to_postgres.py) | Hàm đọc/validate lookback thống nhất, giữ ngữ nghĩa version và range |
| [Stage entrypoint](../../scripts/run_airflow_stage.py) | Truyền cấu hình đã validate vào dbt và mở rộng report recovery |
| [Silver event](../../dbt/models/silver/silver_user_event_tracking.sql), [macro](../../dbt/macros/event_lookback_seconds.sql) | Dùng cùng biến môi trường đã kiểm |
| [Fixture](../../scripts/dev_fixtures.py), [ingestion tests](../../tests/test_ingestion.py), [dev runner](../../scripts/run_dev_pipeline.py) | Thêm tình huống late/correction, so ID/version/payload và Gold |
| [Recovery CLI](../../scripts/Invoke-LocalRecovery.ps1) và [runtime](../../scripts/recover_pipeline.py) | Chạy thủ công trong Docker với kiểm tra range/target, snapshot và report |
| [Ingestion guide](../guides/ingestion.md), [dbt guide](../guides/dbt.md) | Một đường recovery có checkpoint; ghi rõ phạm vi dimension/full graph |

### Làm như thế nào?

1. Viết fixture tái hiện lỗi trước. Giữ test rollback, replay và concurrency hiện có; không dùng nguồn thật để tạo dữ liệu lỗi giả.
2. Dùng một cấu hình số nguyên không âm, mặc định 7200, validate cả lượt đầu/backfill và incremental. Thử 0, 7200 và một giá trị khác; giá trị lỗi phải fail, không âm thầm thành 0. Không ghép chuỗi chưa validate vào SQL.
3. Giữ watermark là server-received timestamp, điều kiện đầu cửa sổ bao gồm và timezone ngày/tháng hiện hành. Chưa thay nó thành event-time hoặc thêm checkpoint ledger trong cùng thay đổi nhỏ này.
4. Wrapper recovery đọc đủ start/end có timezone, kiểm đúng target và chạy theo trần Docker hiện có. Chặng đầu dùng cửa sổ bảo trì: pause DAG, đợi hết runs/tasks và kiểm CLI writers; không chạy recovery chồng lịch.
5. Backfill raw rồi full build toàn graph khi giữ hành vi refresh năm dimension. Chỉ rebuild nhánh event không cập nhật các Gold chỉ phụ thuộc catalog. Full-refresh cũng loại row Silver cũ nay không còn đạt bộ lọc.
6. Ghi run/attempt, range, lookback, counts/watermarks trước–sau, ID/version fixture, kết quả dbt/reconcile và reader check. Không đưa payload thật nhạy cảm vào report.
7. Lỗi ở bước nào dừng tại đó, giữ pause state để điều tra; chỉ resume sau kiểm chứng thành công. Bản catalog quá khứ và source deletes vẫn ngoài phạm vi mục này.

| Fixture bắt buộc | Kỳ vọng |
|---|---|
| Event trong cửa sổ, kể cả mốc đầu | Được đọc; replay không tăng ID |
| Event mới xuất hiện nhưng timestamp ngoài cửa sổ | Lượt thường bỏ qua có chủ đích; backfill phục hồi |
| Event đúng `start` / đúng `end` | Bao gồm start, loại end |
| Correction có version mới hơn nhưng vẫn ngoài cửa sổ thường | Raw nhận bản mới; rebuild cập nhật Silver/Gold đúng |
| Cùng ID/timestamp nhưng payload khác | Giữ hành vi fail, không tự chọn một bản |
| Event hợp lệ bị sửa thành thiếu name/session | Recovery loại bản Silver cũ, tổng ngày được sửa |
| Event qua nửa đêm Việt Nam | Event/session-day đi đúng ngày |
| Sai database, range lỗi hoặc đọc watermark lỗi | Fail đúng điểm, không full extraction bất ngờ |

**Nghiệm thu:** có chuỗi thường → backfill → rebuild → reconcile → replay chứng minh đúng ID/version/payload và KPI ngày; inventory/tests hiện có vẫn đạt. **Quay lại:** cấu hình mặc định 7200 vẫn tương thích; giữ backup/baseline trước recovery, không rollback bằng xóa raw tùy tiện.

Trước khi thêm backfill DAG độc lập cần thiết kế phối hợp writer xuyên DAG/CLI. `max_active_runs=1` của hai DAG không khóa lẫn nhau; advisory transaction lock của một bảng không giữ qua nhiều task/container. Không giữ lock bằng XCom hay giả định pause một DAG chặn mọi writer. [Incremental models của dbt](https://docs.getdbt.com/docs/build/incremental-models).

## 3. Publish Gold nhất quán và cache theo phiên bản

### Đã kiểm chứng

[Runtime](../../scripts/run_airflow_stage.py) dựng ứng viên theo run, kiểm kết quả dbt và đối soát trước khi công bố. Dữ liệu 12 bảng phục vụ cùng cờ `published` thay đổi trong một giao dịch. [Dashboard](../../streamlit_app/data.py) đọc một snapshot chỉ đọc và cache chung 300 giây. Asset thông báo kết quả task. PostgreSQL bảo đảm tính nhất quán khi công bố.

[Thử lỗi ở bảng thứ 12](../validation/streaming-replay-2026-12-16.md) xác nhận rollback 41.932 dòng chèn ở 11 bảng trước đó, retry an toàn và reader đang mở vẫn thấy bản cũ. Gold vẫn thay 42.089 dòng khi replay. Chi phí ghi gồm commit có trung vị 0,083 giây trên DB thử.

### Phần còn mở

- Nếu cần hiển thị phiên bản mới ngay sau commit, đo độ trễ cache trước khi bổ sung mã phiên bản. Kiểm tra cả reader mở trước commit, phiên mới và nút refresh.
- Diễn tập khôi phục **sau** commit bằng backup và kiểm tra lại quyền reader, watermark cùng KPI. Cờ published không lưu lịch sử để quay về phiên bản trước.
- Trước khi áp dụng chính sách dọn ứng viên lỗi, lập danh sách theo run, loại trừ run active và trường hợp còn retry. Giữ bằng chứng phục vụ điều tra.

[Tài liệu transaction isolation](https://www.postgresql.org/docs/16/transaction-iso.html) giúp phân biệt transaction publication với consistency của nhiều request.

## 4. Data contracts và quarantine có lý do

### Vấn đề và kết quả cần đạt

Snapshot mới kiểm tập tên cột; type/nullability chưa có hợp đồng đầy đủ. Event kiểm ID/timestamp nhưng chuỗi JSON sai hoặc shape bất ngờ vẫn có thể làm dbt lỗi. Event thiếu name/session bị lọc khỏi Silver mà chưa có nơi thống kê nguyên nhân.

Cần nhận biết schema drift trước khi thay target và phân loại chính xác row hợp lệ/bị từ chối. Quarantine là vùng cách ly phục vụ điều tra/replay, không phải cách âm thầm bỏ lỗi cho task xanh.

```mermaid
---
config:
  look: classic
---
flowchart TB
    SRC["Batch + source schema"] --> CONTRACT{"Schema contract tương thích?"}
    CONTRACT -->|"không"| STOP["Dừng batch<br/>giữ target và drift report"]
    CONTRACT -->|"có"| ROW["Validate từng row / JSON"]
    ROW --> GOOD["Accepted staging"]
    ROW --> BAD[("Quarantine + reason code")]
    GOOD --> POLICY{"Policy chất lượng đạt?"}
    BAD --> POLICY
    POLICY -->|"đạt"| LOAD["Load / build và audit"]
    POLICY -->|"không đạt"| FAIL["Fail rõ ràng<br/>không publish"]
```

### Sửa ở đâu?

| Source hiện có | Thay đổi dự kiến |
|---|---|
| [Ingestion](../../ingestion/clickhouse_to_postgres.py) | Thay so tên cột đơn thuần bằng compatible schema validation và row validation |
| Dự kiến tạo `ingestion/contracts.py` | Contract version, column/type/nullability và reason codes |
| [Silver event](../../dbt/models/silver/silver_user_event_tracking.sql), [source/model tests](../../dbt/models/model_tests.yml) | Đồng bộ điều kiện hợp lệ, kiểm accepted/rejected và không còn filter mơ hồ |
| [Provisioning](../../scripts/provision_access.py), [reconcile](../../scripts/run_airflow_stage.py) | Nếu thêm quarantine/audit objects thì cấp quyền và kiểm inventory đúng loại |
| Fixture, tests, [ingestion guide](../guides/ingestion.md) | Test drift, JSON shape, reason count và replay sau sửa |

### Làm như thế nào?

1. Liệt kê schema thực tế và phân loại thay đổi: thêm cột được chấp nhận hay fail, đổi kiểu có mất dữ liệu không, cột nào bắt buộc. Không tự động cast mọi thứ sang text cho qua contract.
2. Validate ID/timestamp/JSON trước ghi. Phân biệt JSON syntax sai, shape sai, device ID không hợp lệ, thiếu session/name và missing dimension reference. Timestamp hữu hạn chưa đủ: chốt policy cho timestamp tương lai bất thường để tránh đẩy MAX watermark sai.
3. Chốt nơi cách ly và semantics trước code: dự kiến lưu run/source ID/version, reason code, contract version, thời điểm phát hiện; payload chỉ giữ khi cần và có quyền/retention phù hợp. Dashboard reader không được đọc quarantine.
4. Chọn fail policy rõ theo loại dữ liệu. Schema drift phá vỡ contract hoặc snapshot catalog không đầy đủ nên dừng; không publish catalog thiếu hàng chỉ vì đã tách hàng lỗi. Nếu cho phép partial event batch phải ghi tỷ lệ/reasons và completeness status, không gọi đó là full success không điều kiện.
5. Với mỗi batch phải đối chiếu input = accepted + rejected theo đơn vị row đã chốt; dedup/version filtering là số đo riêng để không đếm lẫn. Bổ sung cảnh báo/report dễ điều tra.
6. Replay row đã sửa qua cùng dedup/version rules. Không làm mất event chỉ vì quarantine chứa cùng ID; không tự thay payload khi version bằng nhau xung đột.

**Nghiệm thu:** fixtures thêm/xóa/đổi kiểu cột, malformed JSON, sai shape, NULL fields và future timestamp cho kết quả policy dự kiến; không truncate target trước validation lỗi; rejected rows có lý do truy vết. **Quay lại:** giữ target/backup cũ và contract version trước, không DROP quarantine khi rollback code.

## 5. Đo và tối ưu extraction cùng truy vấn

### Đã đo trên 800.570 event

[Benchmark ClickHouse](../validation/streaming-replay-2026-12-16.md) ghi nhận đỉnh RAM nạp full giảm từ 1.991,9 xuống 302,6 MiB khi đọc 98 block và COPY trong một giao dịch. Năm bảng danh mục vẫn nạp nguyên bảng. Đối soát lịch sử trả đủ 37 số đếm, trung vị giảm từ 9,604 xuống 6,016 giây.

### Phần còn mở

1. Đo replay hỗn hợp với ID mới, cũ, không đổi, sửa và trùng ở biên lookback. Trong lượt đo 21 event không đổi, PostgreSQL vẫn quét Raw và loại 800.549 dòng Silver khi lọc. So số block đọc, block tạm, thời gian và số dòng ghi thật.
2. Đánh giá riêng chi phí index khi full build và khi replay. Bốn index tăng 66,7 MiB, full build Silver event tăng từ 18,81 lên 22,51 giây. Tránh tăng ngân sách chung để che chi phí này.
3. Thử JSON rộng và catalog lớn hơn trên DB cô lập. Giới hạn số dòng mỗi block không giới hạn số byte. Chỉ mở rộng streaming sang danh mục khi có bằng chứng và vẫn giữ giao dịch riêng từng bảng.

**Nghiệm thu** · Đảo thứ tự A/B, ghi rõ tải máy và lượt làm nóng. So ID, version, checksum, KPI theo ngày và watermark trước/sau lỗi cuối stream. Dừng nếu giảm thời gian nhưng thay đổi kết quả hoặc làm yếu đối soát.

## 6. Lịch sử catalog và SCD Type 2

### Vấn đề và kết quả cần đạt

Catalog hiện full refresh; Silver/Gold join hành vi cũ với catalog hiện tại. Nếu tên/spec/brand thay đổi, rebuild có thể đổi cách phân loại lịch sử. Cần quyết định có thật sự cần câu hỏi “tại thời điểm đó laptop có thông tin gì” hay vẫn chủ đích dùng catalog hiện tại.

SCD Type 2 giữ nhiều version dimension theo khoảng hiệu lực. **Bắt đầu lưu snapshot hôm nay không khôi phục được lịch sử trước hôm nay.** Nếu nguồn không có timestamp thay đổi tin cậy thì chỉ biết thời điểm pipeline quan sát thay đổi, không được gọi đó là thời gian thay đổi thực tế ở nguồn.

```mermaid
---
config:
  look: classic
---
flowchart TB
    SNAP["Catalog snapshot mỗi lượt"] --> DIFF["So business key và tracked attributes"]
    DIFF --> SAME["Không đổi: giữ version"]
    DIFF --> CHANGE["Có đổi: đóng version cũ<br/>thêm version mới"]
    CHANGE --> DIM[("Dimension history<br/>key + valid_from + valid_to")]
    EVT["Event + thời gian đã chọn"] --> JOIN["As-of join trong khoảng hiệu lực"]
    DIM --> JOIN
    JOIN --> GOLD["Gold phân tích theo lịch sử"]
    SNAP -. "vẫn có thể phục vụ riêng" .-> CURRENT["Catalog hiện tại"]
```

### Sửa ở đâu?

| Source/phạm vi | Thay đổi dự kiến |
|---|---|
| [Ingestion snapshot](../../ingestion/clickhouse_to_postgres.py) | Giữ raw current nếu còn cần; thêm đầu vào history/run identity có kiểm soát |
| Dự kiến tạo `dbt/snapshots/` hoặc history loader | Chọn một cơ chế history đã thử; hiện repo chưa có snapshot implementation |
| [Silver laptop](../../dbt/models/silver/silver_laptop_model.sql), các dimension liên quan | Dự kiến thêm history model, surrogate key, valid intervals; giữ current model tương thích |
| Gold CPU/GPU/spec/brand | Phân biệt metric theo current catalog với historical attributes |
| Tests, fixture, docs và exposure | Kiểm interval, as-of join, định nghĩa metric và lineage mới |

### Làm như thế nào?

1. Chọn vài thuộc tính có ý nghĩa để POC và business key ổn định. Quyết định theo server-received time hay client event-time; hiện metric dùng server time nên đổi phải có lý do/nghiệm thu riêng.
2. Đánh giá dbt snapshot check/timestamp strategy hoặc loader history. Chọn theo dữ liệu nguồn thực tế; không suy timestamp từ ID benchmark. Nếu chỉ có observed time, đặt tên/giới hạn đúng nghĩa đó.
3. Với thay đổi, đóng version cũ và mở version mới; chốt interval `[valid_from,valid_to)`, khóa/version key và cách xử lý NULL. Replay cùng snapshot không tạo version mới vô nghĩa.
4. Join event vào đúng một dimension version. Event trước mốc bắt đầu lưu history phải được đánh dấu unknown/current fallback theo policy rõ ràng, không bịa valid_from quá khứ.
5. Chốt xử lý catalog biến mất khỏi snapshot: source delete, inactive hay extraction thiếu? Không tự đóng toàn bộ history khi snapshot nguồn bị lỗi/rỗng.
6. Kiểm fanout và relationship trên temporal join; đưa model lịch sử qua publication/tests trước khi dashboard dùng. Benchmark history là bài riêng nếu cần, không gộp ID lớn nhất thành “latest by time”.

**Nghiệm thu:** fixture một laptop đổi spec/brand qua hai mốc; event hai phía và đúng ranh giới join đúng một version, replay không thêm version, tổng events không bị nhân đôi. **Quay lại:** giữ current models/Gold version trước; history mới không bị xóa khi tắt consumer thử nghiệm.

## 7. Cosmos và consumer theo Asset

[Manifest mới](cosmos.md) chạy 3 tầng, test toàn graph và kiểm kết quả trước reconcile. Manifest cũ giữ task riêng cho từng model. Producer chính theo cron và chỉ phát validated Gold Asset khi reconcile thành công. Việc thêm consumer theo Asset vẫn là đề xuất.

Khi có report/export thực sự cần chạy theo dữ liệu mới, thêm consumer thủ công trên DB test trước. Sau đó nối consumer với Gold Asset, đặt ID riêng, thử tình huống producer lỗi hoặc retry và kiểm tra quyền đọc của consumer. Chỉ chuyển sang lịch theo Asset sau khi xác nhận consumer không chạy trùng hoặc đọc nhầm phiên bản.

## Quy tắc hoàn tất áp dụng cho cả bảy mục

1. Ghi baseline và viết fixture/failure case trước phần thay đổi có rủi ro dữ liệu. Không đổi nhiều semantics cùng lúc nếu chưa chứng minh riêng từng phần.
2. Giữ target guards, reader/pipeline separation và resource budgets; không dùng admin để che lỗi quyền runtime.
3. Chạy kiểm tra đúng phạm vi: unit/guard → isolated PostgreSQL integration → fixture full build/replay → live run có kiểm soát nếu cần. Parse thành công không thay execution; test bị skip phải ghi rõ.
4. Sau nghiệm thu cập nhật [data flow](../architecture/data_flow.md), guide liên quan, verifier/CI và inventory. Model/tests tăng hợp lý thì cập nhật baseline, không cố giữ số 31/47 bằng bỏ test.
5. Báo cáo ghi commit/image, target, phạm vi, kết quả và giới hạn, không secrets. Chỉ đánh dấu hoàn tất sau khi có bằng chứng thực thi.

Bảo trì đi cùng các mục: pin image digest khi phát hành; giữ backup mới và bản trước đã restore được; lập retention dry-run cho logs/artifacts/candidates theo run/version và chỉ xóa sau khi xác định không còn dùng. Không tự xóa database volume, key/config hay backup cuối cùng. Clean-machine smoke cần kiểm riêng trước khi tuyên bố người khác clone là chạy được trên mọi môi trường.

**Ưu tiên tiếp theo** · Diễn tập backup/restore, xử lý event chuyển từ hợp lệ sang không hợp lệ trong lượt incremental và đo replay hỗn hợp. SCD và consumer theo Asset chờ nhu cầu sử dụng.
