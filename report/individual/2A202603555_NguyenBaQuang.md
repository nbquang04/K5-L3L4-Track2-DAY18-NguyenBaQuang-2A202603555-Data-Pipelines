# Báo cáo cá nhân — Lab 18: Data Pipelines

## 1. Thông tin

- Họ và tên: Nguyen Ba Quang.
- MSSV: 2A202603555.
- Khóa, level, track: K5 · L3 · Track2 · Day18.
- Lớp: L3.
- Repo bài nộp: https://github.com/nbquang04/K5-L3L4-Track2-DAY18-NguyenBaQuang-2A202603555-Data-Pipelines
- Commit code và bằng chứng: `696b8bc` — `Complete Lab 18 pipeline milestones and verification evidence`. Báo cáo được bổ sung trong commit tiếp theo trên cùng nhánh `main`.
- Môi trường kiểm tra: Windows 11, Python 3.12.10, pytest 8.4.2 trong `.venv`.

## 2. Tóm tắt cách làm

Bài thực hành hoàn thiện bảy hàm trong [template.py](../../lab/src/template.py), tương ứng năm milestone. M1 đối chiếu trạng thái hiện tại của bảng nguồn với lịch sử CDC. M2 đặt lần ghi vận đơn và outbox trong cùng transaction, sau đó định tuyến sự kiện theo loại aggregate và khóa vận đơn. M3 dùng consumer ghi sink trước khi commit offset để kiểm tra hành vi crash/replay. M4 mô phỏng WAL bị giữ lại bởi replication slot và hai cách phục hồi. M5 kiểm tra schema ứng viên với schema mới nhất của subject theo các quy tắc BACKWARD được cấp.

Các milestone là các thí nghiệm cục bộ riêng biệt. Luồng outbox ở M2 không được kết nối thành một hệ thống dịch vụ thật với thí nghiệm CDC ở M3. SQLite lưu dữ liệu trong bộ nhớ; WAL, replication slot, Kafka và registry đều là mô hình giảng dạy. Kết quả không chứng minh đã vận hành PostgreSQL, Kafka hoặc Debezium thật.

## 3. Kết quả và bằng chứng

Các log dưới đây được ghi trực tiếp từ đầu ra chương trình và pytest:

| Phép kiểm | Kết quả | Bằng chứng |
|---|---|---|
| Kiểm tra FROZEN | 17/17 tệp khớp manifest | [frozen.txt](../../lab/results/frozen.txt) |
| Smoke M1–M5 | Kết thúc không crash | [smoke.txt](../../lab/results/smoke.txt) |
| Autograder core | 10 passed | [pytest-core.txt](../../lab/results/pytest-core.txt) |
| Edge cases và FROZEN | 18 passed | [pytest-edge.txt](../../lab/results/pytest-edge.txt) |
| Toàn bộ bộ test | 33 passed | [pytest-all.txt](../../lab/results/pytest-all.txt) |
| Số liệu chi tiết M1, M3, M4, M5 | Đầu ra JSON từ các hàm thực thi | [milestone-results.json](../../lab/results/milestone-results.json) |
| Chi tiết M2 | Commit, rollback và ba thông điệp cùng key | [m2-results.json](../../lab/results/m2-results.json) |
| Đối chiếu phiên bản code và log | Lệnh chạy, exit code, thời điểm kiểm tra UTC và SHA-256 | [verification.json](../../lab/results/verification.json) |

Lệnh tái hiện từ root trên PowerShell:

```powershell
.venv\Scripts\python.exe lab/tools/check_frozen.py
.venv\Scripts\python.exe lab/src/template.py
.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -v
.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -v --basetemp=.venv/pytest-handover-edge
.venv\Scripts\python.exe lab/tools/test_lab.py -q --basetemp=.venv/pytest-handover-all
```

Code và bằng chứng được lưu trong commit `696b8bc`. Trường `git_head_at_check` trong `verification.json` ghi HEAD trước khi tạo commit này; trường `code_status` mô tả working tree tại thời điểm chạy kiểm tra.

SHA-256 của `lab/src/template.py` tại lượt kiểm tra cuối là `ec622871fed7b4527e87db0554533384bcd2f3eb6461ff1589daa334f5dd4a5d`. Tệp `verification.json` ghi hash của code và từng bằng chứng để đối chiếu với trạng thái working tree được kiểm tra. Hash này không thay thế mã commit nộp bài hoặc manifest FROZEN của đề.

### M1 — Delete Visibility

`run_delete_visibility_drill` tạo slot `logix_m1_slot` tại LSN 0 trước khi nạp 10 vận đơn. Sau đó, `LX-HOP-001` được cập nhật qua ba trạng thái và `LX-DEL-001` bị xóa cứng.

Batch trả về 9 vận đơn, không chứa `LX-DEL-001`; hai cờ `batch_saw_delete` và `batch_saw_intermediate_failed` đều bằng `false`. CDC trả về đúng một sự kiện xóa cho `LX-DEL-001`, với `op="d"`, `lsn=14`, `before` chứa dòng trước khi xóa và `after=null`; tiếp theo là một tombstone có `value=null`.

Lịch sử CDC của `LX-HOP-001` là `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`. Batch chỉ giữ trạng thái cuối, nên không thể tái dựng trạng thái trung gian từ lần đọc đó. Khi lọc CDC, kiểm tra payload là dictionary trước khi truy cập `op` để tránh lỗi với tombstone.

Bằng chứng: nhóm M1 trong [test core](../../lab/results/pytest-core.txt) và mục `m1` trong [số liệu chi tiết](../../lab/results/milestone-results.json).

### M2 — Transactional Outbox

`write_order_and_outbox_atomic` dùng `with db.transaction()` bao quanh cả `insert_shipment` và `insert_outbox_event`. Khi bật `fail_after_order`, hàm ném `RuntimeError` sau lần ghi vận đơn và trước lần ghi outbox. Exception truyền ra ngoài transaction để engine rollback; kiểm thử xác nhận cả bảng vận đơn và outbox đều rỗng. Trường hợp thành công, cả hai bảng đều có bản ghi.

`route_outbox_event` tạo topic `logix.outbox.event.Shipment`, dùng `str(aggregateid)` làm key, giải mã payload JSON nếu đầu vào là chuỗi và giữ `event_id`, `event_type` trong headers. Những sự kiện có cùng key được broker định tuyến vào cùng partition. Thứ tự theo key là thuộc tính cần giữ; không suy rộng thành thứ tự toàn cục giữa các partition.

Bằng chứng: ba kiểm thử M2 trong [bộ test core](../../lab/tests/autograder/test_lab.py) đều đạt trong [log core](../../lab/results/pytest-core.txt).

Lượt kiểm tra bổ sung lưu trong [m2-results.json](../../lab/results/m2-results.json) dùng vận đơn `LX-REPORT-001`, COD 620.000 VND. Sau commit có một vận đơn và một outbox. Lượt tiêm lỗi trả `Simulated mid-tx failure`, cả hai bảng đều rỗng. Ba sự kiện `CREATED`, `IN_TRANSIT`, `COD_COLLECTED` cùng key được định tuyến tới topic `logix.outbox.event.Shipment`, partition 2, lần lượt offset 0, 1, 2; payload và headers được lưu đầy đủ trong bằng chứng.

### M3 — Crash-and-Replay Proof

`consume_batch_with_sink` lấy các thông điệp chưa commit, xử lý theo thứ tự mà `poll_ordered_by_lsn` của engine cung cấp và ghi vào sink trước. Tombstone được tính vào số thông điệp đã xử lý nhưng không ghi sink. Merge xử lý create/update/read bằng upsert và delete bằng xóa theo LSN; append lưu create/update/read và bỏ qua delete.

Offset cao nhất của từng partition được theo dõi riêng. Khi đủ `crash_after_n=4`, hàm ném `SimulatedCrashError` trước mọi lần commit offset. Lượt chạy tiếp theo dùng cùng broker, group và sink nên đọc lại các thông điệp chưa commit. Sau khi hoàn thành toàn batch, consumer mới commit offset tiếp theo của từng partition.

Bốn lượt đối chứng dùng broker và sink mới độc lập:

| Lượt chạy | Số dòng | Tổng COD (VND) | So sánh |
|---|---:|---:|---|
| Merge không crash — golden | 5 | 2.650.000 | Mốc trạng thái cuối |
| Merge crash rồi replay | 5 | 2.650.000 | Khớp count, tổng tiền và SHA-256 với golden |
| Append không crash — baseline | 12 | 7.850.000 | Lưu cả các lần cập nhật và bản ghi retry |
| Append crash rồi replay | 16 | 10.900.000 | Thêm 4 dòng và 3.050.000 VND so với append baseline |

SHA-256 golden và merge sau replay đều bằng:

```text
f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56
```

SHA-256 append baseline:

```text
36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9
```

SHA-256 append sau replay:

```text
dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b
```

Append đã khác golden trước khi crash vì giữ lịch sử thay đổi và không xóa dòng cũ. Do đó, phần tăng riêng do replay được đo bằng chênh lệch với append baseline: `replay_extra_rows=4`. Bốn thông điệp đầu có tổng COD 3.050.000 VND, đúng bằng phần tổng tiền tăng thêm. Merge khớp golden nhờ upsert theo `shipment_id` cùng LSN guard và watermark xóa do engine cung cấp; đây là tính lặp lại an toàn của sink trong thí nghiệm at-least-once.

Bằng chứng: mục `m3` trong [số liệu chi tiết](../../lab/results/milestone-results.json), [log core](../../lab/results/pytest-core.txt) và [log edge](../../lab/results/pytest-edge.txt). Bộ edge kiểm tra thêm điểm crash sớm/muộn, tombstone và watermark xóa của engine.

### M4 — Replication Slot Hygiene

`run_slot_hygiene_drill` tạo slot tại LSN 0, pause connector rồi sinh 12 lần ghi noise, mỗi lần có thêm 4.096 byte tải mô phỏng. Lag đo được là **50.918 byte**, vượt ngưỡng cảnh báo **32.768 byte**, nên `alert_triggered=true`.

Sau `resume_connector` và `emit_heartbeat`, lag bằng **0 byte**. Khi drop slot rồi reclaim WAL, retained WAL cũng bằng **0 byte**. Trong engine, heartbeat hoạt động trên slot đã resume và tiến vị trí xác nhận. Drop slot dùng cho tình huống không cần duy trì lượt CDC đó; không phải thao tác thay thế thường xuyên cho việc theo dõi tiến độ connector.

Bằng chứng: mục `m4` trong [số liệu chi tiết](../../lab/results/milestone-results.json) và test M4 trong [log core](../../lab/results/pytest-core.txt).

### M5 — Schema Evolution BACKWARD

`check_schema_evolution_backward` so sánh schema ứng viên với schema mới nhất của subject. Chỉ ứng viên tương thích mới được `register_raw`, nên lần bị từ chối không làm tăng số version.

| Schema ứng viên | Kết quả | Version đăng ký | Giải thích |
|---|---|---|---|
| v1 baseline | Chấp nhận | 1 | Subject chưa có schema |
| v2 thêm `cod_fee_vnd` | Chấp nhận | 2 | Trường mới có `default=0` |
| v3 thêm `customs_clearance_code` | Từ chối | Không có | Trường bắt buộc mới không có default |
| v4 đổi `cod_amount_vnd` | Từ chối | Không có | Type thay từ `int` sang `string` |

Hai trường bị từ chối được trả về trong `breaking_fields`, cùng lý do cụ thể trong `reasons`. Sau các lần thử, schema mới nhất vẫn là v2. Đây là tập quy tắc BACKWARD giản lược của lab, không bao phủ toàn bộ quy tắc Avro hoặc một registry production.

Bằng chứng: mục `m5` trong [số liệu chi tiết](../../lab/results/milestone-results.json) và hai test M5 trong [log core](../../lab/results/pytest-core.txt).

### Tham khảo Docker/dbt

Các cấu hình tham khảo được đọc để đối chiếu với mô hình cục bộ; không chạy stack Docker và không có bằng chứng vận hành dịch vụ thật. Trong [connector JSON](../../docs/references/docker/debezium-postgres-connector.json), publication, danh sách bảng và slot mô tả phạm vi CDC cùng vị trí tiếp tục đọc; Outbox Event Router lấy `aggregateid` làm key và `aggregatetype` để định tuyến topic. [Docker Compose](../../docs/references/docker/docker-compose.yml) đặt `wal_level=logical` cho PostgreSQL.

[Mô hình dbt](../../docs/references/docker/dbt_fct_cod_settlement.sql) cấu hình incremental merge theo `shipment_id`, chọn bản ghi mới nhất theo LSN và đánh dấu delete bằng `is_deleted`. Cách này khác merge sink của engine, vốn xóa dòng vật lý và giữ watermark xóa riêng.

## 4. Quyết định kỹ thuật

Quyết định chính là trì hoãn commit offset đến khi xử lý xong toàn batch. Đầu vào là các thông điệp chưa commit của một consumer group; đầu ra gồm dữ liệu đã ghi ở sink và offset tiếp theo cho từng partition. Khi crash giữa batch, dữ liệu sink đã ghi vẫn tồn tại trong đối tượng sink của thí nghiệm, còn offset giữ nguyên để lượt sau replay.

Đánh đổi là có thể xử lý lại cả phần đầu batch. Merge giảm tác động của replay bằng khóa vận đơn và LSN guard; append thêm dòng nên làm lệch số liệu. Bốn lượt đối chứng tách ảnh hưởng vốn có của append khỏi ảnh hưởng tăng thêm do replay. Mô hình này không triển khai transaction phân tán giữa Kafka và cơ sở dữ liệu, cũng không chứng minh khôi phục sau khi tiến trình thật mất toàn bộ trạng thái trong RAM.

## 5. Khó khăn và cách xử lý

Lượt kiểm tra ban đầu cho thấy starter chạy được nhưng 10 test core đều thất bại do các hàm còn trả giá trị mặc định. Mỗi TODO được thay bằng thao tác thực trên engine; sau đó toàn bộ 33 test đạt.

Python toàn hệ thống có pytest 9.2.0, khác phiên bản 8.4.2 được khóa trong requirements. Môi trường `.venv` được tạo và cài dependency theo `lab/config/requirements.txt` để các lượt kiểm tra cuối dùng đúng phiên bản của đề.

Khi chạy nhóm test FROZEN, pytest gặp `PermissionError: [WinError 5]` tại thư mục tạm `C:\Users\quang\AppData\Local\Temp\pytest-of-qnboke04`. Cách xử lý là truyền `--basetemp` tới một thư mục riêng bên trong `.venv`. Bộ test tạo bản sao release đã loại `.venv`, nên thư mục tạm này không bị sao chép lồng vào chính nó. Không sửa engine, test hoặc manifest để xử lý lỗi môi trường.

## 6. Tự đánh giá và trạng thái nộp bài

| Checkpoint | Tình trạng theo kiểm tra cục bộ | Điểm tối đa trong rubric |
|---|---|---:|
| CP1 / M1 | Đủ kết quả batch, CDC delete, tombstone và trạng thái trung gian | 15 |
| CP2 / M2 | Test commit, rollback và routing đều đạt | 20 |
| CP3 / M3 | Merge khớp golden; append có đối chứng và đo phần tăng do replay | 35 |
| CP4 / M4 | Có cảnh báo lag; heartbeat và drop/reclaim đưa chỉ số về 0 | 15 |
| CP5 / M5 | Chấp nhận v1/v2; từ chối v3/v4 với tên trường và lý do | 15 |

Các kết quả cục bộ đáp ứng phép kiểm M1–M5; điểm chính thức còn phụ thuộc TA đối chiếu code, bằng chứng và phần giải thích. Báo cáo không quy số test đạt thành điểm chấm chính thức.

Thông tin cá nhân đã được xác nhận: Nguyen Ba Quang, MSSV 2A202603555, lớp L3. Tên repo vẫn giữ `L3L4` theo quy ước tên repo trong hướng dẫn nộp bài. Code và log được chốt tại commit `696b8bc`; báo cáo được commit tiếp theo trên nhánh `main`. Việc nộp link LMS cần được thực hiện bằng tài khoản học viên; báo cáo không xác nhận đã nộp LMS.

### AI hỗ trợ

ChatGPT/Codex hỗ trợ đọc yêu cầu, triển khai các hàm TODO, xử lý lỗi môi trường, chạy kiểm thử và soạn báo cáo dựa trên kết quả thực thi. Kết quả được đối chiếu bằng bộ test của dự án và kiểm tra FROZEN; log thực tế được lưu trong `lab/results`. Các phép kiểm này chưa thay thế việc học viên tự rà soát, chạy lại và giải thích code.

## 7. Tài liệu tham khảo

- [README của dự án](../../README.md): phạm vi và cách chạy.
- [Student Guide](../../docs/student_guide.md): hướng dẫn M1–M5 và bốn lượt đối chứng.
- [Rubric](../../docs/RUBRIC.md), [quy định](../../docs/RULES.md) và [hướng dẫn nộp](../../docs/SUBMISSION.md).
- [Engine được cấp](../../lab/src/pipeline_engine.py) và [bộ test](../../lab/tests/autograder/test_lab.py): contract API và hành vi được kiểm tra.
- [Giới hạn mô phỏng](../../docs/references/README.md) và cấu hình Docker/dbt kèm repo.
