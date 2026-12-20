# PM Core Engine - Problem Statement & Processing Flow

## 1. Bài toán & Mục tiêu
- **Quy mô đầu vào**: 2.000 trạm gửi bản tin `notifyReady` (chứa thông tin SFTP và đường dẫn file PM, kích thước tối đa ~100KB–120KB) theo chu kỳ 5 phút / 10 phút.
- **Thông lượng (High-Throughput)**: Xử lý liên tục ~50 triệu bản ghi KPI/ngày (~350 triệu bản ghi/tuần), tối ưu tốc độ ghi ổn định và truy vấn theo ngày nhanh.
- **Xử lý bất đồng bộ**: Tách biệt tiếp nhận và xử lý để tránh nghẽn connection SFTP, quá tải DB và quá tải ứng dụng khi 2.000 trạm gửi đồng loạt.

## 2. Luồng xử lý chi tiết (End-to-End Pipeline)

### Bước 1: Ingestion (Tiếp nhận)
- Kafka Batch Consumer lắng nghe topic `pm.notify.ready` theo lô (tối đa 500 bản ghi/lần hoặc chờ tối đa 2s).
- Thực hiện `JdbcTemplate.batchUpdate` insert vào `tbl_pm_task` với `status = 'READY'`, `process_count = 0` (chống trùng bằng `ON CONFLICT (message_id) DO NOTHING`).

### Bước 2: Job Điều phối (Scheduler & Backpressure)
- Chạy trên 1 node với `fixedDelay = 1000ms`.
- **Backpressure**: Kiểm tra dung lượng còn trống của `fileQueue` và `dbQueue`; nếu không đủ sức chứa thì bỏ qua chu kỳ poll.
- Mỗi lần lấy tối đa 1.000 bản ghi thỏa điều kiện:
  - `status = 'READY' AND (next_retry_time IS NULL OR next_retry_time <= NOW())`
  - HOẶC `status = 'PROCESSING'` bị treo quá ngưỡng timeout (ví dụ `updated_at < NOW() - INTERVAL '5 minutes'`).
- Cập nhật theo batch: tăng `process_count = process_count + 1`, `updated_at = NOW()`.
  - Nếu `process_count > 5`: chuyển `status = 'MANUAL'`, ghi log lịch sử, không đẩy vào engine.
  - Ngược lại: cập nhật `status = 'PROCESSING'` và đẩy vào PM Core Engine.

### Bước 3: PM Core Engine (Xử lý đa luồng trên RAM)
1. **SFTP Download Worker**:
   - Gom nhóm các task có cùng địa chỉ SFTP server (`sftpHost:sftpPort`).
   - Mượn phiên từ `SftpClientPool` (`GenericKeyedObjectPool`), tải nội dung file vào `byte[]` trên RAM.
   - Đẩy `FilePayload(taskId, taskInfo, byte[] content)` vào `fileQueue` (`ArrayBlockingQueue`).
   - *Lưu ý*: Chưa move file sang thư mục `done` ở bước này để đảm bảo an toàn khi retry.
2. **Parse Worker (8 luồng)**:
   - Lấy `FilePayload` từ `fileQueue`.
   - Tự kiểm tra GZIP magic bytes; giải nén (nếu là `.gz`) và dùng StAX (`XMLStreamReader`) bóc tách ra danh sách `KpiRecord`.
   - Đăng ký tổng số bản ghi của `taskId` vào `TaskCompletionTracker` trước khi đẩy sang `dbQueue`.
   - Nếu file rỗng (0 bản ghi), đánh dấu hoàn tất trực tiếp (move `done` + `SUCCESS`).
3. **PostgresWrite (5 luồng cố định `PostgresWorker`)**:
   - Rút dữ liệu từ `dbQueue` bằng `drainTo`.
   - Phân loại theo `counter_group_id`.
   - Sắp xếp trên RAM theo Primary Key `(cellId, ropTimeEpochSec)` để tối ưu B-Tree page locality và giảm random I/O trên PostgreSQL.
   - Cắt lô tối đa 1.000 bản ghi/batch, định tuyến SQL qua `CounterGroupSqlRegistry` và thực thi `JdbcTemplate.batchUpdate` (`ON CONFLICT (cell_id, rop_time) DO UPDATE SET ...`).
4. **KafkaWrite (Tuần tự ngay sau PostgresWrite)**:
   - Chỉ khi `PostgresWrite` cho lô dữ liệu thành công mới gửi danh sách message KPI sang topic `pm.kpi.ai` bằng `KafkaTemplate`.
   - Chờ `CompletableFuture.allOf(...)` xác nhận toàn bộ message đã gửi thành công xuống broker.
5. **Tracking hoàn tất, Move SFTP `done` & Cập nhật trạng thái**:
   - `TaskCompletionTracker` theo dõi tiến độ theo từng `taskId` (dùng `ConcurrentHashMap<Long, TaskProgress>` với `AtomicInteger`).
   - Khi một `taskId` hoàn thành 100% các bản ghi ở cả `PostgresWrite` và `KafkaWrite`:
     1. Gọi `SftpMoveService` move file từ thư mục gốc sang thư mục `done` cấu hình trong `application.yml` (nếu file không còn ở nguồn do đã move ở lần trước thì bỏ qua lỗi `NoSuchFile`).
     2. Đẩy `taskId` vào hàng đợi `BatchStatusUpdater` để gom batch cập nhật `status = 'SUCCESS'`, `updated_at = NOW()` và ghi `tbl_pm_history_log`.
   - **Xử lý lỗi ở bất kỳ bước nào**:
     - Đánh dấu `taskId` thất bại trong `TaskCompletionTracker` (tránh update `SUCCESS` nhầm).
     - Đẩy vào `BatchStatusUpdater` để gom batch cập nhật `status = 'READY'`, `next_retry_time = NOW() + retryDelay`, `updated_at = NOW()` và ghi chi tiết lỗi vào `tbl_pm_history_log`.

### Bước 4: Partition Maintenance Job
- Scheduled job định kỳ (chạy khi khởi động ứng dụng và 1 lần/ngày) tự động tạo trước các bảng partition theo ngày UTC (ví dụ trước 3 ngày) cho các bảng KPI bằng `CREATE TABLE IF NOT EXISTS ... PARTITION OF ... FOR VALUES FROM (...) TO (...)` và dọn các partition quá hạn bằng `DROP TABLE IF EXISTS ...`.
