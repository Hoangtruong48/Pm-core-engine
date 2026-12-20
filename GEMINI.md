# PM Core Engine - Project Rules & Architectural Invariants

## 1. Local Environment & Configuration Rules
- **NO Environment Variables in YAML**: Tuyệt đối KHÔNG dùng `${...}` trong `application.yml`. Mọi thông số phải điền thẳng giá trị trực tiếp.
- **PostgreSQL (Local)**: `localhost:5432`, database `pm_core`, username `postgres`, password `your_password`.
- **Kafka (Local)**: `localhost:9092`.
- **SFTP Mock Server (`serverFtpTest`)**: Docker chạy tại `localhost:2222`, username `pmuser`, password `pmpass`, thư mục chứa file đầu vào `/upload`, thư mục hoàn tất `/upload/done` (đều cấu hình trong `application.yml`).

## 2. Tech Stack
- Java 17 (ưu tiên dùng `record` cho DTO/Event/Payload), Spring Boot 3.3.x, Maven (`pom.xml`).
- Database: PostgreSQL (`org.postgresql:postgresql`) + `JdbcTemplate` (TUYỆT ĐỐI KHÔNG dùng Spring Data JPA / Hibernate).
- Messaging: `spring-kafka` (Batch Listener cho topic đầu vào `pm.notify.ready`, `KafkaTemplate` cho đầu ra `pm.kpi.ai`).
- SFTP & StAX: `com.github.mwiede:jsch:0.2.18`, `org.apache.commons:commons-pool2`, `com.fasterxml.woodstox:woodstox-core:6.6.2`.

## 3. Strict Architectural Invariants
1. **JDBC URL**: Bắt buộc có `reWriteBatchedInserts=true` (ví dụ: `jdbc:postgresql://localhost:5432/pm_core?reWriteBatchedInserts=true`).
2. **Database Schema (PostgreSQL)**:
   - Bảng KPI dùng Composite Primary Key `(cell_id, rop_time)` với `cell_id INT`, `rop_time BIGINT` (Epoch seconds), Zero Secondary Index, mọi cột counter `INT/SMALLINT NOT NULL DEFAULT -1`, chia Declarative `RANGE` Partition theo `rop_time`.
   - Định tuyến bảng insert theo `counter_group_id` qua `CounterGroupSqlRegistry` với `ON CONFLICT (cell_id, rop_time) DO UPDATE SET ...`.
   - Mọi câu `UPDATE` trên `tbl_pm_task` phải chủ động cập nhật `updated_at = NOW()`.
3. **File Format & Parser**:
   - Hỗ trợ file `.xml.gz` và `.xml` thuần (<= 120KB) chuẩn 3GPP TS 32.435.
   - Parser tự động kiểm tra GZIP magic bytes (`0x1F 0x8B`): nếu là GZIP thì bọc `GZIPInputStream`, nếu là XML thuần thì đọc trực tiếp bằng `XMLStreamReader` (StAX / Woodstox).
4. **Multi-threading, Backpressure & Queues**:
   - Dùng `ArrayBlockingQueue` (Bounded Queue) cho `fileQueue` và `dbQueue`.
   - Scheduler `fixedDelay = 1000ms` chỉ poll tối đa 1.000 bản ghi khi các queue nội bộ còn sức chứa.
   - SFTP Worker: gom nhóm task theo `sftpHost:sftpPort` (hoặc `stationId`), mượn kết nối từ `GenericKeyedObjectPool` có `connectTimeout`/`readTimeout`, tải dữ liệu dạng `byte[]` vào RAM.
   - 8 luồng Parse Worker: parse StAX và đẩy sang `dbQueue`.
   - Cố định 5 luồng `PostgresWorker` (tương ứng 5 kết nối DB): rút batch bằng `drainTo`, gom theo `counter_group_id`, sort trên RAM theo `(cellId, ropTimeEpochSec)` để tối ưu B-Tree page locality, cắt lô tối đa 1.000 dòng gọi `JdbcTemplate.batchUpdate`.
5. **Consistency, Traceability & SFTP Move**:
   - Mỗi bản tin mang theo `taskId` xuyên suốt các thread/queue.
   - Thứ tự thực thi bắt buộc: `PostgresWrite` thành công -> `KafkaWrite` chờ `CompletableFuture.allOf` xác nhận -> Move file SFTP sang thư mục `done` -> Batch update `status = SUCCESS` và ghi `tbl_pm_history_log`.
   - Lỗi ở bất kỳ bước nào: ghi log lỗi vào `tbl_pm_history_log`, batch update về `READY` kèm `next_retry_time` (nếu `process_count > 5` chuyển `MANUAL`), KHÔNG move file sang `done`.
6. **Self-Verification**:
   - KHÔNG tạo unit test trong `src/test`.
   - Cuối mỗi Phase hoặc sau khi chỉnh sửa, bắt buộc chạy `mvn compile` qua terminal để kiểm tra build sạch 100% và sử dụng `VerificationTestController` (`/api/verify/*`) để kiểm thử logic.

## 4. Package & Folder Structure Rules
Mọi class trong `src/main/java/com/pm/core` BẮT BUỘC tuân thủ cấu trúc phân tầng sau:
- **`controller/`**: CHỈ chứa các class `@RestController` mỏng (`TestController`, `VerificationTestController`, ...). TUYỆT ĐỐI KHÔNG đặt class/record Request, Response, inner DTO hoặc logic xử lý nặng trong `controller/`.
- **`dto/request/` & `dto/response/`**: Chứa toàn bộ Request và Response payload của REST API dưới dạng file riêng biệt.
- **`model/`**: Phân loại rõ theo ngữ nghĩa:
  - `model/entity/`: Các model/record ánh xạ bảng DB (`PmTask`, `HistoryLogEntry`, `KpiRecord`).
  - `model/message/`: Các record Kafka message (`NotifyReadyMessage`, `KpiAiMessage`).
  - `model/payload/`: Các record nội bộ lưu chuyển qua queue của engine (`FilePayload`, `StatusUpdateEvent`, `SftpServerKey`).
  - `model/enums/`: Các enum (`TaskStatus`).
- **Quy tắc bọc `impl/` cho mọi cặp Interface / Implementation (`*Impl`)**:
  - Bất kỳ đâu có cặp `Interface` và class triển khai (`*Impl`), **Interface** đặt ở package cha còn toàn bộ class **`*Impl`** bắt buộc đặt trong sub-package **`impl/`** tương ứng:
    - `repository/` + `repository/impl/` (chứa toàn bộ lớp thao tác `JdbcTemplate` và `CounterGroupSqlRegistry`).
    - `service/` + `service/impl/` (các service hỗ trợ mock/test/verify tách khỏi controller).
    - `engine/sftp/` + `engine/sftp/impl/`, `engine/state/` + `engine/state/impl/`, cùng `engine/parser/`, `engine/writer/`.
- **Các tầng khác**:
  - `config/` và `config/properties/` (dành riêng cho `@ConfigurationProperties`).
  - `ingestion/` (Kafka batch consumer đầu vào).
  - `scheduler/` (`TaskDispatcherScheduler`, `PartitionMaintenanceJob`).
  - `common/` (`exception/`, `constant/`, `util/` khi có).
