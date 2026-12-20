# Docker SFTP Server & Test APIs Specification

## 1. Cấu hình Docker SFTP (`serverFtpTest`)
- Tạo `docker/sftp/Dockerfile` và `docker/docker-compose.yml` để khởi chạy container tên `serverFtpTest` lắng nghe cổng `2222` (map tới cổng `22` trong container).
- User: `pmuser`, Password: `pmpass`.
- Phải tạo sẵn 2 thư mục `/upload` và `/upload/done` bên trong thư mục root của user SFTP, cấp đầy đủ quyền (`chown` và `chmod 777` hoặc sở hữu bởi `pmuser`) để lệnh tải file, upload file và lệnh `rename/move` từ `/upload` sang `/upload/done` qua JSch không bị lỗi `Permission denied`.

## 2. Yêu cầu cấu hình `application.yml`
- Tuyệt đối KHÔNG dùng biến môi trường (`${...}`). Điền thẳng toàn bộ giá trị: PostgreSQL datasource URL/user/pass, Kafka bootstrap-servers/topics, SFTP host/port/user/pass/uploadDir/doneDir, kích thước queue, số thread, retry delay, timeout.

## 3. Các Test API phục vụ kiểm thử E2E
Đặt trong `TestController` (package `com.pm.core.api`):

1. **API đẩy dữ liệu mock lên SFTP**:
   - Endpoint: `POST /api/test/sftp/mock-upload`
   - Query params mặc định: `fileCount=10`, `recordsPerFile=1000`, `gzip=true` (có thể truyền `fileCount=1000` khi stress test).
   - Chức năng: Sinh nội dung XML chuẩn 3GPP TS 32.435 (khớp 100% với `docs/02-data-contracts.md`), mỗi file đúng `recordsPerFile` (mặc định 1.000) bản ghi KPI phân bổ qua `measInfoId="1"` và `"2"`, nén `.xml.gz` (hoặc `.xml` nếu `gzip=false`), rồi upload lên `/upload` của `serverFtpTest`.
   - Trả về JSON danh sách các `remoteFilePath` đã upload thành công.

2. **API test nhận 1.000 bản tin `notifyReady`**:
   - Endpoint: `POST /api/test/notify-ready/batch`
   - Query params mặc định: `count=1000` (hoặc nhận danh sách `remoteFilePath` qua body; nếu không truyền body thì tự quét các file hiện có trong `/upload` trên SFTP hoặc tự sinh tên file khớp quy ước với API 1).
   - Chức năng: Bắn `count` (mặc định 1.000) bản tin `NotifyReadyMessage` vào Kafka topic `pm.notify.ready` để kích hoạt toàn bộ luồng Ingestion -> Scheduler -> PM Core Engine -> PostgreSQL -> Kafka AI -> Move SFTP `done`.
   - Trả về JSON thống kê số lượng bản tin đã bắn thành công và thời gian thực thi.
