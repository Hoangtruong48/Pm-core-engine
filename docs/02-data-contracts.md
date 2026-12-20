# PM Core Engine - Data Contracts (PostgreSQL DDL, Kafka JSON & 3GPP XML)

## 1. PostgreSQL Schema (`src/main/resources/db/schema.sql`)

### 1.1 Bảng điều khiển `tbl_pm_task`
```sql
CREATE TABLE IF NOT EXISTS tbl_pm_task (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    message_id VARCHAR(64) NOT NULL,
    station_id VARCHAR(64) NOT NULL,
    sftp_host VARCHAR(128) NOT NULL,
    sftp_port INT NOT NULL DEFAULT 2222,
    remote_file_path VARCHAR(512) NOT NULL,
    rop_time BIGINT NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'READY',
    process_count INT NOT NULL DEFAULT 0,
    next_retry_time TIMESTAMP NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    CONSTRAINT uk_pm_task_message_id UNIQUE (message_id)
);

CREATE INDEX IF NOT EXISTS idx_pm_task_status_retry
    ON tbl_pm_task (status, next_retry_time, updated_at);
```

### 1.2 Bảng lịch sử `tbl_pm_history_log`
```sql
CREATE TABLE IF NOT EXISTS tbl_pm_history_log (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    task_id BIGINT NOT NULL,
    step_name VARCHAR(32) NOT NULL,
    status VARCHAR(20) NOT NULL,
    error_message VARCHAR(1000) NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pm_history_task_id
    ON tbl_pm_history_log (task_id);
```

### 1.3 Hai bảng KPI mẫu (Zero Secondary Index, Declarative RANGE Partition theo `rop_time`)
*Lưu ý: `PartitionMaintenanceJob` sẽ tự động tạo partition theo ngày UTC cho hiện tại + 3 ngày tới ngay khi ứng dụng khởi động. Dưới đây là bảng cha khởi tạo sẵn.*

```sql
CREATE TABLE IF NOT EXISTS pm_kpi_group_1 (
    cell_id INT NOT NULL,
    rop_time BIGINT NOT NULL,
    c1 INT NOT NULL DEFAULT -1,
    c2 INT NOT NULL DEFAULT -1,
    c3 INT NOT NULL DEFAULT -1,
    c4 SMALLINT NOT NULL DEFAULT -1,
    c5 SMALLINT NOT NULL DEFAULT -1,
    PRIMARY KEY (cell_id, rop_time)
) PARTITION BY RANGE (rop_time);

CREATE TABLE IF NOT EXISTS pm_kpi_group_2 (
    cell_id INT NOT NULL,
    rop_time BIGINT NOT NULL,
    c1 INT NOT NULL DEFAULT -1,
    c2 INT NOT NULL DEFAULT -1,
    c3 INT NOT NULL DEFAULT -1,
    c4 SMALLINT NOT NULL DEFAULT -1,
    c5 SMALLINT NOT NULL DEFAULT -1,
    PRIMARY KEY (cell_id, rop_time)
) PARTITION BY RANGE (rop_time);
```

### 1.4 Mẫu câu SQL Upsert trong `CounterGroupSqlRegistry`
```sql
INSERT INTO pm_kpi_group_1 (cell_id, rop_time, c1, c2, c3, c4, c5)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (cell_id, rop_time) DO UPDATE SET
    c1 = EXCLUDED.c1,
    c2 = EXCLUDED.c2,
    c3 = EXCLUDED.c3,
    c4 = EXCLUDED.c4,
    c5 = EXCLUDED.c5
```

## 2. Kafka Message Contracts

### 2.1 Đầu vào: Topic `pm.notify.ready` (`NotifyReadyMessage`)
```json
{
  "messageId": "msg-20261219-0001",
  "stationId": "STATION_001",
  "sftpHost": "localhost",
  "sftpPort": 2222,
  "remoteFilePath": "/upload/pm_station_001_0001.xml.gz",
  "ropTime": 1766131200
}
```

### 2.2 Đầu ra cho Service AI: Topic `pm.kpi.ai` (`KpiAiMessage`)
```json
{
  "taskId": 101,
  "stationId": "STATION_001",
  "counterGroupId": 1,
  "cellId": 1001,
  "ropTime": 1766131200,
  "counters": {
    "c1": 120,
    "c2": 450,
    "c3": 89,
    "c4": 12,
    "c5": -1
  }
}
```

## 3. Chuẩn file XML 3GPP TS 32.435 (cho cả StAX Parser và Mock Upload API)
- `measInfoId` ánh xạ trực tiếp sang `counter_group_id` (`"1"` -> `pm_kpi_group_1`, `"2"` -> `pm_kpi_group_2`).
- `measObjLdn` chứa `Cell=<số nguyên dương>` -> trích xuất thành `cell_id`.
- `granPeriod endTime` (ISO-8601 UTC) -> chuyển thành `rop_time` (Epoch seconds).
- `<measType p="1">c1</measType>` ánh xạ vị trí `p` sang tên cột counter tương ứng trong `<r p="1">...</r>`. Counter nào không có trong XML mặc định là `-1`.

```xml
<?xml version="1.0" encoding="UTF-8"?>
<measCollecFile xmlns="http://www.3gpp.org/ftp/specs/archive/32_series/32.435#measCollec">
  <fileHeader fileFormatVersion="32.435 V15.0">
    <fileSender elementType="gNodeB"/>
    <measCollec beginTime="2026-12-19T08:00:00Z"/>
  </fileHeader>
  <measData>
    <managedElement localDn="Station=STATION_001"/>
    <measInfo measInfoId="1">
      <granPeriod duration="PT300S" endTime="2026-12-19T08:05:00Z"/>
      <measType p="1">c1</measType>
      <measType p="2">c2</measType>
      <measType p="3">c3</measType>
      <measType p="4">c4</measType>
      <measType p="5">c5</measType>
      <measValue measObjLdn="Cell=1001">
        <r p="1">120</r>
        <r p="2">450</r>
        <r p="3">89</r>
        <r p="4">12</r>
        <r p="5">5</r>
      </measValue>
    </measInfo>
  </measData>
</measCollecFile>
```
