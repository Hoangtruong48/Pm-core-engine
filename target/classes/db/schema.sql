-- 1. Control Table: tbl_pm_task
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

-- 2. History Audit Log Table: tbl_pm_history_log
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

-- 3. KPI Parent Tables (Zero Secondary Index, Declarative RANGE Partition by rop_time)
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
