-- 索引：供扫描待恢复任务使用。
-- (task_id, step_no) 与 (task_id, snap_no) 已由各自主键覆盖，不再重复建。

-- 服务启动时扫描 status IN ('running','paused','failed') 且 updated_at 超时
CREATE INDEX IF NOT EXISTS idx_task_runs_status_updated
    ON task_runs (status, updated_at);

-- 按任务取最新快照：ORDER BY snap_no DESC
CREATE INDEX IF NOT EXISTS idx_task_snapshots_task_snap
    ON task_snapshots (task_id, snap_no DESC);

-- 可选：按任务列步骤（主键前缀已覆盖，显式声明便于阅读与覆盖索引）
-- CREATE INDEX IF NOT EXISTS idx_task_steps_task_step ON task_steps (task_id, step_no);
