-- 长期任务状态表 DDL（PostgreSQL）
-- 对应 TODO.md 第 3 节；独立于 memobase 记忆库，可用 agent 服务自己的 PG。
-- 目标锚定字段 goal/constraints/done_criteria 一旦创建不可改写（无业务代码更新它们）。

-- 任务主表：目标 + 进度 + 累积态
CREATE TABLE IF NOT EXISTS task_runs (
    task_id       TEXT PRIMARY KEY,
    goal          TEXT NOT NULL,
    constraints   JSONB NOT NULL DEFAULT '[]',
    done_criteria JSONB NOT NULL DEFAULT '[]',
    status        TEXT NOT NULL DEFAULT 'pending',  -- pending|running|paused|done|failed
    current_step  INTEGER NOT NULL DEFAULT 0,
    total_steps   INTEGER NOT NULL,
    context       JSONB NOT NULL DEFAULT '{}',      -- 累积态：决策、证据、临时产物
    retry_count   INTEGER NOT NULL DEFAULT 0,
    last_error    TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 步骤表：断点续跑的最小单位，已完成步骤不重跑
CREATE TABLE IF NOT EXISTS task_steps (
    task_id     TEXT NOT NULL REFERENCES task_runs(task_id) ON DELETE CASCADE,
    step_no     INTEGER NOT NULL,
    title       TEXT NOT NULL,
    status      TEXT NOT NULL DEFAULT 'pending',    -- pending|running|done|failed|skipped
    result      JSONB,
    started_at  TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    PRIMARY KEY (task_id, step_no)
);

-- 快照表：每完成一步存一份完整状态，恢复时读最新一份
CREATE TABLE IF NOT EXISTS task_snapshots (
    task_id     TEXT NOT NULL REFERENCES task_runs(task_id) ON DELETE CASCADE,
    snap_no     INTEGER NOT NULL,
    step_no     INTEGER NOT NULL,
    goal_hash   TEXT NOT NULL,                      -- 锚定校验：检测目标是否被篡改
    state       JSONB NOT NULL,                     -- 目标 + 进度 + 决策 + 证据 + 下一步
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (task_id, snap_no)
);
