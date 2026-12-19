-- 上卷事件：user_events 按桶汇总后的结果。

CREATE EXTENSION IF NOT EXISTS vector;   -- embedding 列需要 vector 扩展

CREATE TABLE IF NOT EXISTS event_rollup (
    id BIGSERIAL PRIMARY KEY,                  -- 行 id
    user_id TEXT NOT NULL,                     -- 用户 id
    rollup_id TEXT NOT NULL UNIQUE,            -- 上卷结果 id
    layer TEXT NOT NULL,                       -- 来源层：warm / cold
    bucket_id TEXT NOT NULL,                   -- 桶 id（如 周、月、年）
    content TEXT NOT NULL,                     -- 汇总内容
    happened_at TEXT NOT NULL,                 -- 发生日期
    summarized_at TEXT,                        -- 完成汇总的时间
    embedding vector(1536),                    -- 向量
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()  -- 写入时间
);

CREATE INDEX IF NOT EXISTS idx_rollup_layer
    ON event_rollup(user_id, layer, bucket_id);
