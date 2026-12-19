-- 事件：从对话中抽取出的事件。写入时进 hot 层；warm / cold 层的上卷结果写入 event_rollup。

CREATE EXTENSION IF NOT EXISTS vector;   -- embedding 列需要 vector 扩展

CREATE TABLE IF NOT EXISTS user_events (
    id BIGSERIAL PRIMARY KEY,                  -- 行 id
    user_id TEXT NOT NULL,                     -- 用户 id
    event_id TEXT NOT NULL UNIQUE,             -- 事件 id（稳定哈希）
    layer TEXT NOT NULL DEFAULT 'hot',         -- 所在层，实际写入的只有 hot
    bucket_id TEXT NOT NULL,                   -- 桶 id（如 周、月、年）
    content TEXT NOT NULL,                     -- 事件内容
    happened_at TEXT NOT NULL,                 -- 发生日期
    embedding vector(1536),                    -- 向量
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()  -- 写入时间
);

CREATE INDEX IF NOT EXISTS idx_user_events_layer
    ON user_events(user_id, layer, bucket_id);
