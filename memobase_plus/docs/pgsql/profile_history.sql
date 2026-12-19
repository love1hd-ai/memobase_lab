-- 画像历史：user_profiles 里被覆盖的旧值按生效区间归档于此。

CREATE TABLE IF NOT EXISTS profile_history (
    id BIGSERIAL PRIMARY KEY,                  -- 行 id
    user_id TEXT NOT NULL,                     -- 用户 id
    topic TEXT NOT NULL,                       -- 主题
    sub_topic TEXT NOT NULL,                   -- 子主题
    content TEXT NOT NULL,                     -- 该区间的槽位内容
    valid_from TEXT NOT NULL,                  -- 生效起始日（YYYY-MM-DD）
    valid_to TEXT,                             -- 生效结束日；为空表示直到被覆盖为止
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()  -- 写入时间
);

CREATE INDEX IF NOT EXISTS idx_profile_history_user
    ON profile_history(user_id, topic, sub_topic);
