-- 每个用户一份滚动摘要。

CREATE TABLE IF NOT EXISTS rolling_summary (
    user_id TEXT NOT NULL PRIMARY KEY,         -- 用户 id
    summary TEXT NOT NULL,                     -- 摘要正文
    updated_at TEXT NOT NULL                   -- 更新时间
);
