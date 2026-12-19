-- 用户画像（当前状态）。每个用户每个「主题/子主题」槽位只保留一条最新内容；
-- 被覆盖的旧值先归档到 profile_history。表结构只在本目录脚本里维护，程序（memobase_plus/core/memory_pg.py）不建表，只读写数据。

CREATE TABLE IF NOT EXISTS user_profiles (
    id BIGSERIAL PRIMARY KEY,                  -- 行 id
    user_id TEXT NOT NULL,                     -- 用户 id
    topic TEXT NOT NULL,                       -- 主题（归一化后）
    sub_topic TEXT NOT NULL,                   -- 子主题（归一化后）
    content TEXT NOT NULL,                     -- 槽位当前内容
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),  -- 最近更新时间
    UNIQUE (user_id, topic, sub_topic)          -- 每个用户每个槽位只有一条
);
