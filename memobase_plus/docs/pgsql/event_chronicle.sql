-- 事件编年史：一行是一条事实（记忆）的完整生命周期。
-- id 是行身份，永不改变；fingerprint 是内容指纹，内容改写时重新计算。
-- chronicle_entities.linked_fact_ids 和 fact_conflicts.fact_a / fact_b 存的都是 id。

CREATE EXTENSION IF NOT EXISTS vector;   -- embedding 列需要 vector 扩展

CREATE TABLE IF NOT EXISTS event_chronicle (
    id BIGSERIAL PRIMARY KEY,                  -- 行 id
    user_id TEXT NOT NULL,                     -- 用户 id
    fingerprint TEXT NOT NULL,                 -- 内容指纹，同一用户内唯一
    subject TEXT,                              -- 三元组：主体
    relation TEXT,                              -- 三元组：关系
    object TEXT,                               -- 三元组：宾物
    happened_at TEXT NOT NULL,                  -- 发生日期
    content TEXT NOT NULL,                     -- 正文
    embedding vector(1536),                    -- 向量
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),  -- 写入时间
    importance REAL,                           -- 重要度 0~1
    importance_src TEXT,                       -- 重要度来源：llm / rule / manual / decision
    base_retention DOUBLE PRECISION DEFAULT 1.0,  -- 保持度：1.0 完全记得，越接近 0 越接近忘掉（按遗忘曲线衰减，被访问时回升）
    last_decayed_at TEXT,                      -- 上次衰减结算日
    access_count INTEGER DEFAULT 0,            -- 被访问次数
    tier TEXT DEFAULT 'STM',                   -- 记忆层：STM / LTM
    mem_type TEXT,                             -- 记忆类型：semantic / episodic / procedural；为空时按规则推断
    last_accessed TEXT,                        -- 上次被访问日期
    expired_at TEXT                            -- 过期标记：NULL=活跃（默认可见），非空=已过期（仅显式查询召回）
);

CREATE INDEX IF NOT EXISTS idx_chronicle_user
    ON event_chronicle(user_id, happened_at);

-- 活跃事实的部分索引：默认视图的四个读入口都带 expired_at IS NULL，走这个索引
CREATE INDEX IF NOT EXISTS idx_chronicle_active
    ON event_chronicle(user_id, happened_at) WHERE expired_at IS NULL;

-- 同一条事实不重复写入；同一用户内指纹唯一
CREATE UNIQUE INDEX IF NOT EXISTS idx_chronicle_fingerprint
    ON event_chronicle(user_id, fingerprint);
