-- 矛盾对：两条互相矛盾的事实，fact_a / fact_b 存 event_chronicle.id（排序后存储，避免重复登记）。

CREATE TABLE IF NOT EXISTS fact_conflicts (
    user_id TEXT NOT NULL,                     -- 用户 id
    fact_a BIGINT NOT NULL,                    -- 事实行 id
    fact_b BIGINT NOT NULL,                    -- 事实行 id
    created_at TEXT NOT NULL,                  -- 登记日期
    PRIMARY KEY (user_id, fact_a, fact_b)
);
