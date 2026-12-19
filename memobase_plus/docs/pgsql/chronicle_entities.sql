-- 实体索引：object 作为实体，反向指向包含它的事实（存 event_chronicle.id）。

CREATE TABLE IF NOT EXISTS chronicle_entities (
    id BIGSERIAL PRIMARY KEY,                  -- 行 id
    user_id TEXT NOT NULL,                     -- 用户 id
    entity TEXT NOT NULL,                      -- 实体文本
    entity_type TEXT,                          -- 实体类型
    linked_fact_ids BIGINT[],                   -- 关联事实的行 id（event_chronicle.id）
    UNIQUE (user_id, entity)
);
