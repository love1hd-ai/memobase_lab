# pgsql 空表结构

`memobase_demo` 库（PostgreSQL 17 + pgvector）当前 8 张表的建表脚本，只有结构，没有数据。  
每个文件对应一张表，都可以重复执行。

表结构只在这些脚本里维护，`core/memory_pg.py` 不建表，只负责读写数据。新库需要先手动导入脚本：

```bash
for f in docs/pgsql/*.sql; do
    psql -h 127.0.0.1 -p 15432 -U memobase -d memobase_demo -v ON_ERROR_STOP=1 -f "$f"
done
```

已经建好的库不会自动跟着脚本变化，修改表结构后要另外写 `ALTER TABLE` 语句。

使用 `embedding` 列的表需要 pgvector 扩展，脚本里已带 `CREATE EXTENSION IF NOT EXISTS vector`。

| 文件                       | 表                    | 内容                    |
| ------------------------ | -------------------- | --------------------- |
| `user_profiles.sql`      | `user_profiles`      | 用户画像的当前状态             |
| `profile_history.sql`    | `profile_history`    | 画像被覆盖的旧值              |
| `user_events.sql`        | `user_events`        | 事件（hot 层）             |
| `event_chronicle.sql`    | `event_chronicle`    | 事实（记忆）                |
| `event_rollup.sql`       | `event_rollup`       | 事件上卷结果（warm / cold 层） |
| `chronicle_entities.sql` | `chronicle_entities` | 实体到事实的反向索引            |
| `rolling_summary.sql`    | `rolling_summary`    | 每个用户一份滚动摘要            |
| `fact_conflicts.sql`     | `fact_conflicts`     | 互相矛盾的事实对              |

表之间没有外键，按任意顺序执行都可以。

