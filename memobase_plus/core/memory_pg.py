# -*- coding: utf-8 -*-
"""pgsql 版记忆系统 —— 复用官方 schema + 自建两张精华表。

与共用逻辑（memory.py）和 SQLite 版（memory_sqlite.py）的关系：
  复用所有纯逻辑（LLMClient / prompts / 归一化 / RRF / recency / 重排 / flush；
  召回、融合、打分、重排、回写的算法在 pipeline/ 下，按阶段编号）
  只替换存储层（SQLite -> PostgreSQL + pgvector），并改写三个耦合存储的函数：
    rollup        上卷拆到 user_events(hot) + event_rollup(warm/cold) 两张表
    search_facts  向量路从「Python 全表余弦」换成 pgvector 的 <=> SQL 检索
    ask           消除对 conn.execute 的直接依赖，改走 db 方法

四张表：
  user_profiles   画像（复用官方定位；topic/sub_topic 独立列便于 upsert 覆盖）
  user_events     事件原文 hot 层（复用官方定位；event_data 语义 -> 结构化列）
  event_chronicle 纯事实编年（自建，官方缺失：事实/流水分流）
  event_rollup    时间桶上卷摘要（自建，官方缺失：多事件 -> 单摘要的向上卷）

连接：优先环境变量（MEM_PG_*），否则从 memobase 的 .env 读，默认连 memobase_demo 库。

用法：
  python3 memory_pg.py --limit 100
  python3 memory_pg.py --ask "用户买过哪些电子产品？"
  python3 memory_pg.py --no-llm
"""
import argparse
import json
import math
import os
import re
from datetime import datetime, timedelta
from pathlib import Path

import psycopg2
from psycopg2.extras import RealDictCursor
from pgvector.psycopg2 import register_vector
from pgvector import Vector

# ---- 复用 SQLite 版的纯逻辑与常量
from memory import (
    # 工具
    est_tokens, blob_text, parse_date, week_bucket, month_bucket, year_bucket,
    cosine, extract_json, infer_relation, stable_id, is_process_content,
    # 归一化
    normalize_slot, taxonomy_text,
    # LLM 客户端
    LLMClient,
    # prompts
    SUMMARY_SYSTEM, CLASSIFY_SYSTEM, ROLLUP_SYSTEM, ROUTE_SYSTEM,
    ANSWER_SYSTEM,
    # 查询辅助
    parse_time_hint, rrf_fuse, recency_boost, rerank,
    tokenize, bm25_search, EXPIRED_HINT_RE,
    # importance（三路来源，均可空）
    rule_importance, merge_importance, importance_boost,
    # Frequency / Utility（访问回写与 query 相关性打分）
    frequency_boost, utility_boost, FREQUENCY_ON, UTILITY_ON,
    # Novelty / Confidence / Interference（opencode-mem0 剩余三维评分）
    novelty_boost, confidence_boost, interference_boost,
    NOVELTY_ON, CONFIDENCE_ON, INTERFERENCE_ON, CONTRADICTION_RE,
    # agent 事实一等公民（flush 内按 role 区分）
    AGENT_FACT_ON, flush_chat_text,
    # 保持度（可选组件，MEM_RETENTION=on 启用）
    RETENTION_ENABLED, retention_boost, touch_retention, TOUCH_TOPK,
    # 实体（Graph Memory）
    infer_entity_type, ENTITY_STOPWORDS,
    # 记忆类型（mem0 的 type_weight）
    infer_mem_type, type_boost, MEM_TYPE_CHOICES,
    # 滚动摘要（共享 flush 会用到 db 的摘要方法 + 排队/等待函数）
    SUMMARY_CONTEXT_ON, SUMMARY_MAX_CHARS, schedule_summary_update, wait_summary,
    SUMMARY_CONTEXT_PREFIX, SUMMARY_UPDATE_SYSTEM,
    # 离线替身
    offline_summary, offline_classify, offline_rollup,
    # 常量
    MAX_BUFFER_TOKENS, EMBED_DIM, SIM_THRESHOLD, SIM_TOPK, DEDUP_THRESHOLD,
    RRF_K, RRF_WEIGHTS, RECENCY_R, RECENCY_HALF_LIFE_DAYS, RERANK_TOPK,
    RERANKER_BACKEND,
    # 写入流水线（存储无关，直接复用）
    flush, fact_fingerprint,
    # 环境读取 + 数据源
    load_env, CHATS_PATH,
)
from pipeline.s002_fusers import product_fuse, sum_fuse   # 融合阶段的加权和 / 乘积实现（rrf_fuse 经 memory 再导出）

MEMOBASE_ENV = Path("/tmp/memobase_src/src/server/.env")

# 多路融合开关：rrf（默认，只看排名）| sum（加权和，保留绝对分，mem0 风格）| product（乘积，弱的一路拖住整体）
FUSION_MODE = os.environ.get("MEM_FUSION", "rrf").strip().lower()   # rrf | sum | product
FUSION_WEIGHTS = (1.0, 1.0, 1.0)   # sum / product 模式：(关键词 BM25, 向量余弦, 实体命中) 权重；product 里作指数


# ---------------------------------------------------------------- 连接
def read_env(name):
    """从 memobase 的 .env 读单个配置项（无则返回空串）。"""
    if MEMOBASE_ENV.exists():
        for line in MEMOBASE_ENV.read_text(encoding="utf-8", errors="replace").splitlines():
            line = line.strip()
            if line.startswith(name + "="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    return ""


def build_dsn():
    """构建 psycopg2 连接串：环境变量优先，否则读 memobase 的 .env。"""
    host = os.environ.get("MEM_PG_HOST", "127.0.0.1")
    port = os.environ.get("MEM_PG_PORT", "15432")
    user = os.environ.get("MEM_PG_USER", "memobase")
    password = os.environ.get("MEM_PG_PASSWORD", "") or read_env("DATABASE_PASSWORD")
    dbname = os.environ.get("MEM_PG_DB", "memobase_demo")
    return f"host={host} port={port} dbname={dbname} user={user} password={password}"


# ---------------------------------------------------------------- 数据层
class PgMemoryDB:
    """四张表 + pgvector（PostgreSQL）。方法签名与 SQLite 版 MemoryDB 对齐。"""

    def __init__(self, dsn):
        self.dsn = dsn
        self.conn = psycopg2.connect(dsn)
        register_vector(self.conn)          # list <-> vector 自动转换
        # 本模块不建表：表结构用 docs/pgsql/*.sql 手动导入，这里只负责读写数据
        self._migrate_fingerprint()
        self._migrate_expired()

    def clone(self):
        """后台线程用的独立连接（psycopg2 连接不能跨线程并发使用）。"""
        return PgMemoryDB(self.dsn)

    def _exec(self, sql, args=None):
        cur = self.conn.cursor()
        cur.execute(sql, args or ())
        self.conn.commit()
        cur.close()

    def _query(self, sql, args=None):
        cur = self.conn.cursor(cursor_factory=RealDictCursor)
        cur.execute(sql, args or ())
        rows = [dict(r) for r in cur.fetchall()]
        cur.close()
        return rows

    def _migrate_fingerprint(self):
        """老库迁移：fact_id 改名 fingerprint，全库唯一改为按用户唯一，引用字段改存行 id。

        - event_chronicle.fact_id -> fingerprint（行 id 列本来就存在，保持不变）
        - chronicle_entities.linked_fact_ids：由指纹数组改为行 id 数组（BIGINT[]），找不到对应事实的引用丢弃
        - fact_conflicts.fact_a / fact_b：由指纹改为行 id（BIGINT），指向已不存在事实的矛盾对删除
        整个迁移在一个事务里，失败则回滚。已是新结构时直接返回。
        """
        if not self._query(
                "SELECT 1 FROM information_schema.columns WHERE table_schema='public' "
                "AND table_name='event_chronicle' AND column_name='fact_id'"):
            return
        cur = self.conn.cursor()
        try:
            cur.execute("ALTER TABLE event_chronicle RENAME COLUMN fact_id TO fingerprint")
            # 改名不会改约束名：把只压在 fingerprint 这一列上的全库唯一约束/索引都去掉，换成后面的按用户唯一索引
            cur.execute(
                "SELECT conname FROM pg_constraint WHERE conrelid='public.event_chronicle'::regclass "
                "AND contype IN ('u','p') AND array_length(conkey, 1) = 1 AND conkey[1] = "
                "(SELECT attnum FROM pg_attribute WHERE attrelid='public.event_chronicle'::regclass "
                "AND attname='fingerprint' AND NOT attisdropped)")
            for (name,) in cur.fetchall():
                cur.execute(f"ALTER TABLE event_chronicle DROP CONSTRAINT {self._ident(name)}")
            cur.execute(
                "SELECT indexname FROM pg_indexes WHERE schemaname='public' AND tablename='event_chronicle' "
                "AND indexdef LIKE 'CREATE UNIQUE INDEX % (fingerprint)'")
            for (name,) in cur.fetchall():
                cur.execute(f"DROP INDEX {self._ident(name)}")
            # Postgres 不允许在 ALTER COLUMN ... TYPE USING 里写子查询，所以统一走
            # 「加临时列 -> 回填 -> 删旧列 -> 改名」，每一步都能回滚
            # 实体引用：指纹数组 -> 行 id 数组（找不到对应事实的引用丢弃）
            cur.execute("ALTER TABLE chronicle_entities ADD COLUMN linked_ids_tmp BIGINT[]")
            cur.execute(
                "UPDATE chronicle_entities e SET linked_ids_tmp = sub.arr FROM ("
                "SELECT e2.id, COALESCE(array_agg(c.id ORDER BY u.ord) FILTER (WHERE c.id IS NOT NULL), "
                "'{}'::bigint[]) AS arr "
                "FROM chronicle_entities e2 "
                "LEFT JOIN unnest(e2.linked_fact_ids) WITH ORDINALITY AS u(fp, ord) ON TRUE "
                "LEFT JOIN event_chronicle c ON c.user_id = e2.user_id AND c.fingerprint = u.fp "
                "GROUP BY e2.id) sub WHERE e.id = sub.id")
            cur.execute("ALTER TABLE chronicle_entities DROP COLUMN linked_fact_ids")
            cur.execute("ALTER TABLE chronicle_entities RENAME COLUMN linked_ids_tmp TO linked_fact_ids")
            # 矛盾对：指纹 -> 行 id（指向已不存在事实的矛盾对删除）
            cur.execute("ALTER TABLE fact_conflicts ADD COLUMN a_tmp BIGINT, ADD COLUMN b_tmp BIGINT")
            cur.execute(
                "UPDATE fact_conflicts o SET a_tmp = a.id, b_tmp = b.id "
                "FROM event_chronicle a, event_chronicle b "
                "WHERE a.user_id = o.user_id AND a.fingerprint = o.fact_a "
                "AND b.user_id = o.user_id AND b.fingerprint = o.fact_b")
            cur.execute("SELECT count(*) FROM fact_conflicts WHERE a_tmp IS NULL OR b_tmp IS NULL")
            dangling = cur.fetchone()[0]
            cur.execute("DELETE FROM fact_conflicts WHERE a_tmp IS NULL OR b_tmp IS NULL")
            cur.execute(
                "SELECT conname FROM pg_constraint WHERE conrelid='public.fact_conflicts'::regclass AND contype='p'")
            for (name,) in cur.fetchall():
                cur.execute(f"ALTER TABLE fact_conflicts DROP CONSTRAINT {self._ident(name)}")
            cur.execute("ALTER TABLE fact_conflicts DROP COLUMN fact_a, DROP COLUMN fact_b")
            cur.execute("ALTER TABLE fact_conflicts RENAME COLUMN a_tmp TO fact_a")
            cur.execute("ALTER TABLE fact_conflicts RENAME COLUMN b_tmp TO fact_b")
            # 两对指纹可能映射到同一对行 id，先去重再建主键
            cur.execute(
                "DELETE FROM fact_conflicts o USING fact_conflicts p WHERE o.ctid > p.ctid "
                "AND p.user_id = o.user_id AND p.fact_a = o.fact_a AND p.fact_b = o.fact_b")
            cur.execute("ALTER TABLE fact_conflicts ALTER COLUMN fact_a SET NOT NULL")
            cur.execute("ALTER TABLE fact_conflicts ALTER COLUMN fact_b SET NOT NULL")
            cur.execute("ALTER TABLE fact_conflicts ADD PRIMARY KEY (user_id, fact_a, fact_b)")
            cur.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_chronicle_fingerprint "
                        "ON event_chronicle(user_id, fingerprint)")
            self.conn.commit()
            print(f"    [迁移] event_chronicle：fact_id 已改名为 fingerprint，唯一性改为按用户；"
                  f"实体引用、矛盾对已改存行 id；清理失效矛盾对 {dangling} 条")
        except Exception as e:
            self.conn.rollback()
            raise RuntimeError(f"event_chronicle 迁移失败，已回滚：{e}") from e
        finally:
            cur.close()

    def _migrate_expired(self):
        """老库补 expired_at 列（NULL=活跃）。用旧 DDL 导入的表也能平滑升级，不改历史数据。"""
        if not self._query(
                "SELECT 1 FROM information_schema.columns WHERE table_schema='public' "
                "AND table_name='event_chronicle' AND column_name='expired_at'"):
            self._exec("ALTER TABLE event_chronicle ADD COLUMN expired_at TEXT")
            self._exec(
                "CREATE INDEX IF NOT EXISTS idx_chronicle_active "
                "ON event_chronicle(user_id, happened_at) WHERE expired_at IS NULL")

    @staticmethod
    def _ident(name):
        """把数据库对象名安全地放进 SQL（双引号包裹，防止内部双引号）。"""
        return '"' + name.replace('"', '""') + '"'

    # ---- 画像（状态覆盖，覆盖前先把旧值归档到 profile_history）
    def upsert_profile(self, user_id, topic, sub_topic, content, ts):
        old = self._query(
            "SELECT content, updated_at FROM user_profiles "
            "WHERE user_id=%s AND topic=%s AND sub_topic=%s",
            (user_id, topic, sub_topic))
        if old and old[0]["content"] != content:
            # 旧值存在且内容变了 -> 旧版本封口归档（valid_from=旧生效时间，valid_to=本次覆盖时间）
            old_upd = old[0]["updated_at"]
            valid_from = old_upd.strftime("%Y-%m-%d") if old_upd else ts
            self._exec(
                "INSERT INTO profile_history(user_id,topic,sub_topic,content,valid_from,valid_to) "
                "VALUES(%s,%s,%s,%s,%s,%s)",
                (user_id, topic, sub_topic, old[0]["content"], valid_from, ts))
        self._exec(
            "INSERT INTO user_profiles(user_id,topic,sub_topic,content,updated_at) "
            "VALUES(%s,%s,%s,%s,%s) "
            "ON CONFLICT (user_id,topic,sub_topic) DO UPDATE SET "
            "content=EXCLUDED.content, updated_at=EXCLUDED.updated_at",
            (user_id, topic, sub_topic, content, ts))

    def get_profile_history(self, user_id):
        """某用户全部画像版本历史，按 topic/sub_topic/valid_from 排序。"""
        return self._query(
            "SELECT user_id, topic, sub_topic, content, valid_from, valid_to "
            "FROM profile_history WHERE user_id=%s "
            "ORDER BY topic, sub_topic, valid_from", (user_id,))

    # ---- 事实（追加，幂等：同一用户下相同 fingerprint 自动跳过）
    def insert_fact(self, user_id, fingerprint, subject, relation, obj, happened_at, content, vector, ts,
                    importance=None, importance_src=None, mem_type=None):
        if mem_type not in MEM_TYPE_CHOICES:
            mem_type = infer_mem_type(relation, content, happened_at)
        vec = Vector(vector) if vector is not None else None
        # 指纹已存在：活跃行维持幂等跳过；已过期行则复活原 id（保住实体/矛盾引用）
        dup = self._query(
            "SELECT id, expired_at FROM event_chronicle WHERE user_id=%s AND fingerprint=%s",
            (user_id, fingerprint))
        if dup:
            if dup[0]["expired_at"] is None:
                return None
            fid = dup[0]["id"]
            self._exec(
                "UPDATE event_chronicle SET happened_at=%s, content=%s, embedding=%s, importance=%s, "
                "importance_src=%s, mem_type=%s, expired_at=NULL WHERE id=%s",
                (happened_at, content, vec, importance, importance_src, mem_type, fid))
            self._upsert_entity(user_id, obj, relation, fid)
            return fid   # 复活返回原行 id
        rows = self._query(
            "INSERT INTO event_chronicle(user_id,fingerprint,subject,relation,object,happened_at,content,embedding,created_at,importance,importance_src,mem_type) "
            "VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) "
            "ON CONFLICT (user_id, fingerprint) DO NOTHING RETURNING id",
            (user_id, fingerprint, subject, relation, obj, happened_at, content, vec, ts, importance, importance_src, mem_type))
        fact_id = rows[0]["id"] if rows else None
        if fact_id:
            # 真正新插入（非重复跳过）-> 顺手把 object 作为实体建反向索引
            self._upsert_entity(user_id, obj, relation, fact_id)
        return fact_id  # 新插入返回行 id；已存在被跳过返回 None

    def _fingerprint_taken(self, user_id, fact_id, fingerprint):
        """同一用户下，这个指纹是否已被「另一条」事实占用（改写事实时用于避开唯一索引冲突）。"""
        rows = self._query(
            "SELECT id FROM event_chronicle WHERE user_id=%s AND fingerprint=%s AND id<>%s",
            (user_id, fingerprint, fact_id))
        return bool(rows)

    def _upsert_entity(self, user_id, entity, relation, fact_id):
        """把 object 作为实体写进 chronicle_entities，linked_fact_ids 追加事实的行 id（去重）。"""
        entity = (entity or "").strip()
        if not entity or len(entity) < 2 or entity in ENTITY_STOPWORDS:
            return
        row = self._query(
            "SELECT linked_fact_ids FROM chronicle_entities WHERE user_id=%s AND entity=%s",
            (user_id, entity))
        if row:
            ids = row[0]["linked_fact_ids"] or []
            if fact_id not in ids:
                self._exec(
                    "UPDATE chronicle_entities SET linked_fact_ids = array_append(linked_fact_ids, %s::BIGINT) "
                    "WHERE user_id=%s AND entity=%s",
                    (fact_id, user_id, entity))
        else:
            self._exec(
                "INSERT INTO chronicle_entities(user_id,entity,entity_type,linked_fact_ids) VALUES(%s,%s,%s,ARRAY[%s]::BIGINT[])",
                (user_id, entity, infer_entity_type(relation), fact_id))

    def remove_fact_from_entities(self, user_id, fact_id):
        """从实体反向索引里摘掉某条事实（DELETE/UPDATE 前调用），清空后的实体行一并删除。"""
        rows = self._query(
            "SELECT entity FROM chronicle_entities WHERE user_id=%s AND %s::BIGINT = ANY(linked_fact_ids)",
            (user_id, fact_id))
        if not rows:
            return 0
        self._exec(
            "UPDATE chronicle_entities SET linked_fact_ids=array_remove(linked_fact_ids, %s::BIGINT) WHERE user_id=%s",
            (fact_id, user_id))
        self._exec(
            "DELETE FROM chronicle_entities WHERE user_id=%s AND (linked_fact_ids IS NULL OR cardinality(linked_fact_ids)=0)",
            (user_id,))
        return len(rows)

    def update_fact(self, user_id, fact_id, subject, relation, obj, happened_at, content, vector,
                    importance=None, importance_src=None, mem_type=None, fingerprint=None):
        """LLM 决策 UPDATE：保留行 id 改写事实，并同步实体反向索引。

        fingerprint 是改写后内容的新指纹；不传则沿用旧指纹。若新指纹已被同用户另一条事实占用，
        同样沿用旧指纹（否则会撞唯一索引），这种情况说明合并后的内容与那条事实完全相同。
        """
        if mem_type not in MEM_TYPE_CHOICES:
            mem_type = infer_mem_type(relation, content, happened_at)
        self.remove_fact_from_entities(user_id, fact_id)
        if fingerprint is not None and self._fingerprint_taken(user_id, fact_id, fingerprint):
            print(f"    [提示] 改写后的内容与另一条事实完全相同，事实 {fact_id} 沿用旧指纹")
            fingerprint = None
        vec = Vector(vector) if vector is not None else None
        fp_sql, fp_args = "", ()
        if fingerprint is not None:
            fp_sql, fp_args = ", fingerprint=%s", (fingerprint,)
        rows = self._query(
            "UPDATE event_chronicle SET subject=%s, relation=%s, object=%s, happened_at=%s, content=%s, "
            "embedding=%s, importance=%s, importance_src=%s, mem_type=%s" + fp_sql +
            " WHERE id=%s AND user_id=%s RETURNING id",
            (subject, relation, obj, happened_at, content, vec, importance, importance_src,
             mem_type) + fp_args + (fact_id, user_id))
        self.conn.commit()
        if rows:
            self._upsert_entity(user_id, obj, relation, fact_id)
        return len(rows)

    def delete_fact(self, user_id, fact_id):
        """LLM 决策 DELETE：删除事实并同步实体反向索引。"""
        self.remove_fact_from_entities(user_id, fact_id)
        rows = self._query(
            "DELETE FROM event_chronicle WHERE id=%s AND user_id=%s RETURNING id",
            (fact_id, user_id))
        self.conn.commit()
        return len(rows)

    def mark_expired(self, user_id, fact_id, ts):
        """标记过期（可逆）：默认视图不再可见，include_expired=True 可召回。保留行与全部引用。"""
        rows = self._query(
            "UPDATE event_chronicle SET expired_at=%s "
            "WHERE id=%s AND user_id=%s AND expired_at IS NULL RETURNING id",
            (ts, fact_id, user_id))
        self.conn.commit()
        return len(rows)

    def revive_fact(self, user_id, fact_id):
        """显式复活一条已过期事实，重新进入默认视图。"""
        rows = self._query(
            "UPDATE event_chronicle SET expired_at=NULL "
            "WHERE id=%s AND user_id=%s AND expired_at IS NOT NULL RETURNING id",
            (fact_id, user_id))
        self.conn.commit()
        return len(rows)

    def search_entities(self, user_id, keywords):
        """实体路召回：keywords 命中 entity 文本 -> 返回 {entity, entity_type, linked_fact_ids}。"""
        if not keywords:
            return []
        conds = " OR ".join(["entity LIKE %s"] * len(keywords))
        args = [f"%{k}%" for k in keywords]
        return self._query(
            f"SELECT entity, entity_type, linked_fact_ids FROM chronicle_entities WHERE user_id=%s AND ({conds})",
            [user_id] + args)

    def backfill_entities(self, user_id):
        """存量回填：扫描 event_chronicle 按 object 分组，重建 chronicle_entities。"""
        rows = self._query(
            "SELECT object, relation, array_agg(id) AS fids FROM event_chronicle "
            "WHERE user_id=%s AND object IS NOT NULL AND object <> '' GROUP BY object, relation",
            (user_id,))
        n = 0
        for r in rows:
            entity = (r["object"] or "").strip()
            if not entity or len(entity) < 2 or entity in ENTITY_STOPWORDS:
                continue
            self._exec(
                "INSERT INTO chronicle_entities(user_id,entity,entity_type,linked_fact_ids) VALUES(%s,%s,%s,%s) "
                "ON CONFLICT (user_id,entity) DO UPDATE SET linked_fact_ids = EXCLUDED.linked_fact_ids",
                (user_id, entity, infer_entity_type(r["relation"]), r["fids"]))
            n += 1
        return n

    def set_fact_importance(self, user_id, fact_id, importance, source="manual"):
        """手动标注某条事实的重要度（用户主动标记，source 记录来源）。"""
        self._exec(
            "UPDATE event_chronicle SET importance=%s, importance_src=%s WHERE id=%s AND user_id=%s",
            (importance, source, fact_id, user_id))

    def set_fact_mem_type(self, user_id, fact_id, mem_type):
        """手动指定某条事实的记忆类型（semantic/episodic/procedural）。"""
        if mem_type not in MEM_TYPE_CHOICES:
            return 0
        rows = self._query(
            "UPDATE event_chronicle SET mem_type=%s WHERE id=%s AND user_id=%s RETURNING id",
            (mem_type, fact_id, user_id))
        self.conn.commit()
        return len(rows)

    def backfill_mem_types(self, user_id):
        """存量回填：为 mem_type 为空的老事实按规则补类型，返回回填条数。"""
        rows = self._query(
            "SELECT id, relation, content, happened_at FROM event_chronicle "
            "WHERE user_id=%s AND (mem_type IS NULL OR mem_type='')", (user_id,))
        for r in rows:
            self._exec(
                "UPDATE event_chronicle SET mem_type=%s WHERE id=%s",
                (infer_mem_type(r["relation"], r["content"], r["happened_at"]), r["id"]))
        return len(rows)

    def touch_fact(self, user_id, fact_id, base_retention, last_decayed_at, access_count, tier,
                   accessed_at=None):
        """保持度组件写回：访问结算后的保持度/时间/次数/层级（可同时记 last_accessed）。"""
        sql = ("UPDATE event_chronicle SET base_retention=%s, last_decayed_at=%s, access_count=%s, tier=%s"
               + (", last_accessed=%s" if accessed_at else "") + " WHERE id=%s AND user_id=%s")
        args = (base_retention, last_decayed_at, access_count, tier)
        if accessed_at:
            args += (accessed_at,)
        self._exec(sql, args + (fact_id, user_id))

    def touch_access(self, user_id, fact_id, accessed_at):
        """Frequency/Utility 访问回写：access_count +1、last_accessed=本次访问日。"""
        self._exec(
            "UPDATE event_chronicle SET access_count=COALESCE(access_count,0)+1, last_accessed=%s "
            "WHERE id=%s AND user_id=%s", (accessed_at, fact_id, user_id))

    # ---- 事件（按 layer 路由：hot -> user_events，warm/cold -> event_rollup）
    def insert_event(self, user_id, event_id, layer, bucket_id, content, happened_at):
        if layer == "hot":
            self._exec(
                "INSERT INTO user_events(user_id,event_id,layer,bucket_id,content,happened_at) "
                "VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT (event_id) DO NOTHING",
                (user_id, event_id, layer, bucket_id, content, happened_at))
        else:
            self._exec(
                "INSERT INTO event_rollup(user_id,rollup_id,layer,bucket_id,content,happened_at) "
                "VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT (rollup_id) DO NOTHING",
                (user_id, event_id, layer, bucket_id, content, happened_at))

    def delete_events(self, event_ids):
        if not event_ids:
            return
        cur = self.conn.cursor()
        for eid in event_ids:
            cur.execute("DELETE FROM user_events WHERE event_id=%s", (eid,))
            cur.execute("DELETE FROM event_rollup WHERE rollup_id=%s", (eid,))
        self.conn.commit()
        cur.close()

    # ---- 滚动摘要（每个用户一行，覆盖更新）
    def get_summary(self, user_id):
        rows = self._query("SELECT summary, updated_at FROM rolling_summary WHERE user_id=%s", (user_id,))
        return rows[0] if rows else None

    def save_summary(self, user_id, summary, ts):
        self._exec(
            "INSERT INTO rolling_summary(user_id,summary,updated_at) VALUES(%s,%s,%s) "
            "ON CONFLICT (user_id) DO UPDATE SET summary=EXCLUDED.summary, updated_at=EXCLUDED.updated_at",
            (user_id, summary, ts))

    # ---- 矛盾对（Interference 打分用）
    def add_conflict(self, user_id, fact_a, fact_b, now=None):
        a, b = sorted((fact_a, fact_b))
        ts = now.strftime("%Y-%m-%d") if now else datetime.now().strftime("%Y-%m-%d")
        self._exec(
            "INSERT INTO fact_conflicts(user_id,fact_a,fact_b,created_at) VALUES(%s,%s,%s,%s) "
            "ON CONFLICT (user_id,fact_a,fact_b) DO NOTHING",
            (user_id, a, b, ts))

    def get_conflict_ids(self, user_id):
        rows = self._query(
            "SELECT fact_a, fact_b FROM fact_conflicts WHERE user_id=%s", (user_id,))
        return {r["fact_a"] for r in rows} | {r["fact_b"] for r in rows}

    def remove_conflicts_of(self, user_id, fact_id):
        self._exec(
            "DELETE FROM fact_conflicts WHERE user_id=%s AND (fact_a=%s OR fact_b=%s)",
            (user_id, fact_id, fact_id))

    # ---- 查询
    def get_profiles(self, user_id):
        return self._query(
            "SELECT * FROM user_profiles WHERE user_id=%s ORDER BY topic, sub_topic", (user_id,))

    def get_events(self, user_id, layer=None):
        """统一返回 event_id/layer/bucket_id/content/happened_at，跨两张表。"""
        out = []
        if layer in (None, "hot"):
            q = "SELECT event_id, layer, bucket_id, content, happened_at FROM user_events WHERE user_id=%s"
            args = [user_id]
            if layer:
                q += " AND layer=%s"
                args.append(layer)
            out += self._query(q + " ORDER BY happened_at", args)
        if layer in (None, "warm", "cold"):
            q = "SELECT rollup_id AS event_id, layer, bucket_id, content, happened_at FROM event_rollup WHERE user_id=%s"
            args = [user_id]
            if layer:
                q += " AND layer=%s"
                args.append(layer)
            out += self._query(q + " ORDER BY happened_at", args)
        return out

    def get_fact_vectors(self, user_id, include_expired=False):
        """加载某用户事实向量（供 flush 去重），默认只取活跃事实。"""
        sql = "SELECT id, embedding FROM event_chronicle WHERE user_id=%s AND embedding IS NOT NULL"
        if not include_expired:
            sql += " AND expired_at IS NULL"
        return {r["id"]: r["embedding"].to_list() for r in self._query(sql, (user_id,))}

    def search_facts_keyword(self, user_id, keywords, include_expired=False):
        if not keywords:
            return []
        conds = " OR ".join(["(relation LIKE %s OR object LIKE %s OR content LIKE %s)"] * len(keywords))
        args = []
        for k in keywords:
            args += [f"%{k}%", f"%{k}%", f"%{k}%"]
        sql = f"SELECT * FROM event_chronicle WHERE user_id=%s AND ({conds})"
        if not include_expired:
            sql += " AND expired_at IS NULL"
        return self._query(sql + " ORDER BY happened_at DESC", [user_id] + args)

    def search_facts_vector(self, user_id, qvec, topk=SIM_TOPK, include_expired=False):
        """pgvector 原生余弦检索：ORDER BY embedding <=> qvec，返回带 sim 的 fact 列表。"""
        v = Vector(qvec)
        active = "" if include_expired else " AND expired_at IS NULL"
        return self._query(
            "SELECT id, user_id, fingerprint, subject, relation, object, happened_at, content, created_at, "
            "importance, importance_src, base_retention, last_decayed_at, access_count, tier, mem_type, last_accessed, "
            "expired_at, "
            "1 - (embedding <=> %s) AS sim "
            "FROM event_chronicle WHERE user_id=%s AND embedding IS NOT NULL" + active + " "
            "ORDER BY embedding <=> %s LIMIT %s",
            (v, user_id, v, topk))

    def get_fact_by_ids(self, ids, include_expired=False):
        """按 id 取事实。实体路后门：默认挡住已过期行。"""
        if not ids:
            return []
        sql = f"SELECT * FROM event_chronicle WHERE id IN ({','.join(['%s'] * len(ids))})"
        if not include_expired:
            sql += " AND expired_at IS NULL"
        return self._query(sql, ids)

    def get_all_facts(self, user_id, include_expired=False):
        """拉取事实（BM25 需要全局 df 统计），默认只取活跃事实。"""
        sql = "SELECT * FROM event_chronicle WHERE user_id=%s"
        if not include_expired:
            sql += " AND expired_at IS NULL"
        return self._query(sql, (user_id,))

    def get_max_happened(self, user_id):
        rows = self._query(
            "SELECT MAX(happened_at) AS m FROM event_chronicle WHERE user_id=%s", (user_id,))
        return rows[0]["m"] if rows else None

    def stats(self, user_id):
        p = self._query("SELECT COUNT(*) AS c FROM user_profiles WHERE user_id=%s", (user_id,))[0]["c"]
        f = self._query("SELECT COUNT(*) AS c FROM event_chronicle WHERE user_id=%s", (user_id,))[0]["c"]
        layers = {}
        layers.update({r["layer"]: r["c"] for r in self._query(
            "SELECT layer, COUNT(*) AS c FROM user_events WHERE user_id=%s GROUP BY layer", (user_id,))})
        layers.update({r["layer"]: r["c"] for r in self._query(
            "SELECT layer, COUNT(*) AS c FROM event_rollup WHERE user_id=%s GROUP BY layer", (user_id,))})
        return p, f, layers


# ---------------------------------------------------------------- 压缩流水线（重写：适配两张表）
def rollup(db, llm, user_id, now, offline):
    """热层(user_events) -> 温层周摘要 -> 冷层月摘要 -> 年摘要（都落在 event_rollup）。"""
    stats = {"week": 0, "month": 0, "year": 0}

    # 热层 -> 周摘要
    hot = db.get_events(user_id, layer="hot")
    by_week = {}
    for e in hot:
        by_week.setdefault(e["bucket_id"], []).append(e)
    for wk, evs in by_week.items():
        week_start = datetime.strptime(wk, "%Y-%m-%d")
        if week_start + timedelta(days=7) > now:
            continue  # 本周还没过完
        text = "\n".join(e["content"] for e in evs)
        summary = offline_rollup(text) if offline else llm.chat(
            ROLLUP_SYSTEM.replace("{granularity}", "周"), text, max_tokens=512)
        db.delete_events([e["event_id"] for e in evs])
        db.insert_event(user_id, f"W-{wk}", "warm", wk, summary, evs[-1]["happened_at"])
        stats["week"] += 1

    # 温层 -> 月摘要
    warm = db.get_events(user_id, layer="warm")
    by_month = {}
    for e in warm:
        wk = datetime.strptime(e["bucket_id"], "%Y-%m-%d")
        by_month.setdefault(month_bucket(wk), []).append(e)
    for mk, evs in by_month.items():
        month_start = datetime.strptime(mk + "-01", "%Y-%m-%d")
        if month_start + timedelta(days=32) > now:
            continue  # 当月还没结束
        text = "\n".join(e["content"] for e in evs)
        summary = offline_rollup(text) if offline else llm.chat(
            ROLLUP_SYSTEM.replace("{granularity}", "月"), text, max_tokens=512)
        db.delete_events([e["event_id"] for e in evs])
        db.insert_event(user_id, f"M-{mk}", "cold", mk, summary, evs[-1]["happened_at"])
        stats["month"] += 1

    # 冷层(月摘要) -> 年摘要
    cold = [e for e in db.get_events(user_id, layer="cold") if "-" in e["bucket_id"]]
    by_year = {}
    for e in cold:
        by_year.setdefault(e["bucket_id"][:4], []).append(e)
    for yk, evs in by_year.items():
        if datetime(int(yk), 12, 31) > now:
            continue  # 当年还没结束
        text = "\n".join(e["content"] for e in evs)
        summary = offline_rollup(text) if offline else llm.chat(
            ROLLUP_SYSTEM.replace("{granularity}", "年"), text, max_tokens=512)
        db.delete_events([e["event_id"] for e in evs])
        db.insert_event(user_id, f"Y-{yk}", "cold", yk, summary, evs[-1]["happened_at"])
        stats["year"] += 1

    return stats


# ---------------------------------------------------------------- 检索（重写：向量路走 SQL）
def search_facts(db, llm, user_id, question, keywords, offline, now=None, include_expired=False):
    """事实多路检索：关键词 + pgvector 向量 -> 融合(RRF/加权和/乘积) -> boost。

    include_expired=False（默认）时四个召回入口都不返回已过期事实。
    """
    facts = {}
    sims = {}    # 行 id -> 向量余弦（供 utility 的相关性项使用）

    # 1) keyword 路：BM25（IDF 加权 + 轻量分词，替代 LIKE 命中计数）
    all_facts = db.get_all_facts(user_id, include_expired=include_expired)
    for f in all_facts:
        facts[f["id"]] = f
    qtext = " ".join([question] + [k for k in (keywords or []) if k])
    kw_scored = bm25_search(all_facts, qtext)
    kw_rank = [fid for fid, _ in kw_scored]

    # 2) vector 路（pgvector 原生，替代 Python 全表余弦）
    vec_rank = []
    vec_scored = []
    if not offline:
        try:
            qvec = llm.embed([question])[0]
            for f in db.search_facts_vector(user_id, qvec, SIM_TOPK, include_expired=include_expired):
                if f["sim"] < SIM_THRESHOLD:
                    break  # 按相似度降序，低于阈值即停
                if f["id"] not in facts:
                    facts[f["id"]] = f
                vec_rank.append(f["id"])
                vec_scored.append((f["id"], f["sim"]))
                sims[f["id"]] = f["sim"]
        except Exception as e:
            print(f"    [警告] 向量检索失败：{e}")

    # 3) entity 路：keywords 命中实体 -> linked_fact_ids 作为第三路（Graph Memory 实体增强召回）
    ent_rank = []
    for e in db.search_entities(user_id, keywords):
        for fid in e["linked_fact_ids"]:
            if fid not in facts:
                rows = db.get_fact_by_ids([fid], include_expired=include_expired)
                if rows:
                    facts[fid] = rows[0]
                else:
                    continue   # 取不到详情（如已过期被挡）-> 不进排名，否则融合时会 KeyError
            if fid not in ent_rank:
                ent_rank.append(fid)

    # 4) 多路融合：RRF（默认，只看排名）| 加权和（MEM_FUSION=sum）| 乘积（MEM_FUSION=product）
    if FUSION_MODE == "sum":
        fused = sum_fuse(kw_scored, vec_scored, ent_rank, weights=FUSION_WEIGHTS)
    elif FUSION_MODE == "product":
        fused = product_fuse(kw_scored, vec_scored, ent_rank, weights=FUSION_WEIGHTS)
    else:
        fused = rrf_fuse(kw_rank, vec_rank, ent_rank)

    # 5) 三维新因子所需的上下文：同批候选 + 矛盾对集合（一次查库）
    candidates = [facts[fid] for fid, _ in fused]
    conflict_ids = db.get_conflict_ids(user_id) if INTERFERENCE_ON else set()

    # 6) boost：recency（时间）+ importance（重要度）+ retention（保持度，可选）
    scored_facts = []
    for fid, fusion_score in fused:
        f = facts[fid]
        s = fusion_score
        if now is not None:
            s *= recency_boost(f["happened_at"], now)
        s *= importance_boost(f.get("importance"))   # 内容重要度（无信号时=1，不影响）
        # 记忆类型权重（mem0 的 type_weight）：老库 NULL 时现场按规则推断
        mt = f.get("mem_type") or infer_mem_type(f.get("relation"), f.get("content"), f.get("happened_at"))
        s *= type_boost(mt)
        s *= frequency_boost(f.get("access_count"))  # 访问频次（log 归一、封顶 100）
        s *= utility_boost(f, now, question, sims.get(fid))  # 距上次访问 + 与 query 相关性
        s *= novelty_boost(f, candidates)      # 与同批候选的相似度取反（奖励独特）
        s *= confidence_boost(f.get("importance_src"))  # 来源分级：manual>decision>llm>rule
        s *= interference_boost(f, conflict_ids)  # 矛盾对 / 否定词惩罚
        if RETENTION_ENABLED and now is not None:   # 保持度（可选组件，关闭时跳过）
            s *= retention_boost(f, now)
        scored_facts.append((s, f))
    scored_facts.sort(key=lambda x: -x[0])
    return [f for _, f in scored_facts]


# ---------------------------------------------------------------- 查询（重写：消除 conn.execute 依赖）
def ask(db, llm, user_id, question, offline, include_expired=None):
    """意图路由 -> 检索 -> 归纳。include_expired=None 时自动识别过期查询意图。"""
    if offline:
        route = {"type": "fact", "keywords": [question], "time_hint": ""}
    else:
        raw = llm.chat(ROUTE_SYSTEM, question, max_tokens=256)
        route = extract_json(raw)
        if isinstance(route, list):
            route = route[0] if route else {}
        if not isinstance(route, dict):
            route = {}
        route = route or {"type": "fact", "keywords": [question], "time_hint": ""}
    rtype = route.get("type", "fact")
    keywords = route.get("keywords") or []
    time_hint = route.get("time_hint") or ""
    # 过期可见性：显式参数优先；否则路由字段或问题命中关键词则开启
    if include_expired is None:
        include_expired = bool(route.get("include_expired")) or bool(EXPIRED_HINT_RE.search(question))
    # 模型可能不填 time_hint 或误填具体日期 -> 都从 keywords 里兜底提取相对时间词
    if not time_hint or not re.search(r"年|月|周|最近|近期", time_hint):
        for kw in keywords:
            if re.search(r"年|月|周|最近|近期", kw):
                time_hint = kw
                break
        else:
            time_hint = ""

    memories = []
    now = None
    m = db.get_max_happened(user_id)
    if m:
        now = datetime.strptime(m, "%Y-%m-%d")

    # 状态历史快照：带时间意图时，先算出 target 时刻各画像槽位的版本
    hist_memories = []
    if time_hint and now:
        tr0 = parse_time_hint(time_hint, now)
        if tr0:
            start_dt = datetime.strptime(tr0[0], "%Y-%m-%d")
            end_dt = datetime.strptime(tr0[1], "%Y-%m-%d")
            target = start_dt + (end_dt - start_dt) / 2
            target_str = target.strftime("%Y-%m-%d")
            hist_by_slot = {}
            for h in db.get_profile_history(user_id):
                if h["valid_from"] <= target_str and (h["valid_to"] is None or h["valid_to"] >= target_str):
                    hist_by_slot[(h["topic"], h["sub_topic"])] = h
            for p in db.get_profiles(user_id):
                key = (p["topic"], p["sub_topic"])
                if key in hist_by_slot:
                    hh = hist_by_slot[key]
                    hist_memories.append(
                        f"[画像] {p['topic']}::{p['sub_topic']}（{time_hint}时）= {hh['content']}"
                        f"（该版本 {hh['valid_from']} ~ {hh['valid_to'] or '至今'} 有效）")
                else:
                    hist_memories.append(
                        f"[画像] {p['topic']}::{p['sub_topic']}（{time_hint}时）= {p['content']}（从未变更）")

    if rtype == "state":
        if hist_memories:
            memories.extend(hist_memories)
        else:
            for p in db.get_profiles(user_id):
                memories.append(f"[画像] {p['topic']}::{p['sub_topic']} = {p['content']}")
    else:
        search_now = now if not time_hint else None
        facts = search_facts(db, llm, user_id, question, keywords, offline, now=search_now,
                             include_expired=include_expired)
        tr = parse_time_hint(time_hint, now)
        if tr:
            start, end = tr
            facts = [f for f in facts if start <= f["happened_at"] <= end]
        # 事实检索为空但带时间意图 -> 多为「一年前住哪」这类状态历史查询被误路由成 fact，兜底用历史快照
        if not facts and hist_memories:
            memories.extend(hist_memories)
        if len(facts) > 1:
            try:
                facts = rerank(question, facts)
            except Exception as e:
                print(f"    [警告] 重排失败，回退融合排序：{e}")
        # 访问回写：被采用进答案的 top 结果 +1。保持度组件开启时由 touch_fact 一并写
        # （避免重复计数），否则由 touch_access 写；Frequency/Utility 不依赖保持度组件。
        if not offline and now and facts:
            accessed_at = now.strftime("%Y-%m-%d")
            touched = set()
            if RETENTION_ENABLED:
                for f in facts[:TOUCH_TOPK]:
                    base, last, acc, tier = touch_retention(f, now)
                    db.touch_fact(user_id, f["id"], base, last, acc, tier, accessed_at=accessed_at)
                    touched.add(f["id"])
            if FREQUENCY_ON or UTILITY_ON:
                for f in facts[:TOUCH_TOPK]:
                    if f["id"] not in touched:
                        db.touch_access(user_id, f["id"], accessed_at)
        for f in facts:
            memories.append(f"[事实] {f['happened_at']} {f.get('relation')} {f.get('object')}：{f['content']}")
        if rtype == "flow":
            for e in db.get_events(user_id, layer="hot") + db.get_events(user_id, layer="cold"):
                memories.append(f"[事件] {e['happened_at']}: {e['content'][:150]}")

    if time_hint and memories:
        memories.append(f"[时间提示] 用户想查的是「{time_hint}」相关")

    mem_text = "\n".join(memories) if memories else "（无相关记忆）"
    if offline:
        return f"[离线模式] 类型={rtype}，命中 {len(memories)} 条。\n" + mem_text
    return llm.chat(ANSWER_SYSTEM, f"记忆：\n{mem_text}\n\n问题：{question}", max_tokens=512)


# ---------------------------------------------------------------- 入口
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--ask", type=str, default="")
    ap.add_argument("--no-llm", action="store_true")
    ap.add_argument("--seed-historical", action="store_true")
    ap.add_argument("--mark-important", type=str, default="", help="手动标注：按关键词匹配事实并标记重要度")
    ap.add_argument("--score", type=float, default=0.9, help="配合 --mark-important 的重要度分（默认 0.9）")
    ap.add_argument("--list-facts", action="store_true", help="列出所有事实及当前重要度")
    ap.add_argument("--backfill-entities", action="store_true", help="存量回填：按 object 分组重建 chronicle_entities")
    ap.add_argument("--list-entities", action="store_true", help="列出所有实体及其关联事实")
    ap.add_argument("--backfill-mem-type", action="store_true", help="存量回填：为老事实补 mem_type（规则推断）")
    ap.add_argument("--set-mem-type", type=str, default="", help="手动标注：按关键词匹配事实并设定记忆类型")
    ap.add_argument("--mem-type", type=str, default="semantic", choices=MEM_TYPE_CHOICES,
                    help="配合 --set-mem-type 的类型（默认 semantic）")
    ap.add_argument("--show-summary", action="store_true", help="查看当前滚动摘要")
    ap.add_argument("--clear-summary", action="store_true", help="清空当前滚动摘要")
    args = ap.parse_args()

    key, base, chat_model, embed_model = load_env()
    offline = args.no_llm or not key
    llm = None if offline else LLMClient(key, base, chat_model, embed_model)
    print("离线模式：规则模拟" if offline else f"真实模型：chat={chat_model}，embed={embed_model}")

    user_id = "u-chenxiao"
    dsn = build_dsn()
    db = PgMemoryDB(dsn)
    print(f"已连接 pgsql：{dsn.replace('password=' + read_env('DATABASE_PASSWORD'), 'password=***')}")

    if args.ask:
        print(f"\n问：{args.ask}\n")
        print(db.get_max_happened(user_id), "条事实 max happened_at")
        f_count = db.stats(user_id)[1]
        print(f"{f_count} 条事实已入库")
        print("答：", ask(db, llm, user_id, args.ask, offline))
        return

    if args.show_summary:
        row = db.get_summary(user_id)
        print("\n滚动摘要：")
        print(row["summary"] if row and row["summary"] else "（空）")
        if row:
            print(f"  更新于 {row['updated_at']}")
        return

    if args.clear_summary:
        db.save_summary(user_id, "", datetime.now().strftime("%Y-%m-%d"))
        print("已清空滚动摘要")
        return

    if args.list_facts:
        print("\n事实清单（含重要度）：")
        sel = "id, fingerprint, happened_at, relation, object, content, importance, importance_src, mem_type, last_accessed"
        if RETENTION_ENABLED:
            sel += ", base_retention, access_count, tier"
        for f in db._query(
                f"SELECT {sel} FROM event_chronicle WHERE user_id=%s ORDER BY happened_at", (user_id,)):
            imp = "无" if f["importance"] is None else f"{f['importance']:.2f} ({f['importance_src']})"
            line = (f"  {f['happened_at']}  {(f['relation'] or '')} {(f['object'] or '')}  "
                    f"{f['content']}  [importance={imp}] [type={f['mem_type'] or '?'}] "
                    f"[上次访问={f['last_accessed'] or '-'}]")
            if RETENTION_ENABLED:
                line += f"  [ret={f['base_retention']:.2f}/{f['tier']}/访问{f['access_count']}]"
            print(line)
        return

    if args.mark_important:
        rows = db.search_facts_keyword(user_id, [args.mark_important])
        for f in rows:
            db.set_fact_importance(user_id, f["id"], args.score)
        print(f"已手动标注 {len(rows)} 条匹配「{args.mark_important}」的事实 importance={args.score}（source=manual）")
        return

    if args.set_mem_type:
        rows = db.search_facts_keyword(user_id, [args.set_mem_type])
        n = sum(1 for f in rows if db.set_fact_mem_type(user_id, f["id"], args.mem_type))
        print(f"已手动标注 {n} 条匹配「{args.set_mem_type}」的事实 mem_type={args.mem_type}")
        return

    if args.backfill_mem_type:
        n = db.backfill_mem_types(user_id)
        print(f"已回填 {n} 条事实的 mem_type（规则推断）")
        return

    if args.backfill_entities:
        n = db.backfill_entities(user_id)
        print(f"已回填 {n} 个实体到 chronicle_entities（按 object 分组）")
        return

    if args.list_entities:
        print("\n实体清单（Graph Memory）：")
        for e in db._query(
                "SELECT entity, entity_type, linked_fact_ids FROM chronicle_entities WHERE user_id=%s ORDER BY entity",
                (user_id,)):
            ids = e["linked_fact_ids"] or []
            print(f"  [{e['entity_type'] or 'GENERIC'}] {e['entity']}  -> {len(ids)} 条事实")
        return

    # ---- 写入阶段（flush 复用 SQLite 版）
    sessions = [json.loads(l) for l in open(CHATS_PATH, encoding="utf-8")]
    if args.limit:
        sessions = sessions[:args.limit]
    print(f"对话 {len(sessions)} 段")

    buffer, buffer_tokens = [], 0
    flush_count = 0
    stat = {"state": 0, "fact": 0, "flow": 0}
    for s in sessions:
        size = est_tokens(blob_text(s))
        buffer.append(s)
        buffer_tokens += size
        if buffer_tokens > MAX_BUFFER_TOKENS:
            flush_count += 1
            r = flush(db, llm, user_id, buffer, offline)
            for k in stat:
                stat[k] += r[k]
            print(f"  flush #{flush_count}: {len(buffer)} 段 -> 状态 {r['state']}，事实 {r['fact']}，流水 {r['flow']}")
            dec = r.get("decisions") or {}
            if dec.get("conflict"):
                print(f"    决策：冲突 {dec['conflict']} 次 -> ADD {dec['ADD']} / UPDATE {dec['UPDATE']} "
                      f"/ DELETE {dec['DELETE']} / NOOP {dec['NOOP']} / 回退 {dec['fallback']}")
            buffer, buffer_tokens = [], 0
    if buffer:
        flush_count += 1
        r = flush(db, llm, user_id, buffer, offline)
        for k in stat:
            stat[k] += r[k]
        print(f"  flush #{flush_count}: {len(buffer)} 段 -> 状态 {r['state']}，事实 {r['fact']}，流水 {r['flow']}")
        dec = r.get("decisions") or {}
        if dec.get("conflict"):
            print(f"    决策：冲突 {dec['conflict']} 次 -> ADD {dec['ADD']} / UPDATE {dec['UPDATE']} "
                  f"/ DELETE {dec['DELETE']} / NOOP {dec['NOOP']} / 回退 {dec['fallback']}")

    wait_summary()   # 等后台摘要更新排空，避免 daemon 线程被强杀丢更新
    print(f"\n写入完成：共 {flush_count} 次 flush，状态 {stat['state']}，事实 {stat['fact']}，流水 {stat['flow']}")
    if SUMMARY_CONTEXT_ON:
        srow = db.get_summary(user_id)
        print(f"滚动摘要：{(srow['summary'][:80] + '…') if srow and len(srow['summary']) > 80 else (srow['summary'] if srow else '（空）')}")

    # ---- 上卷
    now = parse_date(sessions[-1]["created_at"]) + timedelta(days=1)
    rs = rollup(db, llm, user_id, now, offline)
    print(f"上卷完成：周摘要 {rs['week']}，月摘要 {rs['month']}，年摘要 {rs['year']}（now={now.strftime('%Y-%m-%d')}）")

    # ---- 预置一年前历史事实
    if args.seed_historical and not offline:
        vec = llm.embed(["购买了 AirPods Pro 降噪耳机"])[0]
        db.insert_fact(user_id, "F-seed-2025", "用户", "购买", "AirPods Pro 降噪耳机",
                       "2025-12-05", "2025年12月购买了 AirPods Pro 降噪耳机", vec, "2025-12-05")
        db.set_fact_importance(user_id, "F-seed-2025", 0.85, "manual")   # 演示手动标注通道
        print("已预置一条 2025-12-05 的历史事实（AirPods Pro，手动标注 importance=0.85）")

        # 预置状态历史：一年前(2025-12)住在北京 -> 半年前(2026-06)搬到上海（当前值保持上海）
        db._exec("DELETE FROM profile_history WHERE user_id=%s AND topic=%s AND sub_topic=%s",
                 (user_id, "联系方式", "所在城市"))
        db._exec("INSERT INTO profile_history(user_id,topic,sub_topic,content,valid_from,valid_to) "
                 "VALUES(%s,%s,%s,%s,%s,%s)",
                 (user_id, "联系方式", "所在城市", "北京", "2024-06-01", "2026-06-20"))
        db.upsert_profile(user_id, "联系方式", "所在城市", "上海", "2026-06-20")
        print("已预置状态历史：2024-06 北京 -> 2026-06-20 迁至上海")

    # ---- 统计
    p, f, e = db.stats(user_id)
    print(f"\n最终：画像 {p} 条，事实 {f} 条，事件 {e}（hot={e.get('hot', 0)} warm={e.get('warm', 0)} cold={e.get('cold', 0)}）")

    if not offline:
        print("\n" + "=" * 60)
        for q in ["用户现在住在哪个城市，电话多少？",
                  "用户最近退货的那单处理得怎么样了？",
                  "用户买过哪些电子产品？"]:
            print(f"\n问：{q}")
            print("答：", ask(db, llm, user_id, q, offline))


if __name__ == "__main__":
    main()
