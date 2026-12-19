# -*- coding: utf-8 -*-
"""SQLite 版记忆系统 —— 存储层实现（已废弃，仅供学习参考）。

与共用逻辑（memory.py）的关系：
  提示词、LLM 客户端、权重函数、flush / rollup / search_facts / ask 等与存储无关的逻辑都在 memory.py；
  本文件只放 SQLite 相关部分：MemoryDB 类、建表语句、向量打包、数据库路径和命令行入口。
  PostgreSQL 版见 memory_pg.py。

注意：SQLite 版不再维护、不再接入新功能，新功能只做进 memory_pg.py。

用法：
  python3 memory_sqlite.py --limit 100          跑完整流程
  python3 memory_sqlite.py --limit 20           小规模快速验证
  python3 memory_sqlite.py --ask "用户住哪"      只做查询（需先跑过写入）
  python3 memory_sqlite.py --no-llm             离线模式（规则模拟，只验流程）

密钥/模型读取环境变量（与 demo.py 一致）：
  OPENAI_API_KEY / OPENAI_API_BASE / OPENAI_API_MODEL（chat，默认 glm-4-flash）
  OPEAN_API_EMBED_MODEL（embedding，默认 text-embedding-3-small）
"""
import argparse
import json
import sqlite3
import struct
from datetime import datetime, timedelta
from pathlib import Path

from memory import (
    # 共用逻辑与数据源
    CHATS_PATH, LLMClient, MAX_BUFFER_TOKENS, MEM_TYPE_CHOICES, SUMMARY_CONTEXT_ON,
    ask, blob_text, est_tokens, flush, load_env, parse_date, rollup, wait_summary,
    # MemoryDB 用到的纯逻辑
    ENTITY_STOPWORDS, infer_entity_type, infer_mem_type,
    # 保持度开关（开启时事实清单多显示保持度相关列）
    RETENTION_ENABLED,
)

HERE = Path(__file__).parent          # core/
ROOT = HERE.parent                    # 包根目录；data/ 和 output/ 放在这一级
DB_PATH = ROOT / "output" / "memory.db"


# ---------------------------------------------------------------- 向量打包（SQLite 用 BLOB 存浮点数组）
def pack_vec(v):
    return struct.pack(f"{len(v)}f", *v)


def unpack_vec(b):
    return list(struct.unpack(f"{len(b) // 4}f", b))


# ---------------------------------------------------------------- 数据层
# 事实表：id 是行身份（永不改变），fingerprint 是内容指纹（由 stable_id 按内容算出）。
# 两列分开后，事实被改写时行 id 不变，实体索引 / 矛盾对都认 id，不会因为内容变了而断链。
EVENT_CHRONICLE_DDL = """
        CREATE TABLE IF NOT EXISTS event_chronicle (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id TEXT NOT NULL, fingerprint TEXT NOT NULL,
            subject TEXT, relation TEXT, object TEXT,
            happened_at TEXT NOT NULL, content TEXT NOT NULL,
            embedding BLOB, created_at TEXT NOT NULL,
            importance REAL, importance_src TEXT,
            base_retention REAL DEFAULT 1.0, last_decayed_at TEXT,
            access_count INTEGER DEFAULT 0, tier TEXT DEFAULT 'STM',
            mem_type TEXT, last_accessed TEXT,
            expired_at TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_facts_user ON event_chronicle(user_id, happened_at);
"""
# 内容指纹的唯一索引单独建：老库要先完成 fact_id -> fingerprint 的迁移，这一列才存在
FACT_FINGERPRINT_INDEX_DDL = (
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_facts_fingerprint ON event_chronicle(user_id, fingerprint);")

# 矛盾对：fact_a / fact_b 存事实的行 id
FACT_CONFLICTS_DDL = """
        CREATE TABLE IF NOT EXISTS fact_conflicts (
            user_id TEXT NOT NULL, fact_a INTEGER NOT NULL, fact_b INTEGER NOT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY (user_id, fact_a, fact_b)
        );
"""


class MemoryDB:
    """三张表 + 向量存储（SQLite）。"""

    def __init__(self, path, check_same_thread=True, _skip_schema=False):
        self.path = path
        self.conn = sqlite3.connect(path, check_same_thread=check_same_thread)
        self.conn.row_factory = sqlite3.Row
        self._vec_cache = {}   # (user_id, include_expired) -> {行 id: vector}，避免重复 unpack
        if not _skip_schema:
            self._init_schema()

    def clone(self):
        """后台线程用的独立连接（SQLite 连接不能跨线程共享）。"""
        return MemoryDB(self.path, _skip_schema=True)

    def _init_schema(self):
        self.conn.executescript("""
        CREATE TABLE IF NOT EXISTS profiles (
            user_id TEXT NOT NULL, topic TEXT NOT NULL, sub_topic TEXT NOT NULL,
            content TEXT NOT NULL, updated_at TEXT NOT NULL,
            PRIMARY KEY (user_id, topic, sub_topic)
        );
        CREATE TABLE IF NOT EXISTS profile_history (
            user_id TEXT NOT NULL, topic TEXT NOT NULL, sub_topic TEXT NOT NULL,
            content TEXT NOT NULL, valid_from TEXT NOT NULL, valid_to TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_profile_history_user ON profile_history(user_id, topic, sub_topic);
        """ + EVENT_CHRONICLE_DDL + """
        CREATE TABLE IF NOT EXISTS events (
            user_id TEXT NOT NULL, event_id TEXT NOT NULL PRIMARY KEY,
            layer TEXT NOT NULL, bucket_id TEXT NOT NULL, content TEXT NOT NULL,
            happened_at TEXT NOT NULL, summarized_at TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_events_layer ON events(user_id, layer, bucket_id);
        CREATE TABLE IF NOT EXISTS chronicle_entities (
            user_id TEXT NOT NULL, entity TEXT NOT NULL, entity_type TEXT,
            linked_fact_ids TEXT NOT NULL,
            PRIMARY KEY (user_id, entity)
        );
        CREATE TABLE IF NOT EXISTS rolling_summary (
            user_id TEXT NOT NULL PRIMARY KEY,
            summary TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        """ + FACT_CONFLICTS_DDL)
        # 迁移：老库补 importance 两列（SQLite 不支持 ADD COLUMN IF NOT EXISTS，用 pragma 探测）
        cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(event_chronicle)")}
        if "importance" not in cols:
            self.conn.execute("ALTER TABLE event_chronicle ADD COLUMN importance REAL")
        if "importance_src" not in cols:
            self.conn.execute("ALTER TABLE event_chronicle ADD COLUMN importance_src TEXT")
        # 迁移：保持度组件 4 列（组件可选，关闭时这些列闲置，不影响）
        if "base_strength" in cols:                                   # 2026-12-11 列改名 base_strength -> base_retention
            self.conn.execute("ALTER TABLE event_chronicle RENAME COLUMN base_strength TO base_retention")
        elif "base_retention" not in cols:
            self.conn.execute("ALTER TABLE event_chronicle ADD COLUMN base_retention REAL DEFAULT 1.0")
        if "last_decayed_at" not in cols:
            self.conn.execute("ALTER TABLE event_chronicle ADD COLUMN last_decayed_at TEXT")
        if "access_count" not in cols:
            self.conn.execute("ALTER TABLE event_chronicle ADD COLUMN access_count INTEGER DEFAULT 0")
        if "tier" not in cols:
            self.conn.execute("ALTER TABLE event_chronicle ADD COLUMN tier TEXT DEFAULT 'STM'")
        # 迁移：记忆类型（老库为 NULL，查询时按规则兜底推断，可用 --backfill-mem-type 落库）
        if "mem_type" not in cols:
            self.conn.execute("ALTER TABLE event_chronicle ADD COLUMN mem_type TEXT")
        # 迁移：utility 用（距上次访问时间），老库为 NULL，打分时以 happened_at 兜底
        if "last_accessed" not in cols:
            self.conn.execute("ALTER TABLE event_chronicle ADD COLUMN last_accessed TEXT")
        # 迁移：过期标记（NULL=活跃）。老库全部视为活跃，不改历史数据
        if "expired_at" not in cols:
            self.conn.execute("ALTER TABLE event_chronicle ADD COLUMN expired_at TEXT")
        # 部分索引必须在 expired_at 列存在之后建（新库走 DDL 已含列；老库要等上面的 ALTER）
        self.conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_facts_active ON event_chronicle(user_id, happened_at) "
            "WHERE expired_at IS NULL")
        self.conn.commit()
        # 迁移：行 id 与内容指纹拆分（老库的 fact_id 既是主键又是内容指纹）
        if "fact_id" in cols and "id" not in cols:
            self._migrate_fingerprint()
        self.conn.execute(FACT_FINGERPRINT_INDEX_DDL)
        self.conn.commit()

    def _migrate_fingerprint(self):
        """老库迁移：fact_id（内容指纹兼主键）拆成 id（行）+ fingerprint（内容）。

        重建 event_chronicle，按原 rowid 顺序分配行 id；chronicle_entities.linked_fact_ids、
        fact_conflicts.fact_a/fact_b 原先存指纹，一并改存行 id。指向已不存在事实的引用直接清掉。
        整个迁移在一个事务里，失败则回滚，老表原样保留。
        """
        conn = self.conn
        try:
            conn.execute("BEGIN")   # 显式开事务：DDL 默认不自动进事务，否则迁移中途失败无法回滚
            conn.execute("ALTER TABLE event_chronicle RENAME TO event_chronicle_old")
            for stmt in EVENT_CHRONICLE_DDL.split(";"):
                if stmt.strip():
                    conn.execute(stmt)   # 此时 idx_facts_user 这个名字还被旧表的索引占着，会被跳过，删旧表后补建
            old_cols = [r["name"] for r in conn.execute("PRAGMA table_info(event_chronicle_old)")]
            new_cols = {r["name"] for r in conn.execute("PRAGMA table_info(event_chronicle)")}
            common = [("fingerprint" if c == "fact_id" else c) for c in old_cols]
            common = [p for p in zip(common, old_cols) if p[0] in new_cols]
            conn.execute(
                f"INSERT INTO event_chronicle({', '.join(s for s, _ in common)}) "
                f"SELECT {', '.join(c for _, c in common)} FROM event_chronicle_old ORDER BY rowid")
            fp2id = {(u, fp): i for u, fp, i in conn.execute(
                "SELECT user_id, fingerprint, id FROM event_chronicle")}

            dropped = 0
            for r in conn.execute(
                    "SELECT user_id, entity, linked_fact_ids FROM chronicle_entities").fetchall():
                old = json.loads(r["linked_fact_ids"]) if r["linked_fact_ids"] else []
                new = []
                for fp in old:
                    hit = fp2id.get((r["user_id"], fp))
                    if hit is None:
                        dropped += 1
                    elif hit not in new:
                        new.append(hit)
                conn.execute(
                    "UPDATE chronicle_entities SET linked_fact_ids=? WHERE user_id=? AND entity=?",
                    (json.dumps(new), r["user_id"], r["entity"]))

            conn.execute("ALTER TABLE fact_conflicts RENAME TO fact_conflicts_old")
            for stmt in FACT_CONFLICTS_DDL.split(";"):
                if stmt.strip():
                    conn.execute(stmt)
            conn.execute(
                "INSERT OR IGNORE INTO fact_conflicts(user_id,fact_a,fact_b,created_at) "
                "SELECT o.user_id, MIN(a.id, b.id), MAX(a.id, b.id), o.created_at "
                "FROM fact_conflicts_old o "
                "JOIN event_chronicle a ON a.user_id=o.user_id AND a.fingerprint=o.fact_a "
                "JOIN event_chronicle b ON b.user_id=o.user_id AND b.fingerprint=o.fact_b")
            lost = conn.execute("SELECT COUNT(*) FROM fact_conflicts_old").fetchone()[0] - \
                conn.execute("SELECT COUNT(*) FROM fact_conflicts").fetchone()[0]
            conn.execute("DROP TABLE fact_conflicts_old")
            conn.execute("DROP TABLE event_chronicle_old")
            # 旧表删掉后补回索引；唯一索引建不成（存在重复指纹）会让整个迁移回滚
            for stmt in ("CREATE INDEX IF NOT EXISTS idx_facts_user ON event_chronicle(user_id, happened_at);",
                         FACT_FINGERPRINT_INDEX_DDL):
                conn.execute(stmt)
            conn.commit()
            print(f"    [迁移] event_chronicle：fact_id 已拆为 id + fingerprint（{len(fp2id)} 条）；"
                  f"清理失效引用 {dropped} 条、失效矛盾对 {lost} 条")
        except Exception as e:
            conn.rollback()
            raise RuntimeError(f"event_chronicle 迁移失败，已回滚：{e}") from e

    # ---- 画像（状态，覆盖前先把旧值归档到 profile_history）
    def upsert_profile(self, user_id, topic, sub_topic, content, ts):
        row = self.conn.execute(
            "SELECT content, updated_at FROM profiles WHERE user_id=? AND topic=? AND sub_topic=?",
            (user_id, topic, sub_topic)).fetchone()
        if row and row["content"] != content:
            # 旧值存在且内容变了 -> 旧版本封口归档（valid_from=旧生效时间，valid_to=本次覆盖时间）
            self.conn.execute(
                "INSERT INTO profile_history(user_id,topic,sub_topic,content,valid_from,valid_to) VALUES(?,?,?,?,?,?)",
                (user_id, topic, sub_topic, row["content"], row["updated_at"] or ts, ts))
        self.conn.execute(
            "INSERT INTO profiles(user_id,topic,sub_topic,content,updated_at) VALUES(?,?,?,?,?) "
            "ON CONFLICT(user_id,topic,sub_topic) DO UPDATE SET content=excluded.content, updated_at=excluded.updated_at",
            (user_id, topic, sub_topic, content, ts))
        self.conn.commit()

    # ---- 事实（追加，幂等：同一用户下相同 fingerprint 自动跳过）
    def insert_fact(self, user_id, fingerprint, subject, relation, obj, happened_at, content, vector, ts,
                    importance=None, importance_src=None, mem_type=None):
        if mem_type not in MEM_TYPE_CHOICES:
            mem_type = infer_mem_type(relation, content, happened_at)
        # 指纹已存在：活跃行维持幂等跳过；已过期行则复活原 id（保住实体/矛盾引用）
        dup = self.conn.execute(
            "SELECT id, expired_at FROM event_chronicle WHERE user_id=? AND fingerprint=?",
            (user_id, fingerprint)).fetchone()
        if dup:
            if dup["expired_at"] is None:
                return None
            fid = dup["id"]
            self.conn.execute(
                "UPDATE event_chronicle SET happened_at=?, content=?, embedding=?, importance=?, "
                "importance_src=?, mem_type=?, expired_at=NULL WHERE id=?",
                (happened_at, content, pack_vec(vector) if vector else None,
                 importance, importance_src, mem_type, fid))
            self._upsert_entity(user_id, obj, relation, fid)
            for key in ((user_id, False), (user_id, True)):
                if key in self._vec_cache:
                    if vector is not None:
                        self._vec_cache[key][fid] = list(vector)
                    else:
                        self._vec_cache[key].pop(fid, None)
            self.conn.commit()
            return fid   # 复活返回原行 id
        cur = self.conn.execute(
            "INSERT OR IGNORE INTO event_chronicle"
            "(user_id,fingerprint,subject,relation,object,happened_at,content,embedding,created_at,importance,importance_src,mem_type) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (user_id, fingerprint, subject, relation, obj, happened_at, content,
             pack_vec(vector) if vector else None, ts, importance, importance_src, mem_type))
        fact_id = cur.lastrowid if cur.rowcount else None
        if fact_id:
            # 真正新插入（非重复跳过）-> 顺手把 object 作为实体建反向索引
            self._upsert_entity(user_id, obj, relation, fact_id)
            if vector is not None:
                # 新行是活跃事实：同步进默认视图缓存；含过期视图若已缓存也补上
                self._vec_cache.setdefault((user_id, False), {})[fact_id] = list(vector)
                if (user_id, True) in self._vec_cache:
                    self._vec_cache[(user_id, True)][fact_id] = list(vector)
        self.conn.commit()
        return fact_id  # 新插入返回行 id；已存在被跳过返回 None

    def _fingerprint_taken(self, user_id, fact_id, fingerprint):
        """同一用户下，这个指纹是否已被「另一条」事实占用（改写事实时用于避开唯一索引冲突）。"""
        row = self.conn.execute(
            "SELECT id FROM event_chronicle WHERE user_id=? AND fingerprint=?", (user_id, fingerprint)
        ).fetchone()
        return bool(row) and row["id"] != fact_id

    # ---- 矛盾对（Interference 打分用）
    def add_conflict(self, user_id, fact_a, fact_b, now=datetime.now()):
        """登记一对互相矛盾的事实（无序，a<b 规范化避免重复）；fact_a / fact_b 是事实的行 id。"""
        a, b = sorted((fact_a, fact_b))
        self.conn.execute(
            "INSERT OR IGNORE INTO fact_conflicts(user_id,fact_a,fact_b,created_at) VALUES(?,?,?,?)",
            (user_id, a, b, now.strftime("%Y-%m-%d")))
        self.conn.commit()

    def get_conflict_ids(self, user_id):
        """返回参与任一矛盾对的事实行 id 集合。"""
        rows = self.conn.execute(
            "SELECT fact_a, fact_b FROM fact_conflicts WHERE user_id=?", (user_id,)).fetchall()
        return {r[0] for r in rows} | {r[1] for r in rows}

    def remove_conflicts_of(self, user_id, fact_id):
        """事实被删除/覆盖时清理相关矛盾对，避免残留干扰打分。"""
        self.conn.execute(
            "DELETE FROM fact_conflicts WHERE user_id=? AND (fact_a=? OR fact_b=?)",
            (user_id, fact_id, fact_id))
        self.conn.commit()

    def _upsert_entity(self, user_id, entity, relation, fact_id):
        """把 object 作为实体写进 chronicle_entities，linked_fact_ids 追加事实的行 id（去重）。"""
        entity = (entity or "").strip()
        if not entity or len(entity) < 2 or entity in ENTITY_STOPWORDS:
            return
        row = self.conn.execute(
            "SELECT linked_fact_ids FROM chronicle_entities WHERE user_id=? AND entity=?",
            (user_id, entity)).fetchone()
        if row:
            ids = json.loads(row["linked_fact_ids"]) if row["linked_fact_ids"] else []
            if fact_id not in ids:
                ids.append(fact_id)
                self.conn.execute(
                    "UPDATE chronicle_entities SET linked_fact_ids=? WHERE user_id=? AND entity=?",
                    (json.dumps(ids, ensure_ascii=False), user_id, entity))
        else:
            self.conn.execute(
                "INSERT INTO chronicle_entities(user_id,entity,entity_type,linked_fact_ids) VALUES(?,?,?,?)",
                (user_id, entity, infer_entity_type(relation), json.dumps([fact_id], ensure_ascii=False)))

    def remove_fact_from_entities(self, user_id, fact_id):
        """从实体反向索引里摘掉某条事实（DELETE/UPDATE 前调用），清空后的实体行一并删除。"""
        rows = self.conn.execute(
            "SELECT entity, linked_fact_ids FROM chronicle_entities WHERE user_id=?", (user_id,)).fetchall()
        n = 0
        for r in rows:
            ids = json.loads(r["linked_fact_ids"]) if r["linked_fact_ids"] else []
            if fact_id not in ids:
                continue
            ids = [x for x in ids if x != fact_id]
            if ids:
                self.conn.execute(
                    "UPDATE chronicle_entities SET linked_fact_ids=? WHERE user_id=? AND entity=?",
                    (json.dumps(ids, ensure_ascii=False), user_id, r["entity"]))
            else:
                self.conn.execute(
                    "DELETE FROM chronicle_entities WHERE user_id=? AND entity=?", (user_id, r["entity"]))
            n += 1
        return n

    def update_fact(self, user_id, fact_id, subject, relation, obj, happened_at, content, vector,
                    importance=None, importance_src=None, mem_type=None, fingerprint=None):
        """LLM 决策 UPDATE：保留行 id 改写事实，并同步实体索引 / 向量缓存。

        fingerprint 是改写后内容的新指纹；不传则沿用旧指纹。若新指纹已被同用户另一条事实占用，
        同样沿用旧指纹（否则会撞唯一索引），这种情况说明合并后的内容与那条事实完全相同。
        """
        if mem_type not in MEM_TYPE_CHOICES:
            mem_type = infer_mem_type(relation, content, happened_at)
        self.remove_fact_from_entities(user_id, fact_id)
        fp_sql, fp_args = "", ()
        if fingerprint is not None and self._fingerprint_taken(user_id, fact_id, fingerprint):
            print(f"    [提示] 改写后的内容与另一条事实完全相同，事实 {fact_id} 沿用旧指纹")
            fingerprint = None
        if fingerprint is not None:
            fp_sql, fp_args = ", fingerprint=?", (fingerprint,)
        cur = self.conn.execute(
            "UPDATE event_chronicle SET subject=?, relation=?, object=?, happened_at=?, content=?, "
            "embedding=?, importance=?, importance_src=?, mem_type=?" + fp_sql +
            " WHERE id=? AND user_id=?",
            (subject, relation, obj, happened_at, content,
             pack_vec(vector) if vector else None, importance, importance_src, mem_type)
            + fp_args + (fact_id, user_id))
        if cur.rowcount:
            self._upsert_entity(user_id, obj, relation, fact_id)
            for key in ((user_id, False), (user_id, True)):
                if key in self._vec_cache:
                    if vector is not None:
                        self._vec_cache[key][fact_id] = list(vector)
                    else:
                        self._vec_cache[key].pop(fact_id, None)
        self.conn.commit()
        return cur.rowcount

    def delete_fact(self, user_id, fact_id):
        """LLM 决策 DELETE：删除事实并同步实体索引 / 向量缓存。"""
        self.remove_fact_from_entities(user_id, fact_id)
        cur = self.conn.execute(
            "DELETE FROM event_chronicle WHERE id=? AND user_id=?", (fact_id, user_id))
        for key in ((user_id, False), (user_id, True)):
            self._vec_cache.get(key, {}).pop(fact_id, None)
        self.conn.commit()
        return cur.rowcount

    def mark_expired(self, user_id, fact_id, ts):
        """标记过期（可逆）：默认视图不再可见，include_expired=True 可召回。保留行与全部引用。"""
        cur = self.conn.execute(
            "UPDATE event_chronicle SET expired_at=? WHERE id=? AND user_id=? AND expired_at IS NULL",
            (ts, fact_id, user_id))
        # 从默认视图缓存移除；含过期视图若已缓存则保留（行还在，向量没变）
        self._vec_cache.get((user_id, False), {}).pop(fact_id, None)
        self.conn.commit()
        return cur.rowcount

    def revive_fact(self, user_id, fact_id):
        """显式复活一条已过期事实，重新进入默认视图。"""
        cur = self.conn.execute(
            "UPDATE event_chronicle SET expired_at=NULL WHERE id=? AND user_id=? AND expired_at IS NOT NULL",
            (fact_id, user_id))
        if cur.rowcount:
            row = self.conn.execute(
                "SELECT embedding FROM event_chronicle WHERE id=?", (fact_id,)).fetchone()
            if row and row["embedding"] is not None:
                self._vec_cache.setdefault((user_id, False), {})[fact_id] = unpack_vec(row["embedding"])
        self.conn.commit()
        return cur.rowcount

    def search_entities(self, user_id, keywords):
        """实体路召回：keywords 命中 entity 文本 -> 返回 {entity, entity_type, linked_fact_ids}。"""
        if not keywords:
            return []
        conds = " OR ".join(["entity LIKE ?"] * len(keywords))
        args = [f"%{k}%" for k in keywords]
        rows = self.conn.execute(
            f"SELECT * FROM chronicle_entities WHERE user_id=? AND ({conds})",
            [user_id] + args).fetchall()
        out = []
        for r in rows:
            out.append({"entity": r["entity"], "entity_type": r["entity_type"],
                        "linked_fact_ids": json.loads(r["linked_fact_ids"]) if r["linked_fact_ids"] else []})
        return out

    def backfill_entities(self, user_id):
        """存量回填：扫描 event_chronicle 按 object 分组，重建 chronicle_entities。"""
        rows = self.conn.execute(
            "SELECT object, relation, GROUP_CONCAT(id) AS fids FROM event_chronicle "
            "WHERE user_id=? AND object IS NOT NULL AND object <> '' GROUP BY object, relation",
            (user_id,)).fetchall()
        n = 0
        for r in rows:
            entity = (r["object"] or "").strip()
            if not entity or len(entity) < 2 or entity in ENTITY_STOPWORDS:
                continue
            fids = [x for x in (r["fids"] or "").split(",") if x]
            self.conn.execute(
                "INSERT INTO chronicle_entities(user_id,entity,entity_type,linked_fact_ids) VALUES(?,?,?,?) "
                "ON CONFLICT(user_id,entity) DO UPDATE SET linked_fact_ids=excluded.linked_fact_ids",
                (user_id, entity, infer_entity_type(r["relation"]), json.dumps(fids, ensure_ascii=False)))
            n += 1
        self.conn.commit()
        return n

    def set_fact_importance(self, user_id, fact_id, importance, source="manual"):
        """手动标注某条事实的重要度（用户主动标记，source 记录来源）。"""
        self.conn.execute(
            "UPDATE event_chronicle SET importance=?, importance_src=? WHERE id=? AND user_id=?",
            (importance, source, fact_id, user_id))
        self.conn.commit()

    def set_fact_mem_type(self, user_id, fact_id, mem_type):
        """手动指定某条事实的记忆类型（semantic/episodic/procedural）。"""
        if mem_type not in MEM_TYPE_CHOICES:
            return 0
        cur = self.conn.execute(
            "UPDATE event_chronicle SET mem_type=? WHERE id=? AND user_id=?",
            (mem_type, fact_id, user_id))
        self.conn.commit()
        return cur.rowcount

    def backfill_mem_types(self, user_id):
        """存量回填：为 mem_type 为空的老事实按规则补类型，返回回填条数。"""
        rows = self.conn.execute(
            "SELECT id, relation, content, happened_at FROM event_chronicle "
            "WHERE user_id=? AND (mem_type IS NULL OR mem_type='')", (user_id,)).fetchall()
        for r in rows:
            self.conn.execute(
                "UPDATE event_chronicle SET mem_type=? WHERE id=?",
                (infer_mem_type(r["relation"], r["content"], r["happened_at"]), r["id"]))
        self.conn.commit()
        return len(rows)

    def touch_fact(self, user_id, fact_id, base_retention, last_decayed_at, access_count, tier,
                   accessed_at=None):
        """保持度组件写回：访问结算后的保持度/时间/次数/层级（可同时记 last_accessed）。"""
        sql = ("UPDATE event_chronicle SET base_retention=?, last_decayed_at=?, access_count=?, tier=?"
               + (", last_accessed=?" if accessed_at else "") + " WHERE id=? AND user_id=?")
        args = (base_retention, last_decayed_at, access_count, tier)
        if accessed_at:
            args += (accessed_at,)
        self.conn.execute(sql, args + (fact_id, user_id))
        self.conn.commit()

    def touch_access(self, user_id, fact_id, accessed_at):
        """Frequency/Utility 访问回写：access_count +1、last_accessed=本次访问日。"""
        self.conn.execute(
            "UPDATE event_chronicle SET access_count=COALESCE(access_count,0)+1, last_accessed=? "
            "WHERE id=? AND user_id=?", (accessed_at, fact_id, user_id))
        self.conn.commit()

    # ---- 事件（流水）
    def insert_event(self, user_id, event_id, layer, bucket_id, content, happened_at):
        self.conn.execute(
            "INSERT INTO events(user_id,event_id,layer,bucket_id,content,happened_at,summarized_at) "
            "VALUES(?,?,?,?,?,?,NULL)",
            (user_id, event_id, layer, bucket_id, content, happened_at))
        self.conn.commit()

    def replace_event(self, event_id, layer, bucket_id, content, summarized_at):
        """上卷：删除旧桶内的多条事件，写入一条摘要（新 event_id）。"""
        self.conn.execute(
            "INSERT INTO events(user_id,event_id,layer,bucket_id,content,happened_at,summarized_at) "
            "SELECT user_id,?,?,?,?,happened_at,? FROM events WHERE event_id=?",
            (event_id, layer, bucket_id, content, summarized_at, event_id))

    def delete_events(self, event_ids):
        for eid in event_ids:
            self.conn.execute("DELETE FROM events WHERE event_id=?", (eid,))
        self.conn.commit()

    # ---- 滚动摘要（每个用户一行，覆盖更新）
    def get_summary(self, user_id):
        row = self.conn.execute(
            "SELECT summary, updated_at FROM rolling_summary WHERE user_id=?", (user_id,)).fetchone()
        return dict(row) if row else None

    def save_summary(self, user_id, summary, ts):
        self.conn.execute(
            "INSERT INTO rolling_summary(user_id,summary,updated_at) VALUES(?,?,?) "
            "ON CONFLICT(user_id) DO UPDATE SET summary=excluded.summary, updated_at=excluded.updated_at",
            (user_id, summary, ts))
        self.conn.commit()

    # ---- 查询
    def get_profiles(self, user_id):
        return [dict(r) for r in self.conn.execute(
            "SELECT * FROM profiles WHERE user_id=? ORDER BY topic, sub_topic", (user_id,))]

    def get_profile_history(self, user_id):
        return [dict(r) for r in self.conn.execute(
            "SELECT user_id, topic, sub_topic, content, valid_from, valid_to "
            "FROM profile_history WHERE user_id=? ORDER BY topic, sub_topic, valid_from", (user_id,))]

    def get_events(self, user_id, layer=None):
        q = "SELECT * FROM events WHERE user_id=?"
        args = [user_id]
        if layer:
            q += " AND layer=?"
            args.append(layer)
        q += " ORDER BY happened_at"
        return [dict(r) for r in self.conn.execute(q, args)]

    def get_fact_vectors(self, user_id, include_expired=False):
        """加载某用户事实的向量（带缓存，用于余弦检索）。默认只取活跃事实。"""
        cache_key = (user_id, include_expired)
        if cache_key in self._vec_cache:
            return self._vec_cache[cache_key]
        sql = "SELECT id, embedding FROM event_chronicle WHERE user_id=? AND embedding IS NOT NULL"
        if not include_expired:
            sql += " AND expired_at IS NULL"
        rows = self.conn.execute(sql, (user_id,)).fetchall()
        vecs = {r["id"]: unpack_vec(r["embedding"]) for r in rows}
        self._vec_cache[cache_key] = vecs
        return vecs

    def search_facts_keyword(self, user_id, keywords, include_expired=False):
        if not keywords:
            return []
        conds = " OR ".join(["(relation LIKE ? OR object LIKE ? OR content LIKE ?)"] * len(keywords))
        args = []
        for k in keywords:
            args += [f"%{k}%", f"%{k}%", f"%{k}%"]
        sql = f"SELECT * FROM event_chronicle WHERE user_id=? AND ({conds})"
        if not include_expired:
            sql += " AND expired_at IS NULL"
        sql += " ORDER BY happened_at DESC"
        rows = self.conn.execute(sql, [user_id] + args).fetchall()
        return [dict(r) for r in rows]

    def get_fact_by_ids(self, ids, include_expired=False):
        """按 id 取事实。实体路后门：默认同样要挡住已过期行。"""
        if not ids:
            return []
        sql = f"SELECT * FROM event_chronicle WHERE id IN ({','.join('?' * len(ids))})"
        if not include_expired:
            sql += " AND expired_at IS NULL"
        return [dict(r) for r in self.conn.execute(sql, ids)]

    def get_all_facts(self, user_id, include_expired=False):
        """拉取事实（BM25 需要全局 df 统计）。默认只取活跃事实。"""
        sql = "SELECT * FROM event_chronicle WHERE user_id=?"
        if not include_expired:
            sql += " AND expired_at IS NULL"
        return [dict(r) for r in self.conn.execute(sql, (user_id,))]

    def stats(self, user_id):
        p = self.conn.execute("SELECT COUNT(*) c FROM profiles WHERE user_id=?", (user_id,)).fetchone()["c"]
        f = self.conn.execute("SELECT COUNT(*) c FROM event_chronicle WHERE user_id=?", (user_id,)).fetchone()["c"]
        e = self.conn.execute(
            "SELECT layer, COUNT(*) c FROM events WHERE user_id=? GROUP BY layer", (user_id,)).fetchall()
        return p, f, {r["layer"]: r["c"] for r in e}


# ---------------------------------------------------------------- 命令行入口
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0, help="只处理前 N 段对话")
    ap.add_argument("--ask", type=str, default="", help="只做查询（需先跑过写入）")
    ap.add_argument("--no-llm", action="store_true", help="离线模式（规则模拟，只验流程）")
    ap.add_argument("--seed-historical", action="store_true", help="预置一条一年前的历史事实，演示时间过滤")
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
    if offline:
        llm = None
        print("离线模式：不调用模型，规则模拟输出（只验证流程）")
    else:
        llm = LLMClient(key, base, chat_model, embed_model)
        print(f"真实模型：chat={chat_model}，embed={embed_model}")

    user_id = "u-chenxiao"
    db = MemoryDB(DB_PATH)

    if args.ask:
        print(f"\n问：{args.ask}\n")
        print(db.conn.execute("SELECT COUNT(*) c FROM event_chronicle WHERE user_id=?", (user_id,)).fetchone()["c"],
              "条事实已入库")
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
        for f in db.conn.execute(
                f"SELECT {sel} FROM event_chronicle WHERE user_id=? ORDER BY happened_at", (user_id,)):
            imp = "无" if f["importance"] is None else f"{f['importance']:.2f} ({f['importance_src']})"
            line = (f"  {f['happened_at']}  {f['relation'] or ''} {f['object'] or ''}  "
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
        for e in db.conn.execute(
                "SELECT entity, entity_type, linked_fact_ids FROM chronicle_entities WHERE user_id=? ORDER BY entity",
                (user_id,)):
            ids = json.loads(e["linked_fact_ids"]) if e["linked_fact_ids"] else []
            print(f"  [{e['entity_type'] or 'GENERIC'}] {e['entity']}  -> {len(ids)} 条事实")
        return

    # ---- 写入阶段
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

    # ---- 压缩阶段（上卷）
    now = parse_date(sessions[-1]["created_at"]) + timedelta(days=1)
    rs = rollup(db, llm, user_id, now, offline)
    print(f"上卷完成：周摘要 {rs['week']}，月摘要 {rs['month']}，年摘要 {rs['year']}（now={now.strftime('%Y-%m-%d')}）")

    # ---- 预置一条一年前的历史事实，演示「一年前」时间过滤
    if args.seed_historical and not offline:
        vec = llm.embed(["购买了 AirPods Pro 降噪耳机"])[0]
        db.insert_fact(user_id, "F-seed-2025", "用户", "购买", "AirPods Pro 降噪耳机",
                       "2025-12-05", "2025年12月购买了 AirPods Pro 降噪耳机", vec, "2025-12-05")
        db.set_fact_importance(user_id, "F-seed-2025", 0.85, "manual")   # 演示手动标注通道
        print("已预置一条 2025-12-05 的历史事实（AirPods Pro，正好一年前，手动标注 importance=0.85）")

        # 预置状态历史：一年前(2025-12)住在北京 -> 半年前(2026-06)搬到上海（当前值保持上海）
        db.conn.execute("DELETE FROM profile_history WHERE user_id=? AND topic=? AND sub_topic=?",
                        (user_id, "联系方式", "所在城市"))
        db.conn.execute(
            "INSERT INTO profile_history(user_id,topic,sub_topic,content,valid_from,valid_to) VALUES(?,?,?,?,?,?)",
            (user_id, "联系方式", "所在城市", "北京", "2024-06-01", "2026-06-20"))
        db.upsert_profile(user_id, "联系方式", "所在城市", "上海", "2026-06-20")
        db.conn.commit()
        print("已预置状态历史：2024-06 北京 -> 2026-06-20 迁至上海")

    # ---- 统计
    p, f, e = db.stats(user_id)
    print(f"\n最终：画像 {p} 条，事实 {f} 条，事件 {e}（hot={e.get('hot', 0)} warm={e.get('warm', 0)} cold={e.get('cold', 0)}）")

    # ---- 演示三类查询
    if not offline:
        print("\n" + "=" * 60)
        for q in ["用户现在住在哪个城市，电话多少？",
                  "用户最近退货的那单处理得怎么样了？",
                  "用户买过哪些电子产品？"]:
            print(f"\n问：{q}")
            print("答：", ask(db, llm, user_id, q, offline))


if __name__ == "__main__":
    main()
