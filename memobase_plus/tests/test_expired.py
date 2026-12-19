# -*- coding: utf-8 -*-
"""端到端验证：过期标记 / 默认隐藏 / 显式召回 / 复活 / 引用保住 / 老库迁移。"""
import sys, tempfile, os
from pathlib import Path
ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "core"))

from memory_sqlite import MemoryDB
from engine import Memory

def check(name, cond):
    print(("  PASS  " if cond else "  FAIL  ") + name)
    if not cond:
        raise AssertionError(name)

tmp = tempfile.mktemp(suffix=".db")
print("临时库:", tmp)

# ---- 1. 建库与写入 ----
db = MemoryDB(tmp)
fid = db.insert_fact("u1", "F1", "用户", "购买", "苹果手机", "2025-06-01",
                     "2025年6月购买了苹果手机", [0.1]*1536, "2025-06-01", importance=0.7)
check("写入事实拿到 id", fid is not None)
check("默认视图可见", len(db.get_all_facts("u1")) == 1)

# ---- 2. 标记过期 ----
check("mark_expired 返回 1", db.mark_expired("u1", fid, "2026-01-01") == 1)
check("默认视图隐藏", len(db.get_all_facts("u1")) == 0)
check("get_fact_by_ids 默认挡住", len(db.get_fact_by_ids([fid])) == 0)
check("向量路默认挡住", len(db.get_fact_vectors("u1")) == 0)
check("显式视图可见", len(db.get_all_facts("u1", include_expired=True)) == 1)
check("显式 by_ids 可见", len(db.get_fact_by_ids([fid], include_expired=True)) == 1)
check("显式向量路可见", len(db.get_fact_vectors("u1", include_expired=True)) == 1)

# ---- 3. 复活（直接方法） ----
check("revive_fact 返回 1", db.revive_fact("u1", fid) == 1)
check("复活后默认可见", len(db.get_all_facts("u1")) == 1)

# ---- 4. 写入侧复活：同 fingerprint 重新写入 ----
db.mark_expired("u1", fid, "2026-02-01")
fid2 = db.insert_fact("u1", "F1", "用户", "购买", "苹果手机", "2025-06-01",
                      "2025年6月购买了苹果手机", [0.2]*1536, "2026-03-01", importance=0.8)
check("同指纹重新写入 → 复活原 id（不是新行）", fid2 == fid)
check("复活后默认视图可见", len(db.get_all_facts("u1")) == 1)
check("复活后向量已刷新", abs(db.get_fact_vectors("u1")[fid][0] - 0.2) < 1e-6)
check("复活后 importance 已刷新", db.get_all_facts("u1")[0]["importance"] == 0.8)

# ---- 5. 活跃行仍幂等跳过 ----
fid3 = db.insert_fact("u1", "F1", "用户", "购买", "苹果手机", "2025-06-01",
                      "2025年6月购买了苹果手机", [0.3]*1536, "2026-04-01")
check("活跃行重复写入 → 幂等跳过（None）", fid3 is None)
check("库里仍只有一行", len(db.get_all_facts("u1", include_expired=True)) == 1)

# ---- 6. 引用保住：实体索引仍指向原 id ----
ent = db.search_entities("u1", ["苹果手机"])
check("实体路仍能召回原 id", ent and fid in ent[0]["linked_fact_ids"])

# ---- 7. engine 层端到端（离线模式，无需 LLM） ----
m = Memory(db_path=Path(tmp))
m.remember([{"role":"user","content":"我养了一只猫"}], user_id="e1", flush=True)
rows = m.facts("e1")
check("engine facts 默认有数据", len(rows) >= 1)
target = rows[0]["id"]
check("engine.mark_expired", m.mark_expired(target, user_id="e1") is True)
check("engine facts 默认隐藏", len(m.facts("e1")) == 0)
check("engine facts include_expired 可见", len(m.facts("e1", include_expired=True)) == 1)
check("engine.recall 默认空", len(m.recall("猫", user_id="e1")) == 0)
check("engine.recall include_expired 有结果", len(m.recall("猫", user_id="e1", include_expired=True)) >= 1)
check("engine.revive_fact", m.revive_fact(target, user_id="e1") is True)
check("engine recall 复活后可见", len(m.recall("猫", user_id="e1")) >= 1)

# ---- 8. 老库迁移：模拟用旧 DDL 建的表 ----
old = tempfile.mktemp(suffix=".db")
import sqlite3
c = sqlite3.connect(old)
c.execute("CREATE TABLE event_chronicle (id INTEGER PRIMARY KEY, user_id TEXT, fingerprint TEXT, "
          "subject TEXT, relation TEXT, object TEXT, happened_at TEXT, content TEXT, embedding BLOB, "
          "created_at TEXT, importance REAL, importance_src TEXT, base_retention REAL, last_decayed_at TEXT, "
          "access_count INTEGER, tier TEXT, mem_type TEXT, last_accessed TEXT)")
c.execute("INSERT INTO event_chronicle(user_id,fingerprint,happened_at,content,created_at) "
          "VALUES('old','OF1','2024-01-01','老库事实','2024-01-01')")
c.commit(); c.close()
db2 = MemoryDB(old)
cols = {r["name"] for r in db2.conn.execute("PRAGMA table_info(event_chronicle)")}
check("老库迁移补出 expired_at 列", "expired_at" in cols)
check("老库数据未丢", len(db2.get_all_facts("old")) == 1)
check("老库默认视为活跃", db2.get_all_facts("old")[0]["expired_at"] is None)

print("\n全部通过")
