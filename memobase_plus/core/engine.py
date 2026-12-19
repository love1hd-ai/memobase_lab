# -*- coding: utf-8 -*-
"""memobase_plus 对外统一入口。

不依赖 HTTP，直接在进程内使用记忆系统；所有实现代码都在 ``core/`` 下。

快速上手
--------
推荐按包导入：

    from memobase_plus import Memory

    with Memory() as m:
        m.remember([{"role": "user", "content": "我叫张三，住在杭州"}],
                   user_id="u1")
        print(m.recall("我叫什么", user_id="u1"))
        print(m.profile("u1"))

也可以直接导入本模块（memobase_plus 在 sys.path 上时）：

    from memobase_plus.core.engine import Memory

设计约定
--------
- ``user_id`` 是唯一隔离键；构造时传入 ``user_id`` 后，后续方法可省略。
- 写入默认走缓冲（与 server 一致），``remember`` 结束会立刻 flush；
  若只想攒着，用 ``add``，之后再显式 ``flush``。
- ``recall`` / ``ask`` 前会自动 flush 该用户待处理缓冲，避免"刚说完查不到"。
- 未配置 API key 时自动进入离线模式（规则抽取 + 关键词检索），不会抛错。
- 所有读写都在同一把锁内，可以被多个线程共享（HTTP 服务里一个实例服务所有用户）。
- 传入 ``buffer_path`` 后，未 flush 的缓冲会落盘，进程重启后可恢复。

对外分层：根目录的 ``server.py``（HTTP 接口）和 ``eval.py``（评测）只引用本文件，
不直接使用 ``core/`` 里的其他模块。
"""
from __future__ import annotations

import json
import os
import sys
import threading
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Sequence

CORE = Path(__file__).resolve().parent          # core/
ROOT = CORE.parent                              # 包根目录；data/ 和 output/ 放在这一级
if str(CORE) not in sys.path:
    sys.path.insert(0, str(CORE))

import memory as ms  # noqa: E402  (路径注入后再导入)
from memory_sqlite import MemoryDB  # noqa: E402

__all__ = ["Memory", "connect"]

DEFAULT_DB = ROOT / "output" / "memory.db"


class Memory:
    """一套记忆库的进程内封装（SQLite 版）。

    参数
    ----
    db_path : 数据库路径，默认 ``memobase_plus/output/memory.db``
    user_id : 默认用户；传入后各方法可省略 user_id
    offline : 强制离线/在线；None 表示按是否拿到 API key 自动判断
    api_key / base_url / chat_model / embed_model :
        覆盖 ``load_env()`` 读到的模型配置（便于测试或多环境切换）
    buffer_path : 未 flush 缓冲的落盘文件；None（默认）表示只放内存
    """

    def __init__(
        self,
        db_path: str | Path | None = None,
        user_id: str | None = None,
        offline: bool | None = None,
        api_key: str | None = None,
        base_url: str | None = None,
        chat_model: str | None = None,
        embed_model: str | None = None,
        buffer_path: str | Path | None = None,
    ) -> None:
        try:
            key, base, chat, embed = ms.load_env()
        except Exception:      # 无 ~/.bashrc 等异常环境下退回默认值
            key, base, chat, embed = "", "", "glm-4-flash", "text-embedding-3-small"
        key = key if api_key is None else api_key
        base = base if base_url is None else base_url
        chat = chat if chat_model is None else chat_model
        embed = embed if embed_model is None else embed_model

        self.offline = (not key) if offline is None else bool(offline)
        self.llm = None if self.offline else ms.LLMClient(key, base, chat, embed)

        path = Path(db_path) if db_path else DEFAULT_DB
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db_path = path
        self.db = MemoryDB(str(path), check_same_thread=False)

        self.default_user = user_id
        self._lock = threading.RLock()
        self._buffers: dict[str, dict[str, Any]] = {}
        self.buffer_path = Path(buffer_path) if buffer_path else None
        self._load_buffers()

    def _save_buffers(self) -> None:
        """把未 flush 的缓冲落盘（指定了 buffer_path 时），先写临时文件再替换。"""
        if self.buffer_path is None:
            return
        try:
            self.buffer_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.buffer_path.with_name(self.buffer_path.name + ".tmp")
            tmp.write_text(json.dumps(self._buffers, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp, self.buffer_path)
        except Exception as e:
            print(f"[缓冲] 持久化失败：{e}")

    def _load_buffers(self) -> None:
        if self.buffer_path is None or not self.buffer_path.exists():
            return
        try:
            data = json.loads(self.buffer_path.read_text(encoding="utf-8"))
            for uid, buf in data.items():
                self._buffers[uid] = {"sessions": buf.get("sessions", []),
                                      "tokens": int(buf.get("tokens", 0))}
        except Exception as e:
            print(f"[缓冲] 加载失败：{e}")

    # ------------------------------------------------------------ 基础
    def _uid(self, user_id: str | None) -> str:
        uid = user_id or self.default_user
        if not uid:
            raise ValueError("缺少 user_id：请在构造时传入，或调用时显式指定")
        return uid

    @staticmethod
    def _norm_messages(messages: Sequence[Any]) -> list[dict[str, str]]:
        out = []
        for m in messages:
            if isinstance(m, str):
                out.append({"role": "user", "content": m, "alias": ""})
            else:
                out.append({
                    "role": str(m.get("role") or "user"),
                    "content": str(m.get("content") or ""),
                    "alias": str(m.get("alias") or ""),
                })
        return out

    # ------------------------------------------------------------ 写入
    def add(
        self,
        messages: Sequence[Any],
        user_id: str | None = None,
        created_at: str = "",
    ) -> int:
        """把一段对话放进缓冲（不触发抽取），返回当前缓冲 token 数。"""
        uid = self._uid(user_id)
        session = {
            "id": str(uuid.uuid4()),
            "created_at": created_at or datetime.now().strftime("%Y/%m/%d %H:%M:%S"),
            "messages": self._norm_messages(messages),
        }
        with self._lock:
            buf = self._buffers.setdefault(uid, {"sessions": [], "tokens": 0})
            buf["sessions"].append(session)
            buf["tokens"] += ms.est_tokens(ms.blob_text(session))
            self._save_buffers()
            return buf["tokens"]

    def flush(self, user_id: str | None = None) -> dict[str, int] | None:
        """立即把该用户缓冲写入三表；缓冲为空返回 None。"""
        uid = self._uid(user_id)
        buf = self._buffers.get(uid)
        if not buf or not buf["sessions"]:
            return None
        with self._lock:
            result = ms.flush(self.db, self.llm, uid, buf["sessions"], self.offline)
            buf["sessions"], buf["tokens"] = [], 0
            self._save_buffers()
        return result

    def remember(
        self,
        messages: Sequence[Any],
        user_id: str | None = None,
        created_at: str = "",
        flush: bool = True,
    ) -> dict[str, int] | None:
        """写入一段对话并（默认）立刻抽取入库。"""
        self.add(messages, user_id=user_id, created_at=created_at)
        return self.flush(user_id) if flush else None

    def pending(self, user_id: str | None = None) -> int:
        """该用户还在缓冲里、尚未入库的对话段数。"""
        uid = self._uid(user_id)
        with self._lock:
            return len(self._buffers.get(uid, {}).get("sessions", []))

    def flush_all(self) -> dict[str, dict[str, int] | None]:
        """flush 所有有待处理缓冲的用户。"""
        return {uid: self.flush(uid) for uid, b in list(self._buffers.items()) if b["sessions"]}

    # ------------------------------------------------------------ 读取
    def _ensure_flushed(self, uid: str) -> None:
        if self._buffers.get(uid, {}).get("sessions"):
            self.flush(uid)

    def _now(self, uid: str) -> datetime | None:
        row = self.db.conn.execute(
            "SELECT MAX(happened_at) m FROM event_chronicle WHERE user_id=?", (uid,)
        ).fetchone()
        if row and row["m"]:
            return datetime.strptime(row["m"], "%Y-%m-%d")
        return None

    def recall(
        self,
        query: str,
        user_id: str | None = None,
        top_k: int = 8,
        keywords: Iterable[str] | None = None,
        time_hint: str = "",
        now: datetime | None = None,
        include_expired: bool = False,
    ) -> list[dict[str, Any]]:
        """按 query 召回事实，返回结构化条目（按综合得分排序）。

        ``time_hint`` 支持"去年 / 上个月 / 最近"这类相对时间，会按
        ``happened_at`` 过滤。返回字段：id / fingerprint / happened_at / relation /
        object / content / importance / mem_type / rank。

        ``id`` 是这条事实的行 id，内容改写后也不变，删除、标注都认它；
        ``fingerprint`` 是按内容算出的指纹，同一条事实被重复抽取时指纹相同，用来去重。
        ``include_expired=True`` 时把已标记过期的事实一并召回（默认只查活跃事实）。
        """
        uid = self._uid(user_id)
        self._ensure_flushed(uid)

        kws = list(keywords) if keywords is not None else ms.tokenize(query)[:6]
        now_dt = now if now is not None else self._now(uid)

        with self._lock:
            facts = ms.search_facts(
                self.db, self.llm, uid, query, kws, self.offline,
                now=(now_dt if not time_hint else None),
                include_expired=include_expired,
            )

        if time_hint and now_dt:
            tr = ms.parse_time_hint(time_hint, now_dt)
            if tr:
                start, end = tr
                facts = [f for f in facts if start <= f["happened_at"] <= end]

        items = []
        for rank, f in enumerate(facts[:top_k], 1):
            items.append({
                "rank": rank,
                "id": f["id"],
                "fingerprint": f["fingerprint"],
                "happened_at": f["happened_at"],
                "relation": f.get("relation") or "",
                "object": f.get("object") or "",
                "content": f["content"],
                "importance": f.get("importance"),
                "mem_type": f.get("mem_type"),
            })
        return items

    def profile(self, user_id: str | None = None) -> list[dict[str, Any]]:
        """当前画像槽位（topic / sub_topic / content / updated_at）。"""
        uid = self._uid(user_id)
        with self._lock:
            return [dict(p) for p in self.db.get_profiles(uid)]

    def profile_history(self, user_id: str | None = None) -> list[dict[str, Any]]:
        """画像历史版本（valid_from / valid_to），用于"某时刻是什么值"。"""
        uid = self._uid(user_id)
        with self._lock:
            return [dict(h) for h in self.db.get_profile_history(uid)]

    def events(self, user_id: str | None = None, layer: str | None = None) -> list[dict[str, Any]]:
        """事件热层/温层/冷层（layer 取 hot / warm / cold，空为全部）。"""
        uid = self._uid(user_id)
        with self._lock:
            return [dict(e) for e in self.db.get_events(uid, layer=layer or None)]

    def facts(
        self,
        user_id: str | None = None,
        query: str = "",
        relation: str = "",
        include_expired: bool = False,
    ) -> list[dict[str, Any]]:
        """列事实：query 走关键词检索，relation 做精确过滤。默认不列已过期事实。"""
        uid = self._uid(user_id)
        with self._lock:
            active = "" if include_expired else " AND expired_at IS NULL"
            if query:
                rows = [dict(f) for f in self.db.search_facts_keyword(
                    uid, [query], include_expired=include_expired)]
            else:
                rows = [
                    dict(r) for r in self.db.conn.execute(
                        "SELECT * FROM event_chronicle WHERE user_id=?" + active + " ORDER BY happened_at DESC",
                        (uid,),
                    )
                ]
        if relation:
            rows = [r for r in rows if r.get("relation") == relation]
        for r in rows:
            r.pop("embedding", None)
        return rows

    def summary(self, user_id: str | None = None) -> str:
        """滚动摘要正文；无摘要返回空串。"""
        uid = self._uid(user_id)
        with self._lock:
            row = self.db.get_summary(uid)
            return (row["summary"] if row else "") or ""

    def ask(self, question: str, user_id: str | None = None, include_expired: bool | None = None) -> str:
        """完整问答：意图路由 → 多路检索 → 重排 → LLM 归纳。

        include_expired=None 时由问题语义自动判断（含"过期/归档"等词则开启）。
        """
        uid = self._uid(user_id)
        self._ensure_flushed(uid)
        with self._lock:
            return ms.ask(self.db, self.llm, uid, question, self.offline, include_expired=include_expired)

    def mark_expired(self, fact_id: int, user_id: str | None = None) -> bool:
        """把一条事实标记为过期（可逆）：默认检索不再返回，include_expired=True 仍可召回。"""
        uid = self._uid(user_id)
        with self._lock:
            return bool(self.db.mark_expired(uid, fact_id, datetime.now().strftime("%Y-%m-%d")))

    def revive_fact(self, fact_id: int, user_id: str | None = None) -> bool:
        """复活一条已过期事实，重新进入默认检索视图。"""
        uid = self._uid(user_id)
        with self._lock:
            return bool(self.db.revive_fact(uid, fact_id))

    def stats(self, user_id: str | None = None) -> dict[str, Any]:
        """画像 / 事实 / 事件条数。不传 user_id 且没有默认用户时，返回整库的总条数。"""
        uid = user_id or self.default_user
        with self._lock:
            if not uid:
                count = lambda sql: self.db.conn.execute(sql).fetchone()["c"]
                return {"profiles": count("SELECT COUNT(*) c FROM profiles"),
                        "facts": count("SELECT COUNT(*) c FROM event_chronicle"),
                        "events": count("SELECT COUNT(*) c FROM events")}
            p, f, e = self.db.stats(uid)
            return {"profiles": p, "facts": f, "events": e}

    def users(self) -> list[str]:
        """库里有数据（画像 / 事实 / 事件任一）的全部用户 id。"""
        out = set()
        with self._lock:
            for table in ("profiles", "event_chronicle", "events"):
                out.update(r["user_id"] for r in
                           self.db.conn.execute(f"SELECT DISTINCT user_id FROM {table}"))
        return sorted(out)

    # ------------------------------------------------------------ 维护
    def delete_fact(self, fact_id: int, user_id: str | None = None) -> None:
        """按行 id 删除一条事实，并清理与它相关的冲突对（id 取 recall() / facts() 返回的 ``id``）。"""
        uid = self._uid(user_id)
        with self._lock:
            self.db.delete_fact(uid, fact_id)
            self.db.remove_conflicts_of(uid, fact_id)

    def rollup(self, user_id: str | None = None, now: datetime | None = None) -> dict[str, int]:
        """手动触发上卷（热→周→月→年），一般由定时任务负责。"""
        uid = self._uid(user_id)
        with self._lock:
            return ms.rollup(self.db, self.llm, uid, now or datetime.now(), self.offline)

    def wait_summary(self, timeout: int = 30) -> None:
        """等待后台摘要队列排空，退出前调用可避免丢更新。"""
        ms.wait_summary(timeout)

    def close(self) -> None:
        """收尾：flush 缓冲、等摘要、关连接。可重复调用。"""
        if self.db is None:
            return
        try:
            self.flush_all()
            self.wait_summary()
        finally:
            self.db.conn.close()
            self.db = None  # type: ignore[assignment]

    def __enter__(self) -> "Memory":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


def connect(**kwargs: Any) -> Memory:
    """``Memory(...)`` 的函数式简写。"""
    return Memory(**kwargs)
