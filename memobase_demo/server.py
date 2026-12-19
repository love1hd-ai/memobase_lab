# -*- coding: utf-8 -*-
"""记忆系统 P1 服务：FastAPI + APScheduler 定时上卷。

接口（多用户，user_id 通过路径参数隔离）：
  POST /users/{uid}/chats         写入一段对话（缓冲，超 1024 token 自动 flush）
  POST /users/{uid}/chats/flush   手动触发该用户 flush
  GET  /users/{uid}/profile       查画像
  GET  /users/{uid}/events        查事件（?layer=&since=）
  GET  /users/{uid}/facts         查事实（?q=&relation=&since=）
  POST /users/{uid}/ask           问答（意图路由 + 双检索 + 归纳）
  POST /admin/rollup              手动触发全量上卷（调试用）
  GET  /health                    健康检查

定时任务（APScheduler，时间驱动）：
  每天 00:05 跑一次 rollup —— 内部会判断哪些周/月/年桶已到期，只上卷新到期的。

启动：
  cd memobase_demo && python3 server.py            # 默认 127.0.0.1:8000
  python3 server.py --port 8080 --no-llm           # 离线模式 / 换端口
"""
import argparse
import json
import os
import threading
import uuid
from datetime import datetime, timedelta
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from apscheduler.schedulers.background import BackgroundScheduler

import memory_system as ms

# ---------------------------------------------------------------- 全局状态
DB_LOCK = threading.Lock()          # SQLite 单连接，写操作串行化
BUFFERS = {}                        # user_id -> {"sessions": [...], "tokens": int}
DB: ms.MemoryDB = None
LLM: ms.LLMClient = None
OFFLINE = False
NO_LLM = False                      # 模块级标志，__main__ 启动前赋值
BUFFER_PATH = ms.HERE / "output" / "buffers.json"   # 缓冲区持久化文件
API_TOKEN = os.environ.get("MEM_API_TOKEN", "")     # 为空则关闭鉴权

app = FastAPI(title="记忆系统 P1 服务", version="1.0")


# ---------------------------------------------------------------- API 鉴权
@app.middleware("http")
async def _auth(request: Request, call_next):
    """若设置了 MEM_API_TOKEN，除 /health 外所有请求都要带 Bearer token。"""
    if API_TOKEN and request.url.path not in ("/health",):
        auth = request.headers.get("authorization", "")
        token = auth[7:] if auth.lower().startswith("bearer ") else auth
        if token != API_TOKEN:
            return JSONResponse(status_code=401, content={"detail": "未授权：缺少或错误的 API token"})
    return await call_next(request)


# ---------------------------------------------------------------- Pydantic 模型
class Message(BaseModel):
    role: str = Field(..., description="user / assistant")
    content: str
    alias: str = ""


class ChatRequest(BaseModel):
    messages: list[Message]
    created_at: str = ""            # 形如 2026/12/10 18:00，缺省用当前时间


class AskRequest(BaseModel):
    question: str


# ---------------------------------------------------------------- 生命周期
@app.on_event("startup")
def _startup():
    global DB, LLM, OFFLINE
    key, base, chat_model, embed_model = ms.load_env()
    OFFLINE = NO_LLM or not key
    if OFFLINE:
        LLM = None
        print("[启动] 离线模式：不调用模型，仅规则模拟")
    else:
        LLM = ms.LLMClient(key, base, chat_model, embed_model)
        print(f"[启动] chat={chat_model}，embed={embed_model}")
    DB = ms.MemoryDB(ms.DB_PATH, check_same_thread=False)
    _load_buffers()
    _start_scheduler()
    auth_note = "已开启" if API_TOKEN else "未开启"
    print(f"[启动] 数据库 {ms.DB_PATH}，定时上卷任务已注册，鉴权{auth_note}")


def _start_scheduler():
    sched = BackgroundScheduler(timezone="Asia/Shanghai")
    sched.add_job(_scheduled_rollup, "cron", hour=0, minute=5, id="daily_rollup")
    sched.start()
    app.state.scheduler = sched


def _save_buffers():
    """把内存缓冲落盘，服务重启后可恢复未 flush 的对话。"""
    try:
        BUFFER_PATH.parent.mkdir(parents=True, exist_ok=True)
        BUFFER_PATH.write_text(json.dumps(BUFFERS, ensure_ascii=False), encoding="utf-8")
    except Exception as e:
        print(f"[缓冲] 持久化失败：{e}")


def _load_buffers():
    if BUFFER_PATH.exists():
        try:
            data = json.loads(BUFFER_PATH.read_text(encoding="utf-8"))
            for uid, buf in data.items():
                BUFFERS[uid] = {"sessions": buf.get("sessions", []), "tokens": int(buf.get("tokens", 0))}
            if BUFFERS:
                print(f"[缓冲] 从磁盘恢复 {len(BUFFERS)} 个用户的缓冲")
        except Exception as e:
            print(f"[缓冲] 加载失败：{e}")


def _scheduled_rollup():
    """定时上卷：对每个已有数据的用户，按「当前时间」判断到期桶并上卷。"""
    with DB_LOCK:
        users = [r["user_id"] for r in DB.conn.execute(
            "SELECT DISTINCT user_id FROM events").fetchall()]
    now = datetime.now()
    for uid in users:
        try:
            with DB_LOCK:
                rs = ms.rollup(DB, LLM, uid, now, OFFLINE)
            if sum(rs.values()):
                print(f"[定时] {uid} 上卷：周{rs['week']} 月{rs['month']} 年{rs['year']}（{now:%Y-%m-%d}）")
        except Exception as e:
            print(f"[定时] {uid} 上卷失败：{e}")


# ---------------------------------------------------------------- 写入
@app.post("/users/{uid}/chats")
def write_chats(uid: str, req: ChatRequest):
    """写入一段对话。缓冲累计超 1024 token 时自动 flush。"""
    if OFFLINE and LLM is None:
        raise HTTPException(503, "离线模式下不可写入（需真实模型）")
    created_at = req.created_at or datetime.now().strftime("%Y/%m/%d %H:%M")
    session = {
        "id": str(uuid.uuid4()),
        "created_at": created_at,
        "messages": [{"role": m.role, "content": m.content, "alias": m.alias or ""} for m in req.messages],
    }
    buf = BUFFERS.setdefault(uid, {"sessions": [], "tokens": 0})
    buf["sessions"].append(session)
    buf["tokens"] += ms.est_tokens(ms.blob_text(session))

    flushed = None
    if buf["tokens"] > ms.MAX_BUFFER_TOKENS:
        flushed = _flush_user(uid)
    _save_buffers()
    return {"user_id": uid, "buffered_tokens": buf["tokens"], "flushed": flushed}


@app.post("/users/{uid}/chats/flush")
def manual_flush(uid: str):
    """手动触发该用户 flush（即使缓冲区未满）。"""
    if not BUFFERS.get(uid, {}).get("sessions"):
        return {"user_id": uid, "flushed": None, "note": "缓冲区为空"}
    return {"user_id": uid, "flushed": _flush_user(uid)}


def _flush_user(uid):
    with DB_LOCK:
        buf = BUFFERS[uid]
        r = ms.flush(DB, LLM, uid, buf["sessions"], OFFLINE)
        BUFFERS[uid] = {"sessions": [], "tokens": 0}
    _save_buffers()
    return r


# ---------------------------------------------------------------- 查询
@app.get("/users/{uid}/profile")
def get_profile(uid: str):
    with DB_LOCK:
        return {"user_id": uid, "profiles": DB.get_profiles(uid)}


@app.get("/users/{uid}/events")
def get_events(uid: str, layer: str = Query("", description="hot/warm/cold，空则全部"),
               since: str = Query("", description="YYYY-MM-DD，只取该日期之后")):
    with DB_LOCK:
        rows = DB.get_events(uid, layer=layer or None)
    if since:
        rows = [r for r in rows if r["happened_at"] >= since]
    return {"user_id": uid, "events": rows}


@app.get("/users/{uid}/facts")
def get_facts(uid: str, q: str = Query("", description="关键词，命中 relation/object/content"),
              relation: str = Query("", description="精确 relation 过滤"),
              since: str = Query("", description="YYYY-MM-DD 起始")):
    with DB_LOCK:
        if q:
            rows = DB.search_facts_keyword(uid, [q])
        else:
            rows = [dict(r) for r in DB.conn.execute(
                "SELECT * FROM event_chronicle WHERE user_id=? ORDER BY happened_at DESC", (uid,))]
    if relation:
        rows = [r for r in rows if r["relation"] == relation]
    if since:
        rows = [r for r in rows if r["happened_at"] >= since]
    # 去掉向量二进制，避免响应过大
    for r in rows:
        r.pop("embedding", None)
    return {"user_id": uid, "facts": rows}


@app.post("/users/{uid}/ask")
def ask_user(uid: str, req: AskRequest):
    if OFFLINE and LLM is None:
        # 离线也能返回检索到的原文，只是不归纳
        with DB_LOCK:
            answer = ms.ask(DB, LLM, uid, req.question, offline=True)
        return {"user_id": uid, "question": req.question, "answer": answer}
    with DB_LOCK:
        answer = ms.ask(DB, LLM, uid, req.question, offline=False)
    return {"user_id": uid, "question": req.question, "answer": answer}


# ---------------------------------------------------------------- 运维
@app.post("/admin/rollup")
def admin_rollup():
    with DB_LOCK:
        users = [r["user_id"] for r in DB.conn.execute(
            "SELECT DISTINCT user_id FROM events").fetchall()]
    now = datetime.now()
    result = {}
    for uid in users:
        with DB_LOCK:
            result[uid] = ms.rollup(DB, LLM, uid, now, OFFLINE)
    return {"rolled_up": result}


@app.get("/health")
def health():
    with DB_LOCK:
        p = DB.conn.execute("SELECT COUNT(*) c FROM profiles").fetchone()["c"]
        f = DB.conn.execute("SELECT COUNT(*) c FROM event_chronicle").fetchone()["c"]
        e = DB.conn.execute("SELECT COUNT(*) c FROM events").fetchone()["c"]
    return {"status": "ok", "offline": OFFLINE, "profiles": p, "facts": f, "events": e}


# ---------------------------------------------------------------- 入口
if __name__ == "__main__":
    import uvicorn
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--no-llm", action="store_true", help="离线模式")
    args = ap.parse_args()
    NO_LLM = args.no_llm
    uvicorn.run(app, host=args.host, port=args.port)
