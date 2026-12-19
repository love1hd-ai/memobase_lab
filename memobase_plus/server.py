# -*- coding: utf-8 -*-
"""记忆系统 HTTP 服务：FastAPI + APScheduler 定时上卷。

本文件是 API 层：只负责接口路由、鉴权、参数校验、定时任务和启动配置，
记忆的读写全部通过 ``core/engine.py`` 的 ``Memory`` 完成，不直接使用 core 里的其他模块。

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

启动（在 memobase_plus 目录下）：
  python3 server.py                   # 默认 127.0.0.1:8000
  python3 server.py --port 8080 --no-llm           # 离线模式 / 换端口

环境变量：
  MEM_API_TOKEN   非空时开启鉴权，请求需带 Bearer token
  MEM_DB_PATH     数据库路径，默认 output/memory.db
"""
import argparse
import os
import sys
from datetime import datetime
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from apscheduler.schedulers.background import BackgroundScheduler

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from core.engine import Memory  # noqa: E402  (路径注入后再导入)

# ---------------------------------------------------------------- 全局状态
FLUSH_THRESHOLD = 1024                # 缓冲累计超过这么多 token 时自动 flush
BUFFER_PATH = ROOT / "output" / "buffers.json"   # 缓冲区持久化文件（重启后恢复）
API_TOKEN = os.environ.get("MEM_API_TOKEN", "")     # 为空则关闭鉴权
NO_LLM = False                        # 命令行 --no-llm，启动前赋值

MEM: Memory = None                    # 一个实例服务所有用户，内部自带锁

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
    include_expired: bool | None = None   # 空则按问题语义自动判断是否查已过期事实


# ---------------------------------------------------------------- 生命周期
@app.on_event("startup")
def _startup():
    global MEM
    db_path = os.environ.get("MEM_DB_PATH", "")
    MEM = Memory(db_path=db_path or None,
                 offline=(True if NO_LLM else None),
                 buffer_path=BUFFER_PATH)
    _start_scheduler()
    auth_note = "已开启" if API_TOKEN else "未开启"
    mode = "离线模式：不调用模型，仅规则模拟" if MEM.offline else "在线模式"
    print(f"[启动] {mode}，数据库 {MEM.db_path}，缓冲文件 {BUFFER_PATH}，"
          f"定时上卷任务已注册，鉴权{auth_note}")


def _start_scheduler():
    sched = BackgroundScheduler(timezone="Asia/Shanghai")
    sched.add_job(_scheduled_rollup, "cron", hour=0, minute=5, id="daily_rollup")
    sched.start()
    app.state.scheduler = sched


def _scheduled_rollup():
    """定时上卷：对每个有数据的用户，按「当前时间」判断到期桶并上卷。"""
    now = datetime.now()
    for uid in MEM.users():
        try:
            rs = MEM.rollup(uid, now=now)
            if sum(rs.values()):
                print(f"[定时] {uid} 上卷：周{rs['week']} 月{rs['month']} 年{rs['year']}（{now:%Y-%m-%d}）")
        except Exception as e:
            print(f"[定时] {uid} 上卷失败：{e}")


# ---------------------------------------------------------------- 写入
@app.post("/users/{uid}/chats")
def write_chats(uid: str, req: ChatRequest):
    """写入一段对话。缓冲累计超 1024 token 时自动 flush。"""
    if MEM.offline:
        raise HTTPException(503, "离线模式下不可写入（需真实模型）")
    created_at = req.created_at or datetime.now().strftime("%Y/%m/%d %H:%M:%S")
    messages = [{"role": m.role, "content": m.content, "alias": m.alias or ""} for m in req.messages]
    tokens = MEM.add(messages, user_id=uid, created_at=created_at)

    flushed = None
    if tokens > FLUSH_THRESHOLD:
        flushed = _flush_user(uid)
    return {"user_id": uid, "buffered_tokens": 0 if flushed is not None else tokens, "flushed": flushed}


@app.post("/users/{uid}/chats/flush")
def manual_flush(uid: str):
    """手动触发该用户 flush（即使缓冲区未满）。"""
    if MEM.pending(uid) == 0:
        return {"user_id": uid, "flushed": None, "note": "缓冲区为空"}
    return {"user_id": uid, "flushed": _flush_user(uid)}




def _flush_user(uid: str):
    return MEM.flush(uid)


# ---------------------------------------------------------------- 查询
@app.get("/users/{uid}/profile")
def get_profile(uid: str):
    return {"user_id": uid, "profiles": MEM.profile(uid)}


@app.get("/users/{uid}/events")
def get_events(uid: str, layer: str = Query("", description="hot/warm/cold，空则全部"),
               since: str = Query("", description="YYYY-MM-DD，只取该日期之后")):
    rows = MEM.events(uid, layer=layer or None)
    if since:
        rows = [r for r in rows if r["happened_at"] >= since]
    return {"user_id": uid, "events": rows}


@app.get("/users/{uid}/facts")
def get_facts(uid: str, q: str = Query("", description="关键词，命中 relation/object/content"),
              relation: str = Query("", description="精确 relation 过滤"),
              since: str = Query("", description="YYYY-MM-DD 起始"),
              include_expired: bool = Query(False, description="是否包含已过期事实")):
    rows = MEM.facts(uid, query=q, relation=relation, include_expired=include_expired)
    if since:
        rows = [r for r in rows if r["happened_at"] >= since]
    return {"user_id": uid, "facts": rows}


@app.get("/users/{uid}/facts/{fact_id}/expire")
def expire_fact(uid: str, fact_id: int):
    """标记一条事实为过期（可逆）：默认检索不再返回。"""
    ok = MEM.mark_expired(fact_id, user_id=uid)
    return {"user_id": uid, "fact_id": fact_id, "expired": ok}


@app.get("/users/{uid}/facts/{fact_id}/revive")
def revive_fact(uid: str, fact_id: int):
    """复活一条已过期事实，重新进入默认检索。"""
    ok = MEM.revive_fact(fact_id, user_id=uid)
    return {"user_id": uid, "fact_id": fact_id, "revived": ok}


@app.post("/users/{uid}/ask")
def ask_user(uid: str, req: AskRequest):
    # 离线时不归纳，直接返回检索到的原文
    return {"user_id": uid, "question": req.question,
            "answer": MEM.ask(req.question, user_id=uid, include_expired=req.include_expired)}


# ---------------------------------------------------------------- 运维
@app.post("/admin/rollup")
def admin_rollup():
    now = datetime.now()
    return {"rolled_up": {uid: MEM.rollup(uid, now=now) for uid in MEM.users()}}


@app.get("/health")
def health():
    return {"status": "ok", "offline": MEM.offline, **MEM.stats()}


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
