# -*- coding: utf-8 -*-
"""验证 ask 的过期意图自动识别：打桩 search_facts 观察 include_expired 开关。"""
import sys, tempfile
from pathlib import Path
ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "core"))
from engine import Memory
import memory as ms
from memory import EXPIRED_HINT_RE

def check(name, cond):
    print(("  PASS  " if cond else "  FAIL  ") + name)
    if not cond: raise AssertionError(name)

check("正则命中'过期的地址'", bool(EXPIRED_HINT_RE.search("查一下我之前过期的地址")))
check("正则命中'旧记录'", bool(EXPIRED_HINT_RE.search("把旧记录找出来")))
check("普通问题不误命中", not EXPIRED_HINT_RE.search("我一年前买了什么"))

tmp = tempfile.mktemp(suffix=".db")
m = Memory(db_path=Path(tmp))
m.remember([{"role":"user","content":"我买了一台笔记本电脑"}], user_id="u1", flush=True)
fid = m.facts("u1")[0]["id"]
m.mark_expired(fid, user_id="u1")
check("标记后默认召回不含该条", fid not in [r["id"] for r in m.recall("笔记本电脑", user_id="u1")])
check("include_expired 召回含该条", fid in [r["id"] for r in m.recall("笔记本电脑", user_id="u1", include_expired=True)])

orig = ms.search_facts
seen = {}
def spy(*a, **kw):
    seen['inc'] = kw.get('include_expired')
    return orig(*a, **kw)
ms.search_facts = spy
try:
    m.ask("过期的笔记本电脑是什么", user_id="u1")
    check("ask 含'过期' → 自动开启", seen.get('inc') is True)
    m.ask("我买了什么笔记本电脑", user_id="u1")
    check("ask 普通问题 → 默认关闭", seen.get('inc') is False)
    m.ask("我买了什么笔记本电脑", user_id="u1", include_expired=True)
    check("ask 显式 True → 开启", seen.get('inc') is True)
    m.ask("我买了什么笔记本电脑", user_id="u1", include_expired=False)
    check("ask 显式 False → 强制关闭", seen.get('inc') is False)
finally:
    ms.search_facts = orig
print("\n全部通过")
