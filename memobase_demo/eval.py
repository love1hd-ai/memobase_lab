# -*- coding: utf-8 -*-
"""记忆质量评测：对 memory.db 跑 ground truth 打分。

三类检查（对应 eval_set.json）：
  1. 状态槽位（画像）：期望的 (topic, sub_topic) 是否存在且内容命中关键词 → 召回率
  2. 事实（事实库）：期望的 relation + 关键词是否被召回 → 召回率
  3. 问答：跑 ask()，看答案是否命中期望关键词 → 准确率

用法：
  python3 eval.py                 # 全量（含 LLM 问答）
  python3 eval.py --no-llm        # 只评状态/事实（离线，不调模型）
  python3 eval.py --db 其他.db    # 指定数据库
"""
import argparse
import json
from pathlib import Path

import memory_system as ms

HERE = Path(__file__).parent
EVAL_SET = HERE / "eval_set.json"
USER_ID = "u-chenxiao"


def check_state(db, expects):
    profiles = db.get_profiles(USER_ID)
    details = []
    hit = 0
    for e in expects:
        matched = any(
            p["topic"] == e["topic"] and p["sub_topic"] == e["sub_topic"]
            and any(c in p["content"] for c in e["contains"])
            for p in profiles
        )
        details.append({"slot": f'{e["topic"]}::{e["sub_topic"]}', "hit": matched})
        hit += matched
    recall = hit / len(expects) if expects else 0.0
    return recall, len(profiles), details


def check_fact(db, expects):
    facts = [dict(r) for r in db.conn.execute("SELECT * FROM event_chronicle WHERE user_id=?", (USER_ID,))]
    details = []
    hit = 0
    for e in expects:
        matched = any(
            f["relation"] == e["relation"] and any(c in f["content"] for c in e["contains"])
            for f in facts
        )
        details.append({"expect": f'{e["relation"]}:{e["contains"][0]}', "hit": matched})
        hit += matched
    recall = hit / len(expects) if expects else 0.0
    return recall, len(facts), details


def check_qa(db, llm, expects):
    details = []
    hit = 0
    for e in expects:
        ans = ms.ask(db, llm, USER_ID, e["question"], offline=False)
        ok = any(c in ans for c in e["contains"])
        details.append({"question": e["question"], "answer": ans, "hit": ok})
        hit += ok
    acc = hit / len(expects) if expects else 0.0
    return acc, details


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-llm", action="store_true", help="跳过问答，只评状态/事实")
    ap.add_argument("--db", default=str(ms.DB_PATH), help="数据库路径")
    args = ap.parse_args()

    es = json.loads(EVAL_SET.read_text(encoding="utf-8"))
    db = ms.MemoryDB(args.db, check_same_thread=False)

    n_state, n_fact, n_qa = len(es["state_expect"]), len(es["fact_expect"]), len(es["qa_expect"])
    print(f"评测集：状态 {n_state} 项 / 事实 {n_fact} 项 / 问答 {n_qa} 项\n")

    # 1 状态
    s_recall, total_slots, sd = check_state(db, es["state_expect"])
    s_hit = sum(d["hit"] for d in sd)
    print("[1] 画像状态槽位召回")
    for d in sd:
        print(f"    [{'命中' if d['hit'] else '未命中'}] {d['slot']}")
    print(f"    => {s_hit}/{n_state}，画像总槽位 {total_slots}\n")

    # 2 事实
    f_recall, total_facts, fd = check_fact(db, es["fact_expect"])
    f_hit = sum(d["hit"] for d in fd)
    print("[2] 事实库召回")
    for d in fd:
        print(f"    [{'命中' if d['hit'] else '未命中'}] {d['expect']}")
    print(f"    => {f_hit}/{n_fact}，事实总数 {total_facts}\n")

    # 3 问答
    qa_acc = None
    if args.no_llm:
        print("[3] 问答：跳过（--no-llm）")
    else:
        key, base, chat, embed = ms.load_env()
        if not key:
            print("[3] 问答：跳过（无模型密钥）")
        else:
            llm = ms.LLMClient(key, base, chat, embed)
            llm.temperature = 0.0   # 评测用确定性输出，避免随机性导致分数抖动
            qa_acc, qd = check_qa(db, llm, es["qa_expect"])
            q_hit = sum(d["hit"] for d in qd)
            print("[3] 问答准确率")
            for d in qd:
                print(f"    [{'命中' if d['hit'] else '未命中'}] {d['question']}")
                print(f"        → {d['answer'][:90]}")
            print(f"    => {q_hit}/{n_qa}\n")

    print("=" * 52)
    parts = [f"状态召回 {s_recall*100:.0f}%", f"事实召回 {f_recall*100:.0f}%"]
    if qa_acc is not None:
        parts.append(f"问答准确率 {qa_acc*100:.0f}%")
    print("总结：" + " | ".join(parts))


if __name__ == "__main__":
    main()
