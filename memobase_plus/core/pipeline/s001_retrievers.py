# -*- coding: utf-8 -*-
"""管线 ① 召回 Retriever —— 关键词路（BM25）。

检索管线的五个阶段：
  ① 召回 Retriever → ② 融合 Fuser → ③ 打分 Stage（有序）→ ④ 重排 Reranker → ⑤ 回写 Touch

三路召回里，向量路（vector）和实体路（entity）与存储耦合，分别在
memory_sqlite.py / memory_pg.py 的数据层实现；本文件只放与存储无关的纯函数。
要再加一路召回，就在这里加函数，产出「[(id, 分数)]」或「[id]」交给融合阶段。

用法：
  from pipeline.s001_retrievers import bm25_search, tokenize
"""
import math
import re

# BM25 关键词检索（替代 LIKE 计数：IDF 加权 + 轻量分词）
BM25_K1 = 1.5                # term 频率饱和参数（越大 tf 影响越大）
BM25_B = 0.75                # 文档长度归一化参数（1=完全归一，0=不归一）
BM25_TOPK = 20               # keyword 路返回条数上限（进 RRF 的候选）


_TOKEN_RE = re.compile(r"[A-Za-z0-9]+|[\u4e00-\u9fff]+")


def tokenize(text):
    """中英混合轻量分词（免词典，不依赖 jieba）。

    - 英文/数字连续串：整体保留一个 term（lowercase）——覆盖型号/订单号如
      ``AirPods Pro``、``SF1310765``、``202610224389``。
    - 中文连续串：切成相邻双字 bigram（如「儿童积木」→ 儿童/童积/积木），
      与查询侧同规则，专有名词即使未进词表也能命中。
    """
    if not text:
        return []
    tokens = []
    for seg in _TOKEN_RE.findall(text.lower()):
        if seg[0].isascii():
            tokens.append(seg)
        elif len(seg) == 1:
            tokens.append(seg)
        else:
            tokens.extend(seg[i:i + 2] for i in range(len(seg) - 1))
    return tokens


def bm25_search(docs, query_text, k1=BM25_K1, b=BM25_B, topk=BM25_TOPK):
    """BM25 关键词检索，替代 LIKE 命中计数。

    docs：list[dict]，每篇需含 id/relation/object/content。
    query_text：查询文本（question 与 keywords 拼接）。
    IDF 用 Robertson-Sparck Jones 平滑；返回 [(id, score)] 按分数降序，
    仅保留 score > 0 的文档。
    """
    if not docs or not query_text:
        return []
    doc_terms, df, doc_len = {}, {}, {}
    for d in docs:
        fid = d["id"]
        text = " ".join(x for x in (d.get("relation"), d.get("object"), d.get("content")) if x)
        terms = tokenize(text)
        doc_terms[fid] = terms
        doc_len[fid] = len(terms)
        for t in set(terms):
            df[t] = df.get(t, 0) + 1
    n = len(docs)
    avgdl = sum(doc_len.values()) / max(1, n)
    qterms = set(tokenize(query_text))
    scores = {}
    for fid, terms in doc_terms.items():
        tf = {}
        for t in terms:
            tf[t] = tf.get(t, 0) + 1
        dl = doc_len[fid]
        s = 0.0
        for t in qterms:
            if t not in tf or t not in df:
                continue
            idf = math.log(1 + (n - df[t] + 0.5) / (df[t] + 0.5))
            s += idf * tf[t] * (k1 + 1) / (tf[t] + k1 * (1 - b + b * dl / avgdl))
        if s > 0:
            scores[fid] = s
    return sorted(scores.items(), key=lambda x: -x[1])[:topk]
