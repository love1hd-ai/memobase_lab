# -*- coding: utf-8 -*-
"""管线 ② 融合 Fuser —— 把多路召回的结果合成一个排序。

检索管线的五个阶段：
  ① 召回 Retriever → ② 融合 Fuser → ③ 打分 Stage（有序）→ ④ 重排 Reranker → ⑤ 回写 Touch

三种融合方式（三选一，PostgreSQL 版由 MEM_FUSION=rrf|sum|product 切换）：
  rrf(k)       只看各路排名，1/(k+rank) 相加。跨路天然可比，不依赖绝对分。
  sum(w)       保留各路绝对分，加权相加。更贴近 mem0 的 w·relevance 思路。
  product(w)   保留各路绝对分，按权重为指数相乘（几何加权）。弱的一路会拖住整体，
               单独一路分数高不会把结果拉上去。

用法：
  from pipeline.s002_fusers import rrf_fuse, sum_fuse, product_fuse
"""
import math
import os

RRF_K = 60                   # RRF 平滑常数（Cormack 2009 推荐值）
RRF_WEIGHTS = (1.0, 1.0, 1.0)  # (关键词路, 向量路, 实体路) 融合权重


def rrf_fuse(*ranked_lists, k=RRF_K, weights=None):
    """多路排名融合（Reciprocal Rank Fusion）。

    ranked_lists：每路是一个「按相关度从高到低」排好的 id 列表。
    只依赖排名不依赖绝对分数，因此余弦相似度和关键词命中数可以直接融合。
    返回 [(id, rrf_score)] 按分数降序。
    """
    weights = weights or RRF_WEIGHTS
    scores = {}
    for w, lst in zip(weights, ranked_lists):
        for rank, fid in enumerate(lst, 1):
            scores[fid] = scores.get(fid, 0.0) + w / (k + rank)
    return sorted(scores.items(), key=lambda x: -x[1])



SUM_WEIGHTS = (1.0, 1.0, 1.0)   # sum 模式默认权重：(关键词 BM25, 向量余弦, 实体命中)

def sum_fuse(kw_scored, vec_scored, ent_rank, weights=None):
    """加权和融合（可选替代 RRF）：保留各路绝对分，加性融合，更平滑、可解释。

    与 RRF 的区别：RRF 只看排名（1/(k+rank)），跨路天然可比但丢绝对分；
    加权和保留「绝对相关度」，更贴近 mem0 的 score = w·relevance 思路。

    - kw_scored: [(id, bm25_score)]，BM25 分用 1 - e^{-s} 饱和到 [0,1)
    - vec_scored: [(id, cosine_sim)]，已是 [0,1]
    - ent_rank:   [id]，实体命中按 1.0 计
    返回 [(id, score)] 按分数降序。
    """
    weights = weights or SUM_WEIGHTS
    w_kw, w_vec, w_ent = weights
    scores = {}
    for fid, s in kw_scored:
        scores[fid] = scores.get(fid, 0.0) + w_kw * (1 - math.exp(-s))
    for fid, sim in vec_scored:
        scores[fid] = scores.get(fid, 0.0) + w_vec * sim
    for fid in ent_rank:
        scores[fid] = scores.get(fid, 0.0) + w_ent * 1.0
    return sorted(scores.items(), key=lambda x: -x[1])


PRODUCT_WEIGHTS = (1.0, 1.0, 1.0)   # product 模式默认权重：(关键词 BM25, 向量余弦, 实体命中)
# 某一路没有召回这条记忆时，这一路的分数按 miss 计（可用环境变量 MEM_PRODUCT_MISS 覆盖）。
# 相乘时任何一路为 0 都会让总分变成 0，所以必须留底；默认 0.3 与向量召回的相似度阈值相同，
# 含义是「没被这一路召回」最多只算勉强过线的相关度。调低会更强地惩罚只有一路命中的记忆。
PRODUCT_MISS = float(os.environ.get("MEM_PRODUCT_MISS", "0.3"))


def product_fuse(kw_scored, vec_scored, ent_rank, weights=None, miss=None):
    """乘积融合（几何加权，可选替代 RRF）：保留各路绝对分，按权重为指数相乘。

    score = s_kw^w_kw × s_vec^w_vec × s_ent^w_ent，权重默认都是 1，即直接相乘。
    与 sum 的区别：sum 各路互相补偿，一路高分能补另一路低分；product 不可补偿，
    任何一路分数低，总分都被拉低，所以单独一路突出不会让记忆排到前面。

    每一路的分数下限是 miss：没有被某一路召回，或该路分数低于 miss 时，这一路按 miss 计，
    避免总分直接归零。实体路命中按 1.0 计。

    - kw_scored: [(id, bm25_score)]，BM25 分用 1 - e^{-s} 饱和到 [0,1)
    - vec_scored: [(id, cosine_sim)]，已是 [0,1]
    - ent_rank:   [id]，实体命中按 1.0 计
    返回 [(id, score)] 按分数降序。
    """
    weights = weights or PRODUCT_WEIGHTS
    miss = PRODUCT_MISS if miss is None else miss
    paths = (
        ({fid: 1 - math.exp(-s) for fid, s in kw_scored}, weights[0]),
        ({fid: sim for fid, sim in vec_scored}, weights[1]),
        ({fid: 1.0 for fid in ent_rank}, weights[2]),
    )
    ids = set()
    for scored, _ in paths:
        ids.update(scored)
    scores = {}
    for fid in ids:
        total = 1.0
        for scored, w in paths:
            total *= max(scored.get(fid, 0.0), miss) ** w
        scores[fid] = total
    return sorted(scores.items(), key=lambda x: -x[1])


if __name__ == "__main__":
    # 自检：三种融合在同一组召回上的差别（查询「退货」，三条候选）
    kw = [("A", -math.log(0.1)), ("C", -math.log(0.3)), ("B", -math.log(0.7))]   # 饱和后 0.9 / 0.7 / 0.3
    vec = [("A", 0.85), ("C", 0.8), ("B", 0.3)]
    ent = ["B"]
    rank = lambda pairs: [fid for fid, _ in pairs]
    show = lambda pairs: [(fid, round(s, 4)) for fid, s in pairs]
    print("rrf:    ", show(rrf_fuse(rank(kw), rank(vec), ent)))
    print("sum:    ", show(sum_fuse(kw, vec, ent)))
    print("product:", show(product_fuse(kw, vec, ent)), "| miss =", PRODUCT_MISS)
