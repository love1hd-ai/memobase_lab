# -*- coding: utf-8 -*-
"""Cross-Encoder 重排器（bge-reranker）—— 与 LLM listwise 二选一的可插拔实现。

为什么需要 cross-encoder（和现有向量检索的区别）：
  现有向量检索是「双塔 / bi-encoder」结构——query 和每条记忆各自被编码成一个
  向量，最后只靠两个向量的余弦"事后"比相似度。问题：query 和记忆在编码阶段
  互不相见，丢失了词序、否定、数字、专名等细粒度交互信号（例如"不要红色的"
  和"喜欢红色"向量可能很接近）。

  cross-encoder 则把「query + 候选记忆」拼成一段，一起送进同一个 transformer，
  直接输出一个相关分。它能捕捉到双塔看不到的细粒度匹配，精度显著更高。
  代价：每个候选都要跑一次完整前向，比双塔慢；模型约 2GB，需本地加载。

依赖（二选一，代码会自动检测；优先 bge 官方库 FlagEmbedding）：
  pip install FlagEmbedding           # bge 官方，推荐
  pip install sentence-transformers   # 通用库，作为回退

用法：
  from reranker import CrossEncoderReranker
  r = CrossEncoderReranker()                    # 默认 BAAI/bge-reranker-v2-m3，懒加载
  ranked = r.rerank(question, candidates)       # 返回按相关度降序的候选列表
  scores = r.score(question, candidates)        # 只看分数，不排序
"""
import math
import os

# 默认模型：bge-reranker-v2-m3 多语言（含中文）、开源效果最好的一档，~2.2GB
DEFAULT_MODEL = os.environ.get("MEM_RERANK_MODEL", "BAAI/bge-reranker-v2-m3")


def _fmt(c):
    """把一条 fact 拼成给 cross-encoder 看的文本（query 和 doc 都喂进同一模型）。"""
    if isinstance(c, dict):
        return (f"{c.get('happened_at', '')} {c.get('relation') or ''} "
                f"{c.get('object') or ''}：{c.get('content', '')}")
    return str(c)


class CrossEncoderReranker:
    """bge-reranker 封装：惰性加载 + 进程内单例 + 双后端兼容。

    惰性加载：模型 2GB，不能 import 就加载，第一次实际用时才加载一次。
    单例：多次 new 复用同一个已加载的模型，避免重复占显存/内存。
    """

    _instance = None

    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self, model_name=DEFAULT_MODEL, use_fp16=True):
        if getattr(self, "_model_name", None) is not None:
            return                      # 单例已初始化，跳过
        self._model_name = model_name
        self._use_fp16 = use_fp16
        self._model = None
        self._backend = None            # 'flag' | 'st'

    def _load(self):
        """真正加载模型。优先 FlagEmbedding，回退 sentence-transformers。"""
        if self._model is not None:
            return self._model
        try:
            from FlagEmbedding import FlagReranker
            self._model = FlagReranker(self._model_name, use_fp16=self._use_fp16)
            self._backend = "flag"
        except ImportError:
            try:
                from sentence_transformers import CrossEncoder
                self._model = CrossEncoder(self._model_name)
                self._backend = "st"
            except ImportError:
                raise RuntimeError(
                    "cross-encoder reranker 需要 FlagEmbedding 或 sentence-transformers，"
                    "请先 `pip install FlagEmbedding`")
        return self._model

    def score(self, question, candidates, normalize=True):
        """返回与 candidates 等长的相关分列表（越高越相关，normalize 时映射到 [0,1]）。

        核心：把每对 (question, candidate) 拼成一个输入，批量前向。
        """
        model = self._load()
        pairs = [[question, _fmt(c)] for c in candidates]
        if self._backend == "flag":
            # FlagReranker.compute_score 原生支持 normalize（内部做 sigmoid）
            return list(model.compute_score(pairs, normalize=normalize))
        # sentence-transformers：predict 返回原始 logit，手动 sigmoid 归一化
        scores = [float(s) for s in model.predict(pairs)]
        if normalize:
            scores = [1.0 / (1.0 + math.exp(-s)) for s in scores]
        return scores

    def rerank(self, question, candidates, top_n=None):
        """按相关分降序重排，返回重排后的候选列表（接口与 rerank_llm 一致）。"""
        if not candidates or len(candidates) == 1:
            return candidates
        scores = self.score(question, candidates)
        order = sorted(range(len(candidates)), key=lambda i: -scores[i])
        ranked = [candidates[i] for i in order]
        return ranked[:top_n] if top_n else ranked


if __name__ == "__main__":
    q = "用户买过哪些电子产品？"
    cands = [
        {"happened_at": "2026-11-01", "relation": "购买", "object": "腰部按摩仪",
         "content": "为妈妈购买腰部按摩仪"},
        {"happened_at": "2025-12-05", "relation": "购买", "object": "AirPods Pro",
         "content": "购买 AirPods Pro 降噪耳机"},
        {"happened_at": "2026-11-03", "relation": "购买", "object": "跑鞋",
         "content": "要求顺丰快递，适合夜跑的跑鞋"},
    ]
    r = CrossEncoderReranker()
    scores = r.score(q, cands)
    print("相关分（sigmoid 归一化后）：")
    for c, s in zip(cands, scores):
        print(f"  {s:.4f}  {c['happened_at']}  {c['object']}")
    print("\n重排后：")
    for c in r.rerank(q, cands):
        print(f"  {c['happened_at']}  {c['object']}")
