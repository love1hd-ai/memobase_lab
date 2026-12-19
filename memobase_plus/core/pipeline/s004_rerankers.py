# -*- coding: utf-8 -*-
"""管线 ④ 重排 Reranker —— 对融合打分后的候选精排（可选）。

检索管线的五个阶段：
  ① 召回 Retriever → ② 融合 Fuser → ③ 打分 Stage（有序）→ ④ 重排 Reranker → ⑤ 回写 Touch

由环境变量 MEM_RERANKER 控制：
  不设置或为空    关闭重排（默认），rerank() 原样返回候选
  cross-encoder   用 bge-reranker 本地模型重排，精度更高，但每个候选都要跑一次前向，模型约 2GB
  写成其他值      按关闭处理，并在第一次调用时提示一次

cross-encoder 依赖缺失或加载失败时，rerank() 原样返回候选。重排是增强，不阻断检索。

cross-encoder 和向量检索的区别：向量检索里 query 和记忆各自编码、互不相见；
cross-encoder 把「query + 候选记忆」拼在一起送进同一个模型，直接输出相关分，
能捕捉词序、否定、数字这类细粒度信号。

依赖（二选一，代码会自动检测；优先 bge 官方库）：
  pip install FlagEmbedding           # bge 官方，推荐
  pip install sentence-transformers   # 通用库，作为回退

用法：
  from pipeline.s004_rerankers import rerank, CrossEncoderReranker
  rerank(question, candidates)                        # 按 MEM_RERANKER 分派
  CrossEncoderReranker().rerank(question, candidates)
"""
import math
import os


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
        """按相关分降序重排，返回重排后的候选列表，最多 top_n 条。"""
        if not candidates or len(candidates) == 1:
            return candidates
        scores = self.score(question, candidates)
        order = sorted(range(len(candidates)), key=lambda i: -scores[i])
        ranked = [candidates[i] for i in order]
        return ranked[:top_n] if top_n else ranked


RERANK_TOPK = 5               # 重排后保留的候选条数上限
RERANKER_BACKEND = os.environ.get("MEM_RERANKER", "").strip().lower()   # 留空 = 关闭 | cross-encoder


def rerank(question, candidates, top_n=RERANK_TOPK):
    """reranker 统一入口：按 MEM_RERANKER 决定是否用 cross-encoder 重排。

    MEM_RERANKER 留空（默认）或写成无法识别的值 -> 原样返回候选，重排关闭。
    MEM_RERANKER=cross-encoder -> CrossEncoderReranker（bge-reranker）；
    依赖缺失或加载失败时同样原样返回候选，并打印一次警告，保证查询不中断。
    """
    if not candidates or len(candidates) <= 1 or not RERANKER_BACKEND:
        return candidates
    if RERANKER_BACKEND != "cross-encoder":
        print(f"    [警告] MEM_RERANKER={RERANKER_BACKEND!r} 无法识别，重排已关闭（可用值：cross-encoder 或留空）")
        return candidates
    try:
        return CrossEncoderReranker().rerank(question, candidates, top_n=top_n)
    except Exception as e:
        print(f"    [警告] cross-encoder 不可用（{e}），本次不重排")
        return candidates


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
    print("当前 MEM_RERANKER = %r" % RERANKER_BACKEND)
    print("重排结果:", [c["object"] for c in rerank(q, cands)])
