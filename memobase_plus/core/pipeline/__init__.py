"""检索管线：按阶段编号组织的可替换算法。

文件名前缀就是执行顺序：
  s001_retrievers.py  ① 召回 Retriever   bm25（向量路、实体路在数据层）
  s002_fusers.py      ② 融合 Fuser       rrf / sum / product
  s003_scorers.py     ③ 打分 Stage       recency、importance、type、frequency、utility、novelty、
                                       confidence、interference、retention
  s004_rerankers.py   ④ 重排 Reranker    cross-encoder（留空关闭）
  s005_touch.py       ⑤ 回写 Touch       touch_retention（touch_access 在数据层）

每个文件只依赖标准库和排在它前面的阶段，不依赖 memory.py，
所以可以单独导入、单独测试、按需组合。memory.py 会把这些名字再导出一次。

自检：在 core/ 目录下运行 python3 -m pipeline.s003_scorers（其他阶段同理）。
"""
