# 工作区总览

一个「给 Agent 用的长期记忆系统」实验场。三个目录按时间顺序是：提示词素材 → 前身复刻 → 当前主线。

## 三个目录

| 目录 | 定位 | 状态 |
|---|---|---|
| [`memobase_prompts/`](memobase_prompts/) | 提示词素材。从 memobase 源码抽出的 9 个 prompt 模板（含中文定制版），覆盖画像抽取、合并、事件标注、上下文打包等 | 只读参考。代码里是 `from ..env import CONFIG` 这类原包内相对导入，依赖 `utils.py` / `profile_init_utils.py` 等未随附的模块，**不能独立运行** |
| [`memobase_demo/`](memobase_demo/) | 前身复刻版。三表三流水线骨架，SQLite 为主、另有 PG 版；文件扁平放在根目录 | **已冻结**，不再维护。未同步后续改造（fingerprint 拆分、retention 改名等） |
| [`memobase_plus/`](memobase_plus/) | 当前主线。重构后的版本，分层清晰，PG 为主，吸收 mem0 检索算法（多路召回 + 融合 + 多因子打分 + 可选重排 + 访问回写） | **活跃**，新功能和修复只写这里 |

## 演进关系

```
memobase_prompts/          提示词来源（只读素材）
       ↓
memobase_demo/             第一版复刻：三表三流水线，SQLite + PG 双实现
       ↓
memobase_plus/             当前主线：分层重构 + 检索管线 + PG 为主
```

## 快速开始

当前主线是 `memobase_plus/`：

```bash
cd memobase_plus
python3 demo.py        # 离线流程演示，无需 API key
python3 server.py      # FastAPI 服务
python3 eval.py        # 评测
```

PG 版命令行入口是 `python3 core/memory_pg.py`（容器 15432 端口，库 `memobase_demo`）。
完整说明见 [`memobase_plus/README.md`](memobase_plus/README.md)，组件文档在 `memobase_plus/md/`。

## 数据与后端

- 主线以 PG 为准；`memory_sqlite.py` 已废弃，仅供学习参考。`engine.py` / `server.py` / `eval.py` 目前仍走 SQLite，改功能前先确认用哪套后端。
- `output/` 是运行产物：数据库、日志、逐次改造前的备份。二进制数据库和备份目录不进 git，仅保留在工作区本地。
- 无 API key 时自动进入离线模式（规则抽取 + 关键词检索），流程照跑不报错。

## 版本管理

本仓库于 2026-12-20 初始化，**仅本地提交，没有配置远程**。改造前的代码快照另存在 `memobase_plus/output/backup_before_*/`。
