# 保持度因子 retention（pipeline/s003_scorers.py + s005_touch.py）—— 按 Ebbinghaus 遗忘曲线衰减 + STM/LTM 双生命周期

## 定位：可选组件，默认关闭

保持度的代码在检索管线里分两处：排序因子 `retention_boost` 在 `pipeline/s003_scorers.py`，访问后的写回（`touch_retention`）在 `pipeline/s005_touch.py`。它是一个**可插拔组件**，通过环境变量开关：

```bash
MEM_RETENTION=on  python3 memory_sqlite.py --ask "..."   # 开启
MEM_RETENTION=off python3 memory_sqlite.py --ask "..."   # 关闭（默认）
```

- **关闭（默认）**：本组件不参与任何检索/写入，行为与之前完全一致，零影响。
- **开启**：多出一个「访问反馈 + 生命周期」的排序维度。

## 命名约定

全项目统一叫 **retention（保持度）**，不再使用 forgetting / strength 两种叫法：开关 `MEM_RETENTION`、常量 `RETENTION_ENABLED`、因子 `retention_boost`、留底 `RETENTION_FLOOR`、写回 `touch_retention`。

保持度是 0~1 的数，**越大越好**：1.0 表示完全记得，越接近 0 表示越接近忘掉。它随时间按遗忘曲线衰减，被采用进答案时回升。

## 为什么是独立组件，而不是 recency 的加强版

| | recency（已有） | retention（本组件） |
|---|---|---|
| 依赖 | `happened_at`（不可变历史） | 访问历史（可变状态） |
| 性质 | 纯函数，查询时现算 | 有状态，必须落库 |
| 表达 | 「这件事多久前发生」 | 「这条记忆多常用 / 多该被记住」 |
| 生命周期 | 无 | STM（快衰减）→ LTM（慢衰减） |

recency 不用落库，因为它背后没有状态；retention 有状态（访问次数、上次访问时间），必须有个地方存。这正是「落库时加字段」的正当理由——加的是一份**状态**，不是一份冗余计算。

## 核心机制：惰性衰减（无定时任务）

**不在写入时算衰减，也不跑 cron 扫表**。衰减在「读时」用 `last_decayed_at` 到 `now` 的经过天数现场结算，永不 stale：

```python
current_retention = base_retention * e^(-lambda * days)      # days = now - last_decayed_at
lambda = ln2 / half_life                                    # 半衰期衰减常数
```

### 访问恢复（对抗衰减）

被采用进答案的记忆 touch 时「结算衰减 → 向 1.0 恢复一半 → 写回」：

```python
s = current_retention(...)         # 先结算
s = s + (1 - s) * 0.5             # 向 1.0 恢复一半（越旧恢复越多，边际递减）
access_count += 1
```

不是固定 `+0.1`，因为初始就是 1.0 加不动；「恢复一半」让衰减到 0.3 的旧记忆访问一次回到 0.65，语义上「被证实有用」。

### STM/LTM 升级（单调，不降级）

```python
if access_count >= 3 and s > 0.7:  tier = "LTM"     # 慢衰减
else:                              tier = "STM"     # 快衰减
```

| 参数 | 值 | 说明 |
|---|---|---|
| STM 半衰期 | 30 天 | 一个月不访问掉一半 |
| LTM 半衰期 | 365 天 | 一年掉一半，接近不衰减 |
| 升级 access 阈值 | ≥ 3 | 3 次证明「常用」，防偶然 |
| 升级保持度阈值 | > 0.7 | 结算后判定 |
| 恢复比例 | 0.5 | 向 1.0 恢复一半 |
| 排序留底 floor | 0.5 | 保持度 0 → 0.5，永不归零 |
| 每次 touch 上限 | 3 条 | 防止 RRF 各路召回污染计数 |

## 表结构（event_chronicle 加 4 列）

```sql
base_retention    REAL    DEFAULT 1.0     -- 上次结算后的保持度
last_decayed_at  TEXT                    -- 上次结算时间（首次 touch 前为 NULL，用 happened_at 兜底）
access_count     INTEGER DEFAULT 0       -- 被访问次数
tier             TEXT    DEFAULT 'STM'   -- STM / LTM（落库，为了支持「单调不降级」）
```

- 老库自动迁移（SQLite `PRAGMA+ALTER`，pg `ADD COLUMN IF NOT EXISTS`）。
- 2026-12-11 列改名：`base_strength` → `base_retention`（PG 已执行 `ALTER TABLE event_chronicle RENAME COLUMN`；SQLite 老库打开时自动改名）。
- `tier` 必须落库：否则「已升 LTM 的记忆」在久未访问、STM 口径结算掉到 0.7 以下时会掉回 STM，违背「不降级」约定。

## 接入点

```python
# 1) 检索排序（search_facts）：第四因子，now=None（带时间意图）时跳过
if RETENTION_ENABLED and now is not None:
    s = rrf * recency * importance * retention_boost(f, now)

# 2) 访问反馈（ask 返回前）：只 touch 进答案的 top-3，且 now 有值才触发
if RETENTION_ENABLED and not offline and now and facts:
    for f in facts[:TOUCH_TOPK]:
        base, last, acc, tier = touch_retention(f, now)
        db.touch_fact(user_id, f["id"], base, last, acc, tier)

# 3) CLI：MEM_RETENTION=on 时 --list-facts 显示 [ret/tier/访问N]
```

## 时钟约定（重要）

touch 用的 `now` 与检索/recency 保持一致，都是 `MAX(happened_at)`（记忆世界的「当前时刻」），**不是墙钟**。否则会出现「touch 把 last_decayed_at 写到 12 月，下次检索用 10 月结算导致天数倒退、记忆永不衰减」的 bug。真实部署时，把 `ask` 里的 `now` 换成 `datetime.now()` 即可（一行）。

## 验证结果（2026-12-10）

- 关闭：`RETENTION_ENABLED=False`，默认值 `1.0/NULL/0/STM`，检索/写入行为不变 ✅
- 开启（SQLite）：3 次 touch `ret 0.654→0.827→0.913`，第 3 次 `tier=LTM`（升级）✅
- 开启（pgsql 真实库）：真实 ask「买过什么耳机」答出 AirPods，`--list-facts` 显示被 touch 的 3 条保持度/access 变化 ✅
- pgvector `search_facts_vector` 显式 SELECT 已补 4 列，避免向量路召回的事实缺字段

## 边界与 trade-off

1. **「一年前买的东西」会被压到 floor 0.5**：STM 30 天半衰期下，330 天前且只访问 1 次的保持度几乎衰减殆尽，靠 floor 0.5 保底不被彻底压没（实测 AirPods 那条 `ret=0.50`）。这是保持度的**预期行为**——「旧且不常用」的记忆下沉，但 floor 保证它仍可召回、只是排名靠后。若觉得压太狠，调大 `STM_HALF_LIFE_DAYS` 或调高 `RETENTION_FLOOR`。
2. **与 recency 有重叠**：两者都在表达「旧的记忆降权」。组件默认关闭，二者不强制叠加；开启后 recency（[0.909,1]，极温和）与 retention（[0.5,1]，较强）职责有区分——recency 管「发生时间」，retention 管「访问活跃度」。想只留一个，关闭本组件即可。
3. **touch 粒度**：当前「进答案的 top-3」才算访问，不是「召回即访问」，避免 RRF 各路把无关记忆的访问次数也刷上去。
