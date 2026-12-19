# -*- coding: utf-8 -*-
"""完整记忆系统 —— 在 Memobase 基础上补全「三张表 + 三条流水线」

三条流水线：
  写入（在线 · 事件驱动）：对话 -> flush -> 摘要 -> 分流(状态/事实/流水) -> 三张表
  压缩（离线 · 时间驱动）：分桶上卷（热层原文 -> 周摘要 -> 月摘要 -> 年摘要）
  查询（在线）：意图路由 -> 命中对应表 -> LLM 归纳

三张表：
  profiles         画像（状态，UPDATE 覆盖）
  event_chronicle  事实库（事实，APPEND 永久 + 向量检索）
  events           事件（流水，分桶上卷）

用法：
  python3 memory_system.py --limit 100          跑完整流程
  python3 memory_system.py --limit 20           小规模快速验证
  python3 memory_system.py --ask "用户住哪"      只做查询（需先跑过写入）
  python3 memory_system.py --no-llm             离线模式（规则模拟，只验流程）

密钥/模型读取环境变量（与 run_demo.py 一致）：
  OPENAI_API_KEY / OPENAI_API_BASE / OPENAI_API_MODEL（chat，默认 glm-4-flash）
  OPEAN_API_EMBED_MODEL（embedding，默认 text-embedding-3-small）
"""
import argparse
import hashlib
import json
import math
import os
import re
import queue
import sqlite3
import struct
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path

# 遗忘曲线组件（可选，MEM_FORGETTING=on 启用）。缺模块时降级为关闭，主系统不依赖它。
try:
    from forgetting import (ENABLED as FORGETTING_ENABLED, strength_boost,
                            touch_memory, TOUCH_TOPK)
except ImportError:
    FORGETTING_ENABLED = False
    strength_boost = touch_memory = None
    TOUCH_TOPK = 3

HERE = Path(__file__).parent
DB_PATH = HERE / "output" / "memory.db"
CHATS_PATH = HERE / "data" / "chats.jsonl"

MAX_BUFFER_TOKENS = 1024     # 缓冲区 token 阈值
EMBED_DIM = 1536             # text-embedding-3-small
SIM_THRESHOLD = float(os.environ.get("MEM_SIM_THRESHOLD", "0.3"))   # 向量召回相似度阈值（可环境变量覆盖）
SIM_TOPK = 8                 # 向量召回条数
DEDUP_THRESHOLD = 0.9        # 事实写入去重阈值：新事实与已有事实相似度超过此值则跳过（规则层，不调 LLM）
# LLM ADD/UPDATE/DELETE/NOOP 决策：默认开启，只在「疑似冲突」相似度区间才调 LLM
LLM_DECISION_ENABLED = os.environ.get("MEM_LLM_DECISION", "on").strip().lower() not in ("off", "0", "false")
CONFLICT_THRESHOLD = 0.65    # 相似度 >= 此值且 < DEDUP_THRESHOLD 视为疑似冲突，交给 LLM 决策
DECISION_TOPK = 3            # 冲突时送给 LLM 看的相似旧记忆条数
try:
    CONFLICT_THRESHOLD = float(os.environ.get("MEM_CONFLICT_THRESHOLD", CONFLICT_THRESHOLD))
    DECISION_TOPK = int(os.environ.get("MEM_DECISION_TOPK", DECISION_TOPK))
except ValueError:
    pass
DECISION_CHOICES = ("ADD", "UPDATE", "DELETE", "NOOP")

# agent 事实一等公民：助手消息里的确认/推荐/告知同样参与抽取（旧版只读 user）。
AGENT_FACT_ON = os.environ.get("MEM_AGENT_FACT", "on").strip().lower() not in ("off", "0", "false")

# 滚动摘要上下文：抽取时把「历史摘要」注入 prompt，flush 后后台增量更新摘要表。
# mem0 当前主链路其实只显式传 last_k_messages，摘要是模板保留项；这里做成默认开、可关。
SUMMARY_CONTEXT_ON = os.environ.get("MEM_SUMMARY_CONTEXT", "on").strip().lower() not in ("off", "0", "false")
SUMMARY_MAX_CHARS = int(os.environ.get("MEM_SUMMARY_MAX_CHARS", "1200"))  # 摘要长度上限，防膨胀

# Frequency / Utility（mem0 另两维评分，作为乘法 boost；默认开启，可单独关闭）
FREQUENCY_ON = os.environ.get("MEM_FREQUENCY", "on").strip().lower() not in ("off", "0", "false")
UTILITY_ON = os.environ.get("MEM_UTILITY", "on").strip().lower() not in ("off", "0", "false")
FREQUENCY_WEIGHT = 0.15       # mem0 权重：访问次数 log 归一、封顶 100
FREQUENCY_CAP = 100
UTILITY_WEIGHT = 0.2          # mem0 权重：距上次访问衰减 + 与 query 的相关性
UTILITY_HALF_LIFE_DAYS = 7    # utility 的时间半衰期（上次访问距今）
try:
    FREQUENCY_WEIGHT = float(os.environ.get("MEM_FREQUENCY_WEIGHT", FREQUENCY_WEIGHT))
    UTILITY_WEIGHT = float(os.environ.get("MEM_UTILITY_WEIGHT", UTILITY_WEIGHT))
    FREQUENCY_CAP = int(os.environ.get("MEM_FREQUENCY_CAP", FREQUENCY_CAP))
    UTILITY_HALF_LIFE_DAYS = int(os.environ.get("MEM_UTILITY_HALF_LIFE_DAYS", UTILITY_HALF_LIFE_DAYS))
except ValueError:
    pass
# Novelty / Confidence / Interference（opencode-mem0 剩余三维评分，乘法 boost，默认开）
NOVELTY_ON = os.environ.get("MEM_NOVELTY", "on").strip().lower() not in ("off", "0", "false")
CONFIDENCE_ON = os.environ.get("MEM_CONFIDENCE", "on").strip().lower() not in ("off", "0", "false")
INTERFERENCE_ON = os.environ.get("MEM_INTERFERENCE", "on").strip().lower() not in ("off", "0", "false")
NOVELTY_WEIGHT = 0.1          # 与同上下文其他记忆相似度取反，奖励独特信息
CONFIDENCE_WEIGHT = 0.1       # 来源置信度：manual > decision > llm > rule
INTERFERENCE_WEIGHT = 0.1     # 矛盾/否定词的惩罚力度（负向）
CONFIDENCE_BY_SRC = {"manual": 1.0, "decision": 0.9, "llm": 0.8, "rule": 0.5}
CONTRADICTION_RE = re.compile(
    r"不再|不是了|改成|改为|换成了|取消了|已取消|已退|撤销|作废|失效|搬离|离职|不买了|不想要了")
try:
    NOVELTY_WEIGHT = float(os.environ.get("MEM_NOVELTY_WEIGHT", NOVELTY_WEIGHT))
    CONFIDENCE_WEIGHT = float(os.environ.get("MEM_CONFIDENCE_WEIGHT", CONFIDENCE_WEIGHT))
    INTERFERENCE_WEIGHT = float(os.environ.get("MEM_INTERFERENCE_WEIGHT", INTERFERENCE_WEIGHT))
except ValueError:
    pass
RRF_K = 60                   # RRF 平滑常数（Cormack 2009 推荐值）
RRF_WEIGHTS = (1.0, 1.0, 1.0)  # (关键词路, 向量路, 实体路) 融合权重
RECENCY_R = 0.1              # recency boost 强度（mem0 默认 0.1，越接近 0 越温和）
RECENCY_HALF_LIFE_DAYS = 90  # recency 半衰期（天）
RERANK_TOPK = 5              # reranker 重排的候选条数上限
RERANKER_BACKEND = os.environ.get("MEM_RERANKER", "llm")   # llm | cross-encoder

# BM25 关键词检索（替代 LIKE 计数：IDF 加权 + 轻量分词）
BM25_K1 = 1.5                # term 频率饱和参数（越大 tf 影响越大）
BM25_B = 0.75                # 文档长度归一化参数（1=完全归一，0=不归一）
BM25_TOPK = 20               # keyword 路返回条数上限（进 RRF 的候选）

# importance boost（内容重要度加权，与 recency 正交）——三路来源：LLM / 规则 / 手动，均可空
IMPORTANCE_FLOOR = 0.5       # 留底映射下限：importance=0 -> 0.5，永不归零
IMPORTANCE_RULE_HIGH = 0.9   # 规则兜底：命中高危词的重要度
IMPORTANCE_RULE_LOW = 0.1    # 规则兜底：命中寒暄/闲聊词的重要度

SEP = "::"


# ---------------------------------------------------------------- 工具
def est_tokens(text):
    cjk = sum(1 for ch in text if ord(ch) > 0x2E7F)
    return cjk + len(re.findall(r"[A-Za-z0-9_]+", text))


def blob_text(session, include_agent=True):
    """把一段会话拼成带 role 标注的文本。

    include_agent=False 时只保留 user 消息（旧版行为，供 MEM_AGENT_FACT=off 回退）。
    assistant 消息带 alias 时形如「客服小贝(assistant): …」，便于抽取器区分来源。
    """
    lines = []
    for m in session["messages"]:
        role = m["role"]
        if role != "user" and not include_agent:
            continue
        name = f'{m["alias"]}({role})' if m.get("alias") else role
        lines.append(f'[{session["created_at"]}] {name}: {m["content"]}')
    return "\n".join(lines)


def flush_chat_text(sessions):
    """flush 用的对话文本：按开关决定是否纳入 assistant 消息。"""
    return "\n\n".join(blob_text(s, include_agent=AGENT_FACT_ON) for s in sessions)


def parse_date(s):
    return datetime.strptime(s, "%Y/%m/%d %H:%M")


def week_bucket(d):
    """该日期所在周的周一，作为周的桶 id。"""
    monday = d - timedelta(days=d.weekday())
    return monday.strftime("%Y-%m-%d")


def month_bucket(d):
    return d.strftime("%Y-%m")


def year_bucket(d):
    return d.strftime("%Y")


def pack_vec(v):
    return struct.pack(f"{len(v)}f", *v)


def unpack_vec(b):
    return list(struct.unpack(f"{len(b) // 4}f", b))


def cosine(a, b):
    dot = sum(x * y for x, y in zip(a, b))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(x * x for x in b))
    return dot / (na * nb) if na and nb else 0.0


def extract_json(text):
    """从模型输出里容错地提取 JSON（数组或对象）。"""
    text = text.strip()
    if text.startswith("```"):
        text = re.sub(r"^```[a-zA-Z]*\s*", "", text)
        text = re.sub(r"\s*```$", "", text)
    try:
        return json.loads(text)
    except Exception:
        pass
    for pat in (r"\[[\s\S]*\]", r"\{[\s\S]*\}"):
        m = re.search(pat, text)
        if m:
            try:
                return json.loads(m.group(0))
            except Exception:
                continue
    return None


def infer_relation(content):
    """模型没填 relation 时，用规则从内容里兜底推断关系类型。"""
    for kw, rel in [("退货", "退货"), ("退款", "退款"), ("换货", "换货"),
                    ("过敏", "过敏"), ("确诊", "确诊"), ("赠送", "赠送"),
                    ("买", "购买"), ("购", "购买"), ("下单", "购买")]:
        if kw in content:
            return rel
    return ""


def stable_id(prefix, *parts):
    """跨进程稳定的哈希 id（Python 内置 hash 对字符串每次进程随机化，不能用）。"""
    s = "|".join(str(p) for p in parts)
    return f"{prefix}-{hashlib.sha1(s.encode('utf-8')).hexdigest()[:12]}"


# 过程性内容关键词：命中即说明是「过程/流水」，不应作为事实沉淀
PROCESS_KEYWORDS = ("订单", "单号", "物流", "发货", "收货进度", "催", "催促",
                    "保修", "售后申请", "优惠券", "补差价", "补差", "登记补发",
                    "少发", "漏发", "退款进度", "查询", "在途", "派送")


def is_process_content(content):
    """保守判断：内容是否偏过程性（订单号/物流/保修等），用于把误归 fact 的条目降级为 flow。"""
    if not content:
        return False
    # 明确的购买/退货/换货/退款动作不算过程，保留为事实
    if re.search(r"买了|购买|下单成功|退货|退款|换货|确诊|过敏", content):
        return False
    return any(kw in content for kw in PROCESS_KEYWORDS)


# ---------------------------------------------------------------- importance（三路来源，均可空）
# 高危词：健康/支付/身份等「未来问答必须优先命中」的内容，规则兜底给高分
IMPORTANT_KEYWORDS = ("过敏", "确诊", "疾病", "慢性病", "病史", "用药", "药物", "疫苗",
                      "紧急", "急救", "手术", "住院", "事故", "发作",
                      "支付", "付款", "银行卡", "信用卡", "身份证", "护照", "密码", "账户")
# 低危词：寒暄/闲聊/一次性过程，规则兜底给低分
TRIVIAL_KEYWORDS = ("哈哈", "谢谢", "好的", "收到", "嗯嗯", "寒暄", "闲聊",
                    "吃了吗", "在吗", "天气", "早安", "晚安", "再见")


# ---------------------------------------------------------------- 实体（Graph Memory）
# 太泛化、不值得建实体的 object 值（建了会霸榜的「超级通用实体」）
ENTITY_STOPWORDS = ("商品", "产品", "订单", "东西", "用户", "本人", "我", "无", "服务", "货")


def infer_entity_type(relation):
    """从 relation 反推实体类型（省去额外 NER，替代 mem0 的 spaCy entity_type）。"""
    rel = relation or ""
    if any(k in rel for k in ("购买", "退货", "退款", "换货", "赠送")):
        return "PRODUCT"
    if any(k in rel for k in ("确诊", "过敏", "病史", "用药", "手术", "住院")):
        return "MEDICAL"
    if "搬家" in rel or "地址" in rel:
        return "LOCATION"
    return "GENERIC"


# ---------------------------------------------------------------- 记忆类型（mem0 的 type_weight）
# mem0 的三类记忆与权重：semantic 0.6 / episodic 0.3 / procedural 0.1。
MEM_TYPE_CHOICES = ("semantic", "episodic", "procedural")
MEM_TYPE_WEIGHTS = {"semantic": 0.6, "episodic": 0.3, "procedural": 0.1}
# MEM_TYPE_WEIGHT=off 关闭该因子；MEM_TYPE_WEIGHTS="0.6,0.3,0.1" 覆盖三类权重（顺序同上）
MEM_TYPE_WEIGHT_ON = os.environ.get("MEM_TYPE_WEIGHT", "on").strip().lower() not in ("off", "0", "false")
_mem_type_override = os.environ.get("MEM_TYPE_WEIGHTS", "")
if _mem_type_override:
    try:
        _ws = [float(x) for x in _mem_type_override.split(",")]
        if len(_ws) == 3 and all(0.0 <= w <= 1.0 for w in _ws):
            MEM_TYPE_WEIGHTS = dict(zip(MEM_TYPE_CHOICES, _ws))
    except ValueError:
        pass  # 非法配置忽略，沿用默认权重

# 程序性记忆：教程/步骤/操作方法（how-to）——权重最低
PROCEDURAL_RE = re.compile(
    r"步骤|教程|如何|怎么用|怎么做|怎么设置|怎么安装|用法|做法|操作流程|使用说明|说明书|配方|制作方法|安装方法|设置方法")
# 情景记忆：一次性经历（购买/退换货/确诊/搬家等），带 happened_at 时间戳
EPISODIC_RE = re.compile(
    r"买了|购买了|下单|退货|退款|换货|确诊|去了|参加过|参加了|搬到|搬家|收到了|赠送给")
EPISODIC_RELATIONS = ("购买", "退货", "退款", "换货", "赠送", "确诊", "搬家", "参加")


def infer_mem_type(relation, content, happened_at=None):
    """把 memobase 的 state/fact/flow 事实映射到 mem0 的三类记忆（规则推断，零额外调用）。

    - procedural：教程/步骤/操作方法 → 权重 0.1
    - episodic  ：带时间的一次性经历（购买/退货/确诊/搬家…）→ 0.3
    - semantic  ：其余稳定知识/偏好/身份，默认值 → 0.6
    画像（state）不进 event_chronicle，天然属于语义记忆，不参与此打分。
    """
    text = f"{relation or ''} {content or ''}"
    if PROCEDURAL_RE.search(text):
        return "procedural"
    if any(k in (relation or "") for k in EPISODIC_RELATIONS) or EPISODIC_RE.search(text):
        return "episodic"
    return "semantic"


def type_boost(mem_type, weights=None):
    """mem0 的 type_weight 打分因子：semantic 0.6 / episodic 0.3 / procedural 0.1。

    老库 NULL / 未知类型，或 MEM_TYPE_WEIGHT=off 时返回 1.0（不改变排序）。
    """
    if not MEM_TYPE_WEIGHT_ON:
        return 1.0
    w = (weights or MEM_TYPE_WEIGHTS).get(mem_type)
    return w if w is not None else 1.0


def rule_importance(content):
    """规则/启发式兜底打分（opencode-mem0 思路）：命中高危词 -> 高分，命中寒暄/闲聊 -> 低分。

    注意这是「兜底」，只在 LLM 没给分时启用；无命中返回 None（表示没有信号）。
    """
    if not content:
        return None
    if any(kw in content for kw in IMPORTANT_KEYWORDS):
        return IMPORTANCE_RULE_HIGH
    if any(kw in content for kw in TRIVIAL_KEYWORDS):
        return IMPORTANCE_RULE_LOW
    return None


# ---------------------------------------------------------------- 主题归一化
# 规范化主题分类法：解决模型自由命名导致的「同一信息落到不同主题」碎片化问题。
# 每个主题下是规范子主题名；NORM_RULES 提供「内容关键词 -> 规范槽位」的映射（优先级从上到下）。

TOPIC_TAXONOMY = {
    "基本信息": ["称呼", "性别", "年龄", "职业"],
    "联系方式": ["电话", "邮箱", "所在城市", "收货地址"],
    "健康状况": ["过敏", "疾病", "身体状况"],
    "家庭情况": ["家庭成员", "孩子", "宠物"],
    "工作与作息": ["通勤方式", "作息时间", "职业"],
    "消费偏好": ["品牌偏好", "颜色偏好", "尺码", "预算", "付款方式"],
    "兴趣爱好": ["运动", "电子产品", "家居", "影音"],
    "物流偏好": ["快递偏好", "配送时间"],
    "售后偏好": ["发票需求", "退换货偏好"],
    "购物记录": ["购买", "退货", "退款", "换货", "订单"],
}

# 内容关键词 → (规范主题, 规范子主题)。顺序即优先级，具体词放前面。
NORM_RULES = [
    (("电话", "手机号", "号码"), "联系方式", "电话"),
    (("邮箱", "email", "邮件"), "联系方式", "邮箱"),
    (("收货地址", "地址", "住址"), "联系方式", "收货地址"),
    (("搬到", "搬去", "搬家", "城市", "住", "搬"), "联系方式", "所在城市"),
    (("过敏"), "健康状况", "过敏"),
    (("尺码", "XL码", "L码", "M码", "S码", "码数"), "消费偏好", "尺码"),
    (("顺丰", "快递", "物流", "配送"), "物流偏好", "快递偏好"),
    (("发票", "开票"), "售后偏好", "发票需求"),
    (("退货"), "购物记录", "退货"),
    (("退款"), "购物记录", "退款"),
    (("换货"), "购物记录", "换货"),
    (("下单", "购买", "买了", "买到"), "购物记录", "购买"),
    (("宠物", "猫", "狗"), "家庭情况", "宠物"),
    (("女儿", "儿子", "孩子"), "家庭情况", "孩子"),
    (("通勤", "地铁", "公交", "上班"), "工作与作息", "通勤方式"),
    (("小米", "华为", "苹果", "品牌"), "消费偏好", "品牌偏好"),
    (("蓝色", "黑色", "白色", "红色", "颜色", "色系"), "消费偏好", "颜色偏好"),
    (("预算", "元以内", "价位"), "消费偏好", "预算"),
    (("跑步", "运动", "健身"), "兴趣爱好", "运动"),
    (("耳机", "平板", "手机", "电脑", "电子产品", "数码"), "兴趣爱好", "电子产品"),
    (("音质", "影音", "看剧", "音响"), "兴趣爱好", "影音"),
    (("家居", "家具", "床垫", "沙发"), "兴趣爱好", "家居"),
]


def normalize_slot(topic, sub_topic, content, ttype):
    """把模型输出的 (topic, sub_topic) 归一到规范分类法。

    优先级：内容关键词 > 模型主题/子主题的模糊匹配 > 保留模型原值（兜底）。
    fact 类额外用 relation 决定子主题。
    """
    content = content or ""
    # 1) 内容关键词最可靠，先命中先返回
    for kws, ct, cs in NORM_RULES:
        for kw in kws:
            if kw in content:
                return ct, cs
    # 2) 主题名模糊匹配：规范主题名是模型主题的子串/超串即归位
    if topic:
        for ct in TOPIC_TAXONOMY:
            if ct in topic or topic in ct:
                return ct, _match_subtopic(sub_topic, content, ct)
    # 3) 子主题名模糊匹配到某个规范子主题
    if sub_topic:
        for ct, subs in TOPIC_TAXONOMY.items():
            for cs in subs:
                if cs in sub_topic or sub_topic in cs:
                    return ct, cs
    # 4) 兜底：保留模型原值（去空格）
    return (topic or "其他").strip(), (sub_topic or "通用").strip()


def _match_subtopic(sub_topic, content, ct):
    """主题已确定时，尽量把子主题归到该主题下的规范名。"""
    subs = TOPIC_TAXONOMY.get(ct, [])
    if sub_topic:
        for cs in subs:
            if cs in sub_topic or sub_topic in cs:
                return cs
    # 用内容关键词兜底该主题内的子主题
    for cs in subs:
        if cs in (content or ""):
            return cs
    return subs[0] if subs else (sub_topic or "通用")


def taxonomy_text():
    """生成给分类模型看的规范主题词表。"""
    lines = []
    for ct, subs in TOPIC_TAXONOMY.items():
        lines.append(f"  {ct}：{'、'.join(subs)}")
    return "\n".join(lines)


# ---------------------------------------------------------------- LLM 客户端
class LLMClient:
    """OpenAI 兼容接口：chat（非流式）+ embedding。"""

    def __init__(self, api_key, base_url, chat_model, embed_model):
        self.api_key = api_key
        self.base_url = base_url.rstrip("/")
        self.chat_model = chat_model
        self.embed_model = embed_model
        self.temperature = 0.2   # 评测时可设为 0.0 保证确定性

    def chat(self, system, user, max_tokens=2048):
        body = {
            "model": self.chat_model,
            "messages": [{"role": "system", "content": system},
                         {"role": "user", "content": user}],
            "temperature": self.temperature,
            "max_tokens": max_tokens,
        }
        return self._post_retry("/chat/completions", body, 180, lambda d: d["choices"][0]["message"]["content"])

    def embed(self, texts):
        body = {"model": self.embed_model, "input": texts}
        def unpack(d):
            ordered = sorted(d["data"], key=lambda x: x["index"])
            return [x["embedding"] for x in ordered]
        return self._post_retry("/embeddings", body, 60, unpack)

    def _post_retry(self, path, body, timeout, extract, retries=3):
        """带指数退避重试的 POST，应对中转接口偶发超时。"""
        last = None
        for attempt in range(retries):
            try:
                req = urllib.request.Request(
                    self.base_url + path, data=json.dumps(body).encode("utf-8"),
                    headers={"Content-Type": "application/json",
                             "Authorization": f"Bearer {self.api_key}"})
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    data = json.loads(resp.read().decode("utf-8"))
                return extract(data)
            except Exception as e:
                last = e
                if attempt < retries - 1:
                    time.sleep(2 ** attempt)  # 1s, 2s, 4s
        raise last


# ---------------------------------------------------------------- 数据层
class MemoryDB:
    """三张表 + 向量存储（SQLite）。"""

    def __init__(self, path, check_same_thread=True, _skip_schema=False):
        self.path = path
        self.conn = sqlite3.connect(path, check_same_thread=check_same_thread)
        self.conn.row_factory = sqlite3.Row
        self._vec_cache = {}   # user_id -> {fact_id: vector}，避免重复 unpack
        if not _skip_schema:
            self._init_schema()

    def clone(self):
        """后台线程用的独立连接（SQLite 连接不能跨线程共享）。"""
        return MemoryDB(self.path, _skip_schema=True)

    def _init_schema(self):
        self.conn.executescript("""
        CREATE TABLE IF NOT EXISTS profiles (
            user_id TEXT NOT NULL, topic TEXT NOT NULL, sub_topic TEXT NOT NULL,
            content TEXT NOT NULL, updated_at TEXT NOT NULL,
            PRIMARY KEY (user_id, topic, sub_topic)
        );
        CREATE TABLE IF NOT EXISTS profile_history (
            user_id TEXT NOT NULL, topic TEXT NOT NULL, sub_topic TEXT NOT NULL,
            content TEXT NOT NULL, valid_from TEXT NOT NULL, valid_to TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_profile_history_user ON profile_history(user_id, topic, sub_topic);
        CREATE TABLE IF NOT EXISTS event_chronicle (
            user_id TEXT NOT NULL, fact_id TEXT NOT NULL PRIMARY KEY,
            subject TEXT, relation TEXT, object TEXT,
            happened_at TEXT NOT NULL, content TEXT NOT NULL,
            embedding BLOB, created_at TEXT NOT NULL,
            importance REAL, importance_src TEXT,
            base_strength REAL DEFAULT 1.0, last_decayed_at TEXT,
            access_count INTEGER DEFAULT 0, tier TEXT DEFAULT 'STM',
            mem_type TEXT, last_accessed TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_facts_user ON event_chronicle(user_id, happened_at);
        CREATE TABLE IF NOT EXISTS events (
            user_id TEXT NOT NULL, event_id TEXT NOT NULL PRIMARY KEY,
            layer TEXT NOT NULL, bucket_id TEXT NOT NULL, content TEXT NOT NULL,
            happened_at TEXT NOT NULL, summarized_at TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_events_layer ON events(user_id, layer, bucket_id);
        CREATE TABLE IF NOT EXISTS chronicle_entities (
            user_id TEXT NOT NULL, entity TEXT NOT NULL, entity_type TEXT,
            linked_fact_ids TEXT NOT NULL,
            PRIMARY KEY (user_id, entity)
        );
        CREATE TABLE IF NOT EXISTS rolling_summary (
            user_id TEXT NOT NULL PRIMARY KEY,
            summary TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS fact_conflicts (
            user_id TEXT NOT NULL, fact_a TEXT NOT NULL, fact_b TEXT NOT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY (user_id, fact_a, fact_b)
        );
        """)
        # 迁移：老库补 importance 两列（SQLite 不支持 ADD COLUMN IF NOT EXISTS，用 pragma 探测）
        cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(event_chronicle)")}
        if "importance" not in cols:
            self.conn.execute("ALTER TABLE event_chronicle ADD COLUMN importance REAL")
        if "importance_src" not in cols:
            self.conn.execute("ALTER TABLE event_chronicle ADD COLUMN importance_src TEXT")
        # 迁移：遗忘曲线组件 4 列（组件可选，关闭时这些列闲置，不影响）
        if "base_strength" not in cols:
            self.conn.execute("ALTER TABLE event_chronicle ADD COLUMN base_strength REAL DEFAULT 1.0")
        if "last_decayed_at" not in cols:
            self.conn.execute("ALTER TABLE event_chronicle ADD COLUMN last_decayed_at TEXT")
        if "access_count" not in cols:
            self.conn.execute("ALTER TABLE event_chronicle ADD COLUMN access_count INTEGER DEFAULT 0")
        if "tier" not in cols:
            self.conn.execute("ALTER TABLE event_chronicle ADD COLUMN tier TEXT DEFAULT 'STM'")
        # 迁移：记忆类型（老库为 NULL，查询时按规则兜底推断，可用 --backfill-mem-type 落库）
        if "mem_type" not in cols:
            self.conn.execute("ALTER TABLE event_chronicle ADD COLUMN mem_type TEXT")
        # 迁移：utility 用（距上次访问时间），老库为 NULL，打分时以 happened_at 兜底
        if "last_accessed" not in cols:
            self.conn.execute("ALTER TABLE event_chronicle ADD COLUMN last_accessed TEXT")
        self.conn.commit()

    # ---- 画像（状态，覆盖前先把旧值归档到 profile_history）
    def upsert_profile(self, user_id, topic, sub_topic, content, ts):
        row = self.conn.execute(
            "SELECT content, updated_at FROM profiles WHERE user_id=? AND topic=? AND sub_topic=?",
            (user_id, topic, sub_topic)).fetchone()
        if row and row["content"] != content:
            # 旧值存在且内容变了 -> 旧版本封口归档（valid_from=旧生效时间，valid_to=本次覆盖时间）
            self.conn.execute(
                "INSERT INTO profile_history(user_id,topic,sub_topic,content,valid_from,valid_to) VALUES(?,?,?,?,?,?)",
                (user_id, topic, sub_topic, row["content"], row["updated_at"] or ts, ts))
        self.conn.execute(
            "INSERT INTO profiles(user_id,topic,sub_topic,content,updated_at) VALUES(?,?,?,?,?) "
            "ON CONFLICT(user_id,topic,sub_topic) DO UPDATE SET content=excluded.content, updated_at=excluded.updated_at",
            (user_id, topic, sub_topic, content, ts))
        self.conn.commit()

    # ---- 事实（追加，幂等：相同 fact_id 自动跳过）
    def insert_fact(self, user_id, fact_id, subject, relation, obj, happened_at, content, vector, ts,
                    importance=None, importance_src=None, mem_type=None):
        if mem_type not in MEM_TYPE_CHOICES:
            mem_type = infer_mem_type(relation, content, happened_at)
        cur = self.conn.execute(
            "INSERT OR IGNORE INTO event_chronicle"
            "(user_id,fact_id,subject,relation,object,happened_at,content,embedding,created_at,importance,importance_src,mem_type) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (user_id, fact_id, subject, relation, obj, happened_at, content,
             pack_vec(vector) if vector else None, ts, importance, importance_src, mem_type))
        if cur.rowcount:
            # 真正新插入（非重复跳过）-> 顺手把 object 作为实体建反向索引
            self._upsert_entity(user_id, obj, relation, fact_id)
            if vector is not None:
                self._vec_cache.setdefault(user_id, {})[fact_id] = list(vector)
        self.conn.commit()
        return cur.rowcount  # 1=新插入，0=已存在被跳过

    # ---- 矛盾对（Interference 打分用）
    def add_conflict(self, user_id, fact_a, fact_b, now=datetime.now()):
        """登记一对互相矛盾的事实（无序，a<b 规范化避免重复）。"""
        a, b = sorted((fact_a, fact_b))
        self.conn.execute(
            "INSERT OR IGNORE INTO fact_conflicts(user_id,fact_a,fact_b,created_at) VALUES(?,?,?,?)",
            (user_id, a, b, now.strftime("%Y-%m-%d")))
        self.conn.commit()

    def get_conflict_ids(self, user_id):
        """返回参与任一矛盾对的 fact_id 集合。"""
        rows = self.conn.execute(
            "SELECT fact_a, fact_b FROM fact_conflicts WHERE user_id=?", (user_id,)).fetchall()
        return {r[0] for r in rows} | {r[1] for r in rows}

    def remove_conflicts_of(self, user_id, fact_id):
        """事实被删除/覆盖时清理相关矛盾对，避免残留干扰打分。"""
        self.conn.execute(
            "DELETE FROM fact_conflicts WHERE user_id=? AND (fact_a=? OR fact_b=?)",
            (user_id, fact_id, fact_id))
        self.conn.commit()

    def _upsert_entity(self, user_id, entity, relation, fact_id):
        """把 object 作为实体写进 chronicle_entities，linked_fact_ids 追加 fact_id（去重）。"""
        entity = (entity or "").strip()
        if not entity or len(entity) < 2 or entity in ENTITY_STOPWORDS:
            return
        row = self.conn.execute(
            "SELECT linked_fact_ids FROM chronicle_entities WHERE user_id=? AND entity=?",
            (user_id, entity)).fetchone()
        if row:
            ids = json.loads(row["linked_fact_ids"]) if row["linked_fact_ids"] else []
            if fact_id not in ids:
                ids.append(fact_id)
                self.conn.execute(
                    "UPDATE chronicle_entities SET linked_fact_ids=? WHERE user_id=? AND entity=?",
                    (json.dumps(ids, ensure_ascii=False), user_id, entity))
        else:
            self.conn.execute(
                "INSERT INTO chronicle_entities(user_id,entity,entity_type,linked_fact_ids) VALUES(?,?,?,?)",
                (user_id, entity, infer_entity_type(relation), json.dumps([fact_id], ensure_ascii=False)))

    def remove_fact_from_entities(self, user_id, fact_id):
        """从实体反向索引里摘掉某条事实（DELETE/UPDATE 前调用），清空后的实体行一并删除。"""
        rows = self.conn.execute(
            "SELECT entity, linked_fact_ids FROM chronicle_entities WHERE user_id=?", (user_id,)).fetchall()
        n = 0
        for r in rows:
            ids = json.loads(r["linked_fact_ids"]) if r["linked_fact_ids"] else []
            if fact_id not in ids:
                continue
            ids = [x for x in ids if x != fact_id]
            if ids:
                self.conn.execute(
                    "UPDATE chronicle_entities SET linked_fact_ids=? WHERE user_id=? AND entity=?",
                    (json.dumps(ids, ensure_ascii=False), user_id, r["entity"]))
            else:
                self.conn.execute(
                    "DELETE FROM chronicle_entities WHERE user_id=? AND entity=?", (user_id, r["entity"]))
            n += 1
        return n

    def update_fact(self, user_id, fact_id, subject, relation, obj, happened_at, content, vector,
                    importance=None, importance_src=None, mem_type=None):
        """LLM 决策 UPDATE：保留原 fact_id 改写事实，并同步实体索引 / 向量缓存。"""
        if mem_type not in MEM_TYPE_CHOICES:
            mem_type = infer_mem_type(relation, content, happened_at)
        self.remove_fact_from_entities(user_id, fact_id)
        cur = self.conn.execute(
            "UPDATE event_chronicle SET subject=?, relation=?, object=?, happened_at=?, content=?, "
            "embedding=?, importance=?, importance_src=?, mem_type=? WHERE fact_id=? AND user_id=?",
            (subject, relation, obj, happened_at, content,
             pack_vec(vector) if vector else None, importance, importance_src, mem_type, fact_id, user_id))
        if cur.rowcount:
            self._upsert_entity(user_id, obj, relation, fact_id)
            cache = self._vec_cache.setdefault(user_id, {})
            if vector is not None:
                cache[fact_id] = list(vector)
            else:
                cache.pop(fact_id, None)
        self.conn.commit()
        return cur.rowcount

    def delete_fact(self, user_id, fact_id):
        """LLM 决策 DELETE：删除事实并同步实体索引 / 向量缓存。"""
        self.remove_fact_from_entities(user_id, fact_id)
        cur = self.conn.execute(
            "DELETE FROM event_chronicle WHERE fact_id=? AND user_id=?", (fact_id, user_id))
        self._vec_cache.get(user_id, {}).pop(fact_id, None)
        self.conn.commit()
        return cur.rowcount

    def search_entities(self, user_id, keywords):
        """实体路召回：keywords 命中 entity 文本 -> 返回 {entity, entity_type, linked_fact_ids}。"""
        if not keywords:
            return []
        conds = " OR ".join(["entity LIKE ?"] * len(keywords))
        args = [f"%{k}%" for k in keywords]
        rows = self.conn.execute(
            f"SELECT * FROM chronicle_entities WHERE user_id=? AND ({conds})",
            [user_id] + args).fetchall()
        out = []
        for r in rows:
            out.append({"entity": r["entity"], "entity_type": r["entity_type"],
                        "linked_fact_ids": json.loads(r["linked_fact_ids"]) if r["linked_fact_ids"] else []})
        return out

    def backfill_entities(self, user_id):
        """存量回填：扫描 event_chronicle 按 object 分组，重建 chronicle_entities。"""
        rows = self.conn.execute(
            "SELECT object, relation, GROUP_CONCAT(fact_id) AS fids FROM event_chronicle "
            "WHERE user_id=? AND object IS NOT NULL AND object <> '' GROUP BY object, relation",
            (user_id,)).fetchall()
        n = 0
        for r in rows:
            entity = (r["object"] or "").strip()
            if not entity or len(entity) < 2 or entity in ENTITY_STOPWORDS:
                continue
            fids = [x for x in (r["fids"] or "").split(",") if x]
            self.conn.execute(
                "INSERT INTO chronicle_entities(user_id,entity,entity_type,linked_fact_ids) VALUES(?,?,?,?) "
                "ON CONFLICT(user_id,entity) DO UPDATE SET linked_fact_ids=excluded.linked_fact_ids",
                (user_id, entity, infer_entity_type(r["relation"]), json.dumps(fids, ensure_ascii=False)))
            n += 1
        self.conn.commit()
        return n

    def set_fact_importance(self, user_id, fact_id, importance, source="manual"):
        """手动标注某条事实的重要度（用户主动标记，source 记录来源）。"""
        self.conn.execute(
            "UPDATE event_chronicle SET importance=?, importance_src=? WHERE fact_id=? AND user_id=?",
            (importance, source, fact_id, user_id))
        self.conn.commit()

    def set_fact_mem_type(self, user_id, fact_id, mem_type):
        """手动指定某条事实的记忆类型（semantic/episodic/procedural）。"""
        if mem_type not in MEM_TYPE_CHOICES:
            return 0
        cur = self.conn.execute(
            "UPDATE event_chronicle SET mem_type=? WHERE fact_id=? AND user_id=?",
            (mem_type, fact_id, user_id))
        self.conn.commit()
        return cur.rowcount

    def backfill_mem_types(self, user_id):
        """存量回填：为 mem_type 为空的老事实按规则补类型，返回回填条数。"""
        rows = self.conn.execute(
            "SELECT fact_id, relation, content, happened_at FROM event_chronicle "
            "WHERE user_id=? AND (mem_type IS NULL OR mem_type='')", (user_id,)).fetchall()
        for r in rows:
            self.conn.execute(
                "UPDATE event_chronicle SET mem_type=? WHERE fact_id=?",
                (infer_mem_type(r["relation"], r["content"], r["happened_at"]), r["fact_id"]))
        self.conn.commit()
        return len(rows)

    def touch_fact(self, user_id, fact_id, base_strength, last_decayed_at, access_count, tier,
                   accessed_at=None):
        """遗忘曲线组件写回：访问结算后的强度/时间/次数/层级（可同时记 last_accessed）。"""
        sql = ("UPDATE event_chronicle SET base_strength=?, last_decayed_at=?, access_count=?, tier=?"
               + (", last_accessed=?" if accessed_at else "") + " WHERE fact_id=? AND user_id=?")
        args = (base_strength, last_decayed_at, access_count, tier)
        if accessed_at:
            args += (accessed_at,)
        self.conn.execute(sql, args + (fact_id, user_id))
        self.conn.commit()

    def touch_access(self, user_id, fact_id, accessed_at):
        """Frequency/Utility 访问回写：access_count +1、last_accessed=本次访问日。"""
        self.conn.execute(
            "UPDATE event_chronicle SET access_count=COALESCE(access_count,0)+1, last_accessed=? "
            "WHERE fact_id=? AND user_id=?", (accessed_at, fact_id, user_id))
        self.conn.commit()

    # ---- 事件（流水）
    def insert_event(self, user_id, event_id, layer, bucket_id, content, happened_at):
        self.conn.execute(
            "INSERT INTO events(user_id,event_id,layer,bucket_id,content,happened_at,summarized_at) "
            "VALUES(?,?,?,?,?,?,NULL)",
            (user_id, event_id, layer, bucket_id, content, happened_at))
        self.conn.commit()

    def replace_event(self, event_id, layer, bucket_id, content, summarized_at):
        """上卷：删除旧桶内的多条事件，写入一条摘要（新 event_id）。"""
        self.conn.execute(
            "INSERT INTO events(user_id,event_id,layer,bucket_id,content,happened_at,summarized_at) "
            "SELECT user_id,?,?,?,?,happened_at,? FROM events WHERE event_id=?",
            (event_id, layer, bucket_id, content, summarized_at, event_id))

    def delete_events(self, event_ids):
        for eid in event_ids:
            self.conn.execute("DELETE FROM events WHERE event_id=?", (eid,))
        self.conn.commit()

    # ---- 滚动摘要（每个用户一行，覆盖更新）
    def get_summary(self, user_id):
        row = self.conn.execute(
            "SELECT summary, updated_at FROM rolling_summary WHERE user_id=?", (user_id,)).fetchone()
        return dict(row) if row else None

    def save_summary(self, user_id, summary, ts):
        self.conn.execute(
            "INSERT INTO rolling_summary(user_id,summary,updated_at) VALUES(?,?,?) "
            "ON CONFLICT(user_id) DO UPDATE SET summary=excluded.summary, updated_at=excluded.updated_at",
            (user_id, summary, ts))
        self.conn.commit()

    # ---- 查询
    def get_profiles(self, user_id):
        return [dict(r) for r in self.conn.execute(
            "SELECT * FROM profiles WHERE user_id=? ORDER BY topic, sub_topic", (user_id,))]

    def get_profile_history(self, user_id):
        return [dict(r) for r in self.conn.execute(
            "SELECT user_id, topic, sub_topic, content, valid_from, valid_to "
            "FROM profile_history WHERE user_id=? ORDER BY topic, sub_topic, valid_from", (user_id,))]

    def get_events(self, user_id, layer=None):
        q = "SELECT * FROM events WHERE user_id=?"
        args = [user_id]
        if layer:
            q += " AND layer=?"
            args.append(layer)
        q += " ORDER BY happened_at"
        return [dict(r) for r in self.conn.execute(q, args)]

    def get_fact_vectors(self, user_id):
        """加载某用户全部事实的向量（带缓存，用于余弦检索）。"""
        if user_id in self._vec_cache:
            return self._vec_cache[user_id]
        rows = self.conn.execute(
            "SELECT fact_id, embedding FROM event_chronicle WHERE user_id=? AND embedding IS NOT NULL",
            (user_id,)).fetchall()
        vecs = {r["fact_id"]: unpack_vec(r["embedding"]) for r in rows}
        self._vec_cache[user_id] = vecs
        return vecs

    def search_facts_keyword(self, user_id, keywords):
        if not keywords:
            return []
        conds = " OR ".join(["(relation LIKE ? OR object LIKE ? OR content LIKE ?)"] * len(keywords))
        args = []
        for k in keywords:
            args += [f"%{k}%", f"%{k}%", f"%{k}%"]
        rows = self.conn.execute(
            f"SELECT * FROM event_chronicle WHERE user_id=? AND ({conds}) ORDER BY happened_at DESC",
            [user_id] + args).fetchall()
        return [dict(r) for r in rows]

    def get_fact_by_ids(self, ids):
        if not ids:
            return []
        q = f"SELECT * FROM event_chronicle WHERE fact_id IN ({','.join('?' * len(ids))})"
        return [dict(r) for r in self.conn.execute(q, ids)]

    def get_all_facts(self, user_id):
        """拉取某用户全量事实（BM25 需要全局 df 统计）。"""
        return [dict(r) for r in self.conn.execute(
            "SELECT * FROM event_chronicle WHERE user_id=?", (user_id,))]

    def stats(self, user_id):
        p = self.conn.execute("SELECT COUNT(*) c FROM profiles WHERE user_id=?", (user_id,)).fetchone()["c"]
        f = self.conn.execute("SELECT COUNT(*) c FROM event_chronicle WHERE user_id=?", (user_id,)).fetchone()["c"]
        e = self.conn.execute(
            "SELECT layer, COUNT(*) c FROM events WHERE user_id=? GROUP BY layer", (user_id,)).fetchall()
        return p, f, {r["layer"]: r["c"] for r in e}


# ---------------------------------------------------------------- Prompt
SUMMARY_SYSTEM = ("你是对话记忆的摘要器。把对话压缩成要点列表，每行一条，格式："
                  "- 要点内容[提及于 YYYY/MM/DD]。\n"
                  "要求：保留关于用户本人的信息（属性、偏好、做过的事）；把相对时间（昨天/上周）换算成具体日期；"
                  "保留关键的品牌/型号/订单号/金额等可追溯细节；去掉纯寒暄和客服话术。"
                  "对话里 user 和 assistant 的话都可读：assistant（客服/助手）说话里若出现关于用户的"
                  "确认、推荐、告知、核对结果（如「给您推荐的是 X 型号」「已为您预约周三」「您上次买的是 Y」），"
                  "这些是助手转述或确认的用户事实，要作为要点写出，并注明「助手告知/确认」以区分来源；"
                  "但助手的通用话术、模板回复、与用户无关的推销不算。只输出列表，不要任何解释。")

# 滚动摘要上下文：作为补充背景附在对话前面，帮助消解指代（「它」「上次那个」）。
SUMMARY_CONTEXT_PREFIX = ("下面是该用户之前的长期摘要，仅作为理解本轮对话的背景。"
                          "其中信息可能已记入记忆库，不要仅因摘要提到就重复抽取；"
                          "只有本轮对话新出现或发生变化的细节才写进要点。\n"
                          "历史摘要：\n{summary}\n\n--- 以下是本轮对话 ---\n")

# 摘要增量更新：旧摘要 + 本轮新增要点 -> 新摘要（覆盖写，只留一份）
SUMMARY_UPDATE_SYSTEM = ("你是长期记忆摘要器。把「旧摘要」和「本轮新增要点」合并成一段连贯的用户画像摘要。\n"
                         "要求：\n"
                         "- 同一事实只写一次，用更完整的新表述覆盖旧表述（不要逐轮追加、不要重复）。\n"
                         "- 保留姓名/城市/过敏/品牌型号/偏好等长期有效的关键细节和具体日期。\n"
                         "- 本轮明确撤销或变更的旧信息要删掉（如「搬去上海」覆盖「住北京」）。\n"
                         "- 不要引入摘要和要点里都没有的信息，不要解释，直接输出摘要正文。")

CLASSIFY_SYSTEM = ("你是记忆分类器。给定一批对话要点，逐条判断类型并输出 JSON 数组。\n\n"
                   "三种类型，边界要严格：\n"
                   "- state（状态）：用户当前持续有效的属性/偏好/身份信息，会变化、只需保留最新值。"
                   "如住址、电话、尺码、品牌偏好、过敏。即使带日期，只要是持续有效的属性就归 state。\n"
                   "- fact（事实）：用户本人真正发生过的一次性事件，有明确时间点，未来可能被问「什么时候/买了什么」。"
                   "如购买商品、退货、换货、确诊。relation 必须从固定集合选：购买/退货/退款/换货/赠送/预约/确诊/饲养/搬家；"
                   "object 必须填具体对象（商品名/型号/事由），不能为空，不能填「无」。\n"
                   "- flow（流水）：对话过程本身，即使提到动作也只是过程。包括：查物流、问退款进度、催发货、议价、开发票、保修申请、优惠券/补差价、订单号相关的登记补发/少发漏发、闲聊。\n"
                   "   判别铁律：内容若围绕「订单号/物流/售后进度」而非「用户做的某件可长期追溯的事」，一律归 flow，绝不要因为带「订单」字样就归 fact。\n\n"
                   "判断口诀：能被「用户现在是什么样」概括→state；能被「用户某天做了某件事」概括且值得长期追溯→fact；其余过程性对话→flow。\n"
                   "要点若以「助手告知/助手确认」开头，说明这是助手转述或确认的用户事实，按正常规则归类即可，"
                   "不要因为不是用户亲口说的就丢弃；但助手的推销/模板话术不在要点里，无需处理。\n\n"
                   "重要度 importance（0~1 的小数，可留空）：衡量这条信息对未来问答有多关键。\n"
                   "健康/过敏/确诊/疾病/用药、支付/银行卡/身份证/紧急联系人等高危信息给 0.8~1.0；\n"
                   "普通偏好/一般购买给 0.4~0.6；闲聊/寒暄/一次性流水/物流查询给 0~0.3。拿不准就给 0.5 或留空。\n\n"
                   "主题和子主题必须从下面的规范词表里选（topic 用一级，sub_topic 用对应二级），不要自创名字：\n"
                   "{taxonomy}\n\n"
                   "示例：\n"
                   "- 要点「用户收货地址是杭州市西湖区xxx[提及于 2026/10/15]」→ {\"type\":\"state\",\"topic\":\"联系方式\",\"sub_topic\":\"收货地址\",\"content\":\"杭州市西湖区xxx\",\"happened_at\":\"2026-10-15\",\"importance\":0.6}\n"
                   "- 要点「用户购买了一台华为平板[提及于 2026/10/20]」→ {\"type\":\"fact\",\"topic\":\"购物记录\",\"sub_topic\":\"购买\",\"content\":\"购买华为平板\",\"happened_at\":\"2026-10-20\",\"relation\":\"购买\",\"object\":\"华为平板\",\"importance\":0.5}\n"
                   "- 要点「用户对青霉素过敏[提及于 2026/10/19]」→ {\"type\":\"state\",\"topic\":\"健康状况\",\"sub_topic\":\"过敏\",\"content\":\"对青霉素过敏\",\"happened_at\":\"2026-10-19\",\"importance\":0.95}\n"
                   "- 要点「用户查询订单物流进度[提及于 2026/10/21]」→ {\"type\":\"flow\",\"topic\":\"购物记录\",\"sub_topic\":\"订单\",\"content\":\"查询物流进度\",\"happened_at\":\"2026-10-21\",\"importance\":0.1}\n\n"
                   "每条输出 JSON：{\"type\":\"state|fact|flow\",\"topic\":\"主题\",\"sub_topic\":\"子主题\","
                   "\"content\":\"一句话\",\"happened_at\":\"YYYY-MM-DD\",\"relation\":\"关系(仅fact必填)\",\"object\":\"对象(仅fact必填)\","
                   "\"importance\":\"0~1小数，可留空\"}。"
                   "只输出 JSON 数组，不要其他文字，不要 markdown 代码块。")

ROLLUP_SYSTEM = ("你是记忆压缩助手。把给定「{granularity}」内的记忆要点压成不超过 5 句的摘要，"
                 "保留关键事件、状态变化、重要偏好，丢弃订单号/物流查询等纯过程细节。只输出摘要正文。")

ROUTE_SYSTEM = ("你是查询路由器。判断用户问题去哪类记忆找答案，输出 JSON："
                "{\"type\":\"state|flow|fact\",\"keywords\":[\"关键词\"],\"time_hint\":\"时间提示\"}。\n"
                "state=问当前属性/偏好（住哪、电话多少、喜欢什么、对什么过敏）；"
                "flow=问近期发生的过程（上周退货怎样了、最近查过什么物流）；"
                "fact=问历史事实（哪年买了什么、某年发生了什么）。\n"
                "keywords 填 1~3 个用于检索的实词（去停用词）。\n"
                "time_hint 只填相对时间词（如 一年前/半年前/上个月/上周/最近），问题没提时间就填空字符串，"
                "绝对不要推算或输出具体日期。\n"
                "示例：「用户一年前买了什么耳机？」→ {\"type\":\"fact\",\"keywords\":[\"耳机\",\"购买\"],\"time_hint\":\"一年前\"}。"
                "只输出 JSON。")

ANSWER_SYSTEM = ("你是记忆问答助手。根据检索到的记忆回答用户问题。\n"
                 "要求：若有多条相关记忆，请综合列出（例如用户买过的电子产品可能有多件），不要只挑一条；"
                 "严格依据给出的记忆回答，不要编造记忆里没有的内容；记忆不足则明确说「没有找到相关记录」。")

RERANK_SYSTEM = ("你是记忆重排器。给定用户问题和一组候选记忆（每条有编号），"
                 "按与问题的相关度从高到低排序，只输出编号序列，用英文逗号分隔，"
                 "不要任何解释。明显不相关的候选可以省略。")

DECISION_SYSTEM = ("你是记忆写入决策器。给定一条新事实和若干条语义相近的旧记忆，四选一决定怎么写：\n"
                   "- ADD：新事实与旧记忆是不同的事，需要新增一条。\n"
                   "- UPDATE：新事实是某条旧记忆的更新/补充/更正，合并后改写那条（用它的 id）。\n"
                   "- DELETE：新事实明确否定或撤销某条旧记忆，删除那条旧记忆且不再新增。\n"
                   "- NOOP：新事实已被旧记忆完整覆盖，什么都不用做。\n"
                   "拿不准时优先 ADD；UPDATE/DELETE 必须指定旧记忆的 id。\n"
                   "输出 JSON：{\"decision\":\"ADD|UPDATE|DELETE|NOOP\",\"target_id\":\"旧记忆id或空字符串\","
                   "\"content\":\"合并后的内容（仅 UPDATE 需要，其余可空）\",\"reason\":\"一句话说明\"}。\n"
                   "只输出 JSON，不要 markdown 代码块。")


def parse_decision(raw, valid_ids=()):
    """解析 LLM 决策输出，返回 (decision, target_id, merged_content)；非法输出返回 (None, None, None)。

    target_id 必须是本次提供给模型的旧记忆 id 之一，避免模型幻觉改写无关事实。
    """
    if not raw:
        return None, None, None
    m = re.search(r"\{.*\}", raw, re.S)
    if not m:
        return None, None, None
    try:
        obj = json.loads(m.group(0))
    except (ValueError, TypeError):
        return None, None, None
    if isinstance(obj, list):
        obj = obj[0] if obj and isinstance(obj[0], dict) else {}
    if not isinstance(obj, dict):
        return None, None, None
    dec = str(obj.get("decision") or "").strip().upper()
    if dec not in DECISION_CHOICES:
        return None, None, None
    tid = str(obj.get("target_id") or "").strip() or None
    if dec in ("UPDATE", "DELETE") and tid not in valid_ids:
        return None, None, None   # 无效目标 -> 视为解析失败，回退 ADD
    return dec, tid, str(obj.get("content") or "").strip() or None


def llm_decide(llm, item, old_facts, sims):
    """冲突时调用 LLM 做 ADD/UPDATE/DELETE/NOOP；异常或解析失败返回 None（回退规则）。"""
    lines = []
    for f, sim in zip(old_facts, sims):
        lines.append(f"- id={f['fact_id']} 相似度={sim:.2f} 日期={f.get('happened_at') or ''} "
                     f"内容={f.get('content') or ''}")
    user = (f"新事实：relation={item[2] or ''}，object={item[3] or ''}，日期={item[4]}，内容：{item[5]}\n\n"
            f"语义相近的旧记忆（按相似度降序）：\n" + "\n".join(lines))
    try:
        raw = llm.chat(DECISION_SYSTEM, user, max_tokens=256)
    except Exception as e:
        print(f"    [警告] LLM 决策调用失败（{e}），本条按规则新增")
        return None
    dec, tid, merged = parse_decision(raw, [f["fact_id"] for f in old_facts])
    if dec is None:
        print(f"    [警告] LLM 决策输出无法解析（{raw[:120]}），本条按规则新增")
        return None
    return dec, tid, merged


# ---------------------------------------------------------------- 滚动摘要（后台增量更新）
_summary_queue = queue.Queue()
_summary_worker = None


def _summary_worker_loop():
    """后台线程：串行处理摘要更新任务，避免并发覆盖和重复 LLM 调用。"""
    while True:
        job = _summary_queue.get()
        if job is None:      # 哨兵，退出
            _summary_queue.task_done()
            break
        try:
            db, llm, user_id, points, happened = job
            conn = db.clone()   # 独立连接，避免跨线程共享
            try:
                old = conn.get_summary(user_id)
                old_text = old["summary"] if old else ""
                user_prompt = (f"旧摘要：\n{old_text or '（无）'}\n\n"
                               f"本轮新增要点：\n{points}")
                try:
                    new = llm.chat(SUMMARY_UPDATE_SYSTEM, user_prompt, max_tokens=512).strip()
                except Exception as e:
                    print(f"    [警告] 摘要更新 LLM 调用失败（{e}），本轮摘要保持不变")
                    new = ""
                if new:
                    conn.save_summary(user_id, new[:SUMMARY_MAX_CHARS], happened)
            finally:
                conn.conn.close()
        except Exception as e:
            print(f"    [警告] 后台摘要更新失败（{e}），不影响主写入链路")
        finally:
            _summary_queue.task_done()


def start_summary_worker():
    global _summary_worker
    if _summary_worker is None or not _summary_worker.is_alive():
        _summary_worker = threading.Thread(target=_summary_worker_loop, daemon=True, name="summary-worker")
        _summary_worker.start()


def wait_summary(timeout=30):
    """等待摘要队列排空（CLI 退出前调用，避免 daemon 线程被强杀丢更新）。"""
    _summary_queue.join()


def schedule_summary_update(db, llm, user_id, points, happened):
    """flush 尾部调用：异步排队更新摘要；开关关闭时不做。"""
    if not SUMMARY_CONTEXT_ON:
        return
    start_summary_worker()
    _summary_queue.put((db, llm, user_id, points, happened))


# ---------------------------------------------------------------- 写入流水线
def flush(db, llm, user_id, sessions, offline):
    """摘要 -> 分流 -> 写三表。返回本次产出的统计。"""
    chat_text = flush_chat_text(sessions)
    end_dt = parse_date(sessions[-1]["created_at"])
    bucket = week_bucket(end_dt)
    happened = end_dt.strftime("%Y-%m-%d")
    out = {"state": 0, "fact": 0, "flow": 0}

    # 滚动摘要作为背景注入抽取 prompt（默认开）：帮助消解指代，但不重复抽取摘要里已有的信息
    extract_text = chat_text
    if SUMMARY_CONTEXT_ON and not offline:
        row = db.get_summary(user_id)
        if row and row["summary"]:
            extract_text = SUMMARY_CONTEXT_PREFIX.replace("{summary}", row["summary"]) + chat_text

    if offline:
        points = offline_summary(chat_text)
    else:
        points = llm.chat(SUMMARY_SYSTEM, extract_text, max_tokens=1024)
    if not points.strip():
        return out

    if offline:
        items = offline_classify(points)
    else:
        raw = llm.chat(CLASSIFY_SYSTEM.replace("{taxonomy}", taxonomy_text()), points, max_tokens=2048)
        items = extract_json(raw)
        if not isinstance(items, list):
            print(f"    [警告] 分流输出解析失败，本次只记入事件流水。原始：{raw[:120]}")
            items = []

    facts_to_embed = []
    for it in items:
        t = (it.get("type") or "flow").lower()
        content = it.get("content") or ""
        hd = it.get("happened_at") or happened
        if not content:
            continue
        # 主题/子主题归一化：消除模型自由命名的碎片化
        if t == "fact":
            relation = it.get("relation") or infer_relation(content)
            # 过程性内容降级为 flow（弱模型常把订单号/物流/保修等误归 fact）
            if is_process_content(content):
                out["flow"] += 1
                continue
            # fact 的子主题优先跟 relation 走（购买/退货/退款/换货）
            topic, sub = normalize_slot("购物记录", relation or "", content, t)
            if relation and relation in ("购买", "退货", "退款", "换货"):
                sub = relation
            fid = stable_id("F", user_id, hd, topic, sub, content)
            # importance 三路合并（LLM 打分 > 规则兜底 > 手动，手动在写入后经 set_fact_importance 覆盖）
            importance, imp_src = merge_importance(it.get("importance"), rule_importance(content), None)
            facts_to_embed.append((fid, it.get("subject") or "用户", relation,
                                   it.get("object") or "", hd, content, importance, imp_src))
            out["fact"] += 1
        elif t == "state":
            topic, sub = normalize_slot(it.get("topic"), it.get("sub_topic"), content, t)
            db.upsert_profile(user_id, topic, sub, content, hd)
            out["state"] += 1
        else:
            out["flow"] += 1

    # 事实批量打向量后写入：规则优先（高相似直接去重），疑似冲突才调 LLM 四选一
    if facts_to_embed:
        vectors = [None] * len(facts_to_embed) if offline else llm.embed([f[5] for f in facts_to_embed])
        existing_vecs = {} if offline else db.get_fact_vectors(user_id)  # 含本批已写入的，避免批内重复
        decisions = {"ADD": 0, "UPDATE": 0, "DELETE": 0, "NOOP": 0,
                     "rule_skip": 0, "conflict": 0, "fallback": 0}
        for item, vec in zip(facts_to_embed, vectors):
            fid, subject, relation, obj, hd, content, importance, imp_src = item
            near = []
            if not offline and vec is not None and existing_vecs:
                ranked = sorted(((cosine(vec, ev), old_fid) for old_fid, ev in existing_vecs.items()),
                                reverse=True)
                # 规则层：几乎完全一样 -> 老规则跳过，不浪费 LLM 调用
                if ranked and ranked[0][0] >= DEDUP_THRESHOLD:
                    decisions["rule_skip"] += 1
                    continue
                # 冲突区：相似度落在 [CONFLICT_THRESHOLD, DEDUP_THRESHOLD)
                near = [(old_fid, s) for s, old_fid in ranked if s >= CONFLICT_THRESHOLD][:DECISION_TOPK]
            result = None
            if near and LLM_DECISION_ENABLED and not offline:
                old_facts = db.get_fact_by_ids([old_fid for old_fid, _ in near])
                by_id = {f["fact_id"]: f for f in old_facts}
                keep = [(old_fid, s) for old_fid, s in near if old_fid in by_id]
                if keep:
                    decisions["conflict"] += 1
                    result = llm_decide(llm, item, [by_id[x] for x, _ in keep], [s for _, s in keep])
            if result is None:
                if near:
                    decisions["fallback"] += 1
                dec, tid, merged = "ADD", None, None
            else:
                dec, tid, merged = result
            merged_content = merged or content
            if dec == "NOOP":
                decisions["NOOP"] += 1
                continue
            if dec == "DELETE" and tid:
                db.delete_fact(user_id, tid)
                db.remove_conflicts_of(user_id, tid)
                decisions["DELETE"] += 1
                continue
            if dec == "UPDATE" and tid:
                # 覆盖后置信度标记为 decision（来源分级高于普通 llm）
                dec_src = "decision" if (imp_src in (None, "llm", "rule")) else imp_src
                db.update_fact(user_id, tid, subject, relation, obj, hd, merged_content, vec,
                               importance, dec_src)
                db.remove_conflicts_of(user_id, tid)   # 合并后不再是冲突态
                if vec is not None:
                    existing_vecs[tid] = vec
                decisions["UPDATE"] += 1
                continue
            db.insert_fact(user_id, fid, subject, relation, obj, hd, merged_content, vec, hd,
                           importance, "decision" if (result is not None and imp_src in (None, "llm", "rule")) else imp_src)
            if vec is not None:
                existing_vecs[fid] = vec
            # 矛盾对维护：新事实与保留下来的相似旧事实若含否定词，登记为冲突（供 Interference 惩罚）
            if near:
                old_texts = db.get_fact_by_ids([o for o, _ in near])
                for old in old_texts:
                    old_content = old.get("content") or ""
                    if (CONTRADICTION_RE.search(merged_content) or CONTRADICTION_RE.search(old_content)):
                        db.add_conflict(user_id, fid, old["fact_id"], now=end_dt)
            decisions["ADD"] += 1
        out["decisions"] = decisions

    # 事件热层：保留本次摘要要点原文（供后续上卷）
    eid = f"E-{end_dt.strftime('%Y%m%d%H%M%S')}"
    db.insert_event(user_id, eid, "hot", bucket, points, happened)

    # 滚动摘要：后台异步增量更新（不阻塞写入链路，失败不影响主流程）
    schedule_summary_update(db, llm, user_id, points, happened)
    return out


# ---------------------------------------------------------------- 压缩流水线
def rollup(db, llm, user_id, now, offline):
    """把热层 -> 温层(周摘要) -> 冷层(月摘要) -> 年摘要。只处理已满且未压缩的桶。"""
    stats = {"week": 0, "month": 0, "year": 0}

    # 热层 -> 周摘要：happened_at 在 now-7天 之前、且按周桶分组
    hot = [dict(r) for r in db.conn.execute(
        "SELECT * FROM events WHERE user_id=? AND layer='hot' AND summarized_at IS NULL", (user_id,))]
    by_week = {}
    for e in hot:
        wk = e["bucket_id"]
        by_week.setdefault(wk, []).append(e)
    for wk, evs in by_week.items():
        week_start = datetime.strptime(wk, "%Y-%m-%d")
        if week_start + timedelta(days=7) > now:
            continue  # 本周还没过完，不上卷
        text = "\n".join(e["content"] for e in evs)
        summary = offline_rollup(text) if offline else llm.chat(
            ROLLUP_SYSTEM.replace("{granularity}", "周"), text, max_tokens=512)
        new_id = f"W-{wk}"
        db.delete_events([e["event_id"] for e in evs])
        db.insert_event(user_id, new_id, "warm", wk, summary, evs[-1]["happened_at"])
        db.conn.execute("UPDATE events SET summarized_at=? WHERE event_id=?", (now.strftime("%Y-%m-%d"), new_id))
        db.conn.commit()
        stats["week"] += 1

    # 温层 -> 月摘要：把「已过去月份」的周摘要聚合
    warm = [dict(r) for r in db.conn.execute(
        "SELECT * FROM events WHERE user_id=? AND layer='warm'", (user_id,))]
    by_month = {}
    for e in warm:
        wk = datetime.strptime(e["bucket_id"], "%Y-%m-%d")
        by_month.setdefault(month_bucket(wk), []).append(e)
    for mk, evs in by_month.items():
        month_start = datetime.strptime(mk + "-01", "%Y-%m-%d")
        if month_start + timedelta(days=32) > now:
            continue  # 当月还没结束
        text = "\n".join(e["content"] for e in evs)
        summary = offline_rollup(text) if offline else llm.chat(
            ROLLUP_SYSTEM.replace("{granularity}", "月"), text, max_tokens=512)
        new_id = f"M-{mk}"
        db.delete_events([e["event_id"] for e in evs])
        db.insert_event(user_id, new_id, "cold", mk, summary, evs[-1]["happened_at"])
        db.conn.commit()
        stats["month"] += 1

    # 冷层 -> 年摘要：把「已过去年份」的月摘要聚合
    cold = [dict(r) for r in db.conn.execute(
        "SELECT * FROM events WHERE user_id=? AND layer='cold' AND bucket_id LIKE '____-__'", (user_id,))]
    by_year = {}
    for e in cold:
        by_year.setdefault(e["bucket_id"][:4], []).append(e)
    for yk, evs in by_year.items():
        if datetime(int(yk), 12, 31) > now:
            continue  # 当年还没结束
        text = "\n".join(e["content"] for e in evs)
        summary = offline_rollup(text) if offline else llm.chat(
            ROLLUP_SYSTEM.replace("{granularity}", "年"), text, max_tokens=512)
        new_id = f"Y-{yk}"
        db.delete_events([e["event_id"] for e in evs])
        db.insert_event(user_id, new_id, "cold", yk, summary, evs[-1]["happened_at"])
        db.conn.commit()
        stats["year"] += 1

    return stats


# ---------------------------------------------------------------- 查询流水线
_CN_NUM = {"一": 1, "二": 2, "两": 2, "三": 3, "四": 4, "五": 5,
           "六": 6, "七": 7, "八": 8, "九": 9, "十": 10}


def _parse_num(h):
    """从时间词里抽数量：优先阿拉伯数字，其次中文数字（一/两/三…），默认 1。"""
    m = re.search(r"(\d+)", h)
    if m:
        return int(m.group(1))
    for cn, val in _CN_NUM.items():
        if cn in h:
            return val
    return 1


def parse_time_hint(time_hint, now):
    """把「一年前/半年前/三个月前/上周/最近」等时间提示转成 (start, end) 日期范围，None 表示不过滤。"""
    if not time_hint or not now:
        return None
    h = time_hint
    if "半年" in h:
        anchor = now - timedelta(days=180)
        return (anchor - timedelta(days=90)).strftime("%Y-%m-%d"), (anchor + timedelta(days=90)).strftime("%Y-%m-%d")
    if "年" in h:
        n = _parse_num(h)
        anchor = now - timedelta(days=365 * n)
        return (anchor - timedelta(days=180)).strftime("%Y-%m-%d"), (anchor + timedelta(days=180)).strftime("%Y-%m-%d")
    if "月" in h:
        n = _parse_num(h)
        anchor = now - timedelta(days=30 * n)
        return (anchor - timedelta(days=15)).strftime("%Y-%m-%d"), (anchor + timedelta(days=15)).strftime("%Y-%m-%d")
    if "周" in h:
        n = _parse_num(h)
        anchor = now - timedelta(days=7 * n)
        return (anchor - timedelta(days=4)).strftime("%Y-%m-%d"), (anchor + timedelta(days=4)).strftime("%Y-%m-%d")
    if "最近" in h or "近期" in h:
        return (now - timedelta(days=30)).strftime("%Y-%m-%d"), now.strftime("%Y-%m-%d")
    return None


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

    docs：list[dict]，每篇需含 fact_id/relation/object/content。
    query_text：查询文本（question 与 keywords 拼接）。
    IDF 用 Robertson-Sparck Jones 平滑；返回 [(fact_id, score)] 按分数降序，
    仅保留 score > 0 的文档。
    """
    if not docs or not query_text:
        return []
    doc_terms, df, doc_len = {}, {}, {}
    for d in docs:
        fid = d["fact_id"]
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


def recency_boost(happened_at, now, r=RECENCY_R, half_life=RECENCY_HALF_LIFE_DAYS):
    """mem0 风格的温和时间衰减：factor = (1 + r*recency) / (1 + r)，范围 (0, 1]。

    老记忆不会被压到 0，只做温和下沉，避免「一年前买了耳机」这类查询
    把正确但较老的事实彻底压没。
    """
    try:
        d = datetime.strptime(happened_at, "%Y-%m-%d")
        age = max(0.0, (now - d).days)
        recency = math.exp(-math.log(2) * age / half_life)
    except Exception:
        recency = 1.0
    return (1 + r * recency) / (1 + r)


def frequency_boost(access_count, weight=None, cap=None):
    """mem0 Frequency：访问次数 log 归一、封顶 100，映射成温和乘法因子 [1, 1+权重]。

    0 次访问 -> 1.0（中性）；100 次及以上 -> 1.15（默认权重）；关掉开关恒为 1.0。
    """
    if not FREQUENCY_ON:
        return 1.0
    n = float(access_count or 0)
    if n <= 0:
        return 1.0
    cap = cap or FREQUENCY_CAP
    w = FREQUENCY_WEIGHT if weight is None else weight
    return 1.0 + w * min(1.0, math.log1p(n) / math.log1p(cap))


def lexical_sim(question, content):
    """无向量时的相关性代理：查询词在记忆内容里的覆盖率（复用 BM25 分词）。"""
    q = set(tokenize(question))
    if not q:
        return 0.0
    return len(q & set(tokenize(content or ""))) / len(q)


def utility_boost(fact, now, question=None, sim=None):
    """mem0 Utility：距上次访问的时间衰减 + 与本次 query 的相关性，因子 ∈ [1, 1.2]。

    last_accessed 为空（老库/从未访问）时以 happened_at 为参考；now 为空或解析失败时
    时间项取中性 0.5。sim 优先用向量余弦，离线时用 lexical_sim() 兜底。
    """
    if not UTILITY_ON:
        return 1.0
    ref = fact.get("last_accessed") or fact.get("happened_at")
    if now is None or not ref:
        time_part = 0.5
    else:
        try:
            days = max(0.0, (now - datetime.strptime(ref, "%Y-%m-%d")).days)
            time_part = math.exp(-math.log(2) * days / UTILITY_HALF_LIFE_DAYS)
        except (TypeError, ValueError):
            time_part = 0.5
    if sim is None:
        sim = lexical_sim(question, fact.get("content")) if question else 0.0
    sim_part = min(1.0, max(0.0, float(sim or 0.0)))
    return 1.0 + UTILITY_WEIGHT * (0.5 * time_part + 0.5 * sim_part)


def content_sim(a, b):
    """两段文本的词覆盖率（对称：较长的那段作分母），用于 Novelty 的同主题邻居相似度。"""
    ta, tb = set(tokenize(a or "")), set(tokenize(b or ""))
    if not ta or not tb:
        return 0.0
    return len(ta & tb) / max(len(ta), len(tb))


def novelty_boost(fact, neighbors, weight=None):
    """mem0 Novelty：与同上下文其他记忆的最大相似度取反，奖励独特信息，因子 ∈ [1, 1+w]。

    neighbors 为本批召回的其他候选事实；孤立候选（无邻居）取中性 1.0，避免误奖。
    """
    if not NOVELTY_ON:
        return 1.0
    peers = [n for n in neighbors if n.get("fact_id") != fact.get("fact_id")]
    if not peers:
        return 1.0
    max_sim = max(content_sim(fact.get("content"), n.get("content")) for n in peers)
    w = NOVELTY_WEIGHT if weight is None else weight
    return 1.0 + w * (1.0 - max_sim)


def confidence_boost(importance_src, weight=None):
    """mem0 Confidence：按来源分级加分，manual(1.0) > decision(0.9) > llm(0.8) > rule(0.5)。

    因子 ∈ [1, 1+w]；未知来源 / 空值取中性 1.0。decision 来源由 LLM 四选一决策写入时标记。
    """
    if not CONFIDENCE_ON:
        return 1.0
    level = CONFIDENCE_BY_SRC.get(importance_src)
    if level is None:
        return 1.0
    w = CONFIDENCE_WEIGHT if weight is None else weight
    return 1.0 + w * level


def interference_boost(fact, conflict_ids, weight=None):
    """mem0 Interference：矛盾对成员或含否定词的事实被惩罚，因子 ∈ [1-w, 1]。

    conflict_ids 来自 fact_conflicts 表（矛盾对维护在写入侧），否定词兜底覆盖老库。
    """
    if not INTERFERENCE_ON:
        return 1.0
    hit = fact.get("fact_id") in (conflict_ids or set())
    if not hit and CONTRADICTION_RE.search(fact.get("content") or ""):
        hit = True
    if not hit:
        return 1.0
    w = INTERFERENCE_WEIGHT if weight is None else weight
    return 1.0 - w


def merge_importance(llm_score=None, rule_score=None, manual_score=None):
    """三路重要度合并，优先级：手动 > LLM > 规则（均可空）。

    返回 (importance, source)；source ∈ {manual, llm, rule}；三路全空返回 (None, None)。
    分数规整到 [0, 1]，非法值（非数字/越界）视为无信号。
    """
    for score, src in ((manual_score, "manual"), (llm_score, "llm"), (rule_score, "rule")):
        if score is None:
            continue
        try:
            s = float(score)
        except (TypeError, ValueError):
            continue
        if math.isnan(s):
            continue
        return max(0.0, min(1.0, s)), src
    return None, None


def importance_boost(importance, floor=IMPORTANCE_FLOOR):
    """内容重要度加权：factor = floor + (1 - floor) * importance，范围 [floor, 1]。

    importance 为空（无信号）-> 1.0，既不升也不降；
    重要(1.0) -> 1.0，不重要(0.0) -> floor=0.5，只温和下沉、永不归零。
    """
    if importance is None:
        return 1.0
    return floor + (1.0 - floor) * importance


def rerank_llm(llm, question, candidates, top_n=RERANK_TOPK):
    """用 LLM 对候选记忆做 listwise 重排（精排层）。

    对 RRF 融合后的 top-N 候选，让模型按相关度重新排序。
    模型未提及的候选按原顺序补在末尾；解析失败则原样返回（重排是增强，不阻断检索）。
    """
    cands = candidates[:top_n] if len(candidates) > top_n else candidates
    if len(cands) <= 1:
        return candidates
    lines = "\n".join(
        f"[{i}] {c['happened_at']} {c.get('relation') or ''} {c.get('object') or ''}：{c['content']}"
        for i, c in enumerate(cands))
    raw = llm.chat(RERANK_SYSTEM, f"问题：{question}\n\n候选记忆：\n{lines}", max_tokens=128)
    ids = []
    for tok in re.findall(r"\d+", raw):
        v = int(tok)
        if 0 <= v < len(cands) and v not in ids:
            ids.append(v)
    ordered = [cands[i] for i in ids]
    ordered += [c for i, c in enumerate(cands) if i not in set(ids)]
    rest = candidates[top_n:] if len(candidates) > top_n else []
    return ordered + rest


def rerank(llm, question, candidates, top_n=RERANK_TOPK):
    """reranker 统一入口：按 MEM_RERANKER 分派到 LLM listwise 或 cross-encoder。

    MEM_RERANKER=llm（默认）→ rerank_llm
    MEM_RERANKER=cross-encoder → reranker.CrossEncoderReranker（bge-reranker）
    cross-encoder 依赖缺失时自动回退 LLM 重排，保证查询不中断。
    """
    if not candidates or len(candidates) <= 1:
        return candidates
    if RERANKER_BACKEND == "cross-encoder":
        try:
            from reranker import CrossEncoderReranker
            return CrossEncoderReranker().rerank(question, candidates, top_n=top_n)
        except Exception as e:
            print(f"    [警告] cross-encoder 不可用（{e}），回退 LLM 重排")
    return rerank_llm(llm, question, candidates, top_n=top_n)


def search_facts(db, llm, user_id, question, keywords, offline, now=None):
    """事实多路检索：关键词 + 向量 → RRF 融合 → recency boost。

    返回按融合分（含时间衰减）降序的 fact 列表。
    """
    facts = {}   # fact_id -> fact dict
    sims = {}    # fact_id -> 向量余弦（供 utility 的相关性项使用）

    # 1) keyword 路：BM25（IDF 加权 + 轻量分词，替代 LIKE 命中计数）
    all_facts = db.get_all_facts(user_id)
    for f in all_facts:
        facts[f["fact_id"]] = f
    qtext = " ".join([question] + [k for k in (keywords or []) if k])
    kw_rank = [fid for fid, _ in bm25_search(all_facts, qtext)]

    # 2) vector 路：按余弦相似度降序排名
    vec_rank = []
    if not offline:
        try:
            qvec = llm.embed([question])[0]
            vecs = db.get_fact_vectors(user_id)
            scored = sorted(((cosine(qvec, v), fid) for fid, v in vecs.items()), reverse=True)
            for sim, fid in scored:
                if sim < SIM_THRESHOLD:
                    break
                if fid not in facts:
                    facts[fid] = dict(db.conn.execute(
                        "SELECT * FROM event_chronicle WHERE fact_id=?", (fid,)).fetchone())
                vec_rank.append(fid)
                sims[fid] = sim
                if len(vec_rank) >= SIM_TOPK:
                    break
        except Exception as e:
            print(f"    [警告] 向量检索失败：{e}")

    # 3) entity 路：keywords 命中实体 -> linked_fact_ids 作为第三路（Graph Memory 实体增强召回）
    ent_rank = []
    for e in db.search_entities(user_id, keywords):
        for fid in e["linked_fact_ids"]:
            if fid not in facts:
                rows = db.get_fact_by_ids([fid])
                if rows:
                    facts[fid] = rows[0]
            if fid not in ent_rank:
                ent_rank.append(fid)

    # 4) RRF 融合（只看排名，天然跨路可比）
    fused = rrf_fuse(kw_rank, vec_rank, ent_rank)

    # 5) 各维 boost：Novelty 需同批候选作邻居；Interference 需矛盾对集合（一次性取，避免逐条查库）
    candidates = [facts[fid] for fid, _ in fused]
    conflict_ids = db.get_conflict_ids(user_id) if INTERFERENCE_ON else set()

    # 6) recency boost（温和时间衰减，now=None 时跳过）
    scored_facts = []
    for fid, rrf_score in fused:
        f = facts[fid]
        s = rrf_score
        if now is not None:
            s *= recency_boost(f["happened_at"], now)
        s *= importance_boost(f.get("importance"))   # 内容重要度（无信号时=1，不影响）
        # 记忆类型权重（mem0 的 type_weight）：老库 NULL 时现场按规则推断
        mt = f.get("mem_type") or infer_mem_type(f.get("relation"), f.get("content"), f.get("happened_at"))
        s *= type_boost(mt)
        s *= frequency_boost(f.get("access_count"))  # 访问频次（log 归一、封顶 100）
        s *= utility_boost(f, now, question, sims.get(fid))  # 距上次访问 + 与 query 相关性
        s *= novelty_boost(f, candidates)      # 与同批候选的相似度取反（奖励独特）
        s *= confidence_boost(f.get("importance_src"))  # 来源分级：manual>decision>llm>rule
        s *= interference_boost(f, conflict_ids)  # 矛盾对 / 否定词惩罚
        if FORGETTING_ENABLED and now is not None:   # 遗忘曲线（可选组件，关闭时跳过）
            s *= strength_boost(f, now)
        scored_facts.append((s, f))
    scored_facts.sort(key=lambda x: -x[0])
    return [f for _, f in scored_facts]


def ask(db, llm, user_id, question, offline):
    """意图路由 -> 检索 -> 归纳。"""
    if offline:
        route = {"type": "fact", "keywords": [question], "time_hint": ""}
    else:
        raw = llm.chat(ROUTE_SYSTEM, question, max_tokens=256)
        route = extract_json(raw)
        if isinstance(route, list):          # 模型偶发输出数组，取第一个对象
            route = route[0] if route else {}
        if not isinstance(route, dict):
            route = {}
        route = route or {"type": "fact", "keywords": [question], "time_hint": ""}
    rtype = route.get("type", "fact")
    keywords = route.get("keywords") or []
    time_hint = route.get("time_hint") or ""
    # 模型可能不填 time_hint 或误填具体日期 -> 都从 keywords 里兜底提取相对时间词
    if not time_hint or not re.search(r"年|月|周|最近|近期", time_hint):
        for kw in keywords:
            if re.search(r"年|月|周|最近|近期", kw):
                time_hint = kw
                break
        else:
            time_hint = ""

    memories = []
    now = None
    row = db.conn.execute("SELECT MAX(happened_at) m FROM event_chronicle WHERE user_id=?", (user_id,)).fetchone()
    if row and row["m"]:
        now = datetime.strptime(row["m"], "%Y-%m-%d")
    # 状态历史快照：带时间意图时，先算出 target 时刻各画像槽位的版本
    hist_memories = []
    if time_hint and now:
        tr0 = parse_time_hint(time_hint, now)
        if tr0:
            start_dt = datetime.strptime(tr0[0], "%Y-%m-%d")
            end_dt = datetime.strptime(tr0[1], "%Y-%m-%d")
            target = start_dt + (end_dt - start_dt) / 2
            target_str = target.strftime("%Y-%m-%d")
            hist_by_slot = {}
            for h in db.get_profile_history(user_id):
                if h["valid_from"] <= target_str and (h["valid_to"] is None or h["valid_to"] >= target_str):
                    hist_by_slot[(h["topic"], h["sub_topic"])] = h
            for p in db.get_profiles(user_id):
                key = (p["topic"], p["sub_topic"])
                if key in hist_by_slot:
                    hh = hist_by_slot[key]
                    hist_memories.append(
                        f"[画像] {p['topic']}::{p['sub_topic']}（{time_hint}时）= {hh['content']}"
                        f"（该版本 {hh['valid_from']} ~ {hh['valid_to'] or '至今'} 有效）")
                else:
                    hist_memories.append(
                        f"[画像] {p['topic']}::{p['sub_topic']}（{time_hint}时）= {p['content']}（从未变更）")

    if rtype == "state":
        if hist_memories:
            memories.extend(hist_memories)
        else:
            for p in db.get_profiles(user_id):
                memories.append(f"[画像] {p['topic']}::{p['sub_topic']} = {p['content']}")
    else:
        # flow 和 fact 都做事实多路检索（退货/购买既是过程也是可追溯的事实）
        # 带明确时间意图时不做 recency boost（时间过滤已定位，避免二次惩罚）
        search_now = now if not time_hint else None
        facts = search_facts(db, llm, user_id, question, keywords, offline, now=search_now)
        tr = parse_time_hint(time_hint, now)
        if tr:
            start, end = tr
            facts = [f for f in facts if start <= f["happened_at"] <= end]
        # 事实检索为空但带时间意图 -> 多为「一年前住哪」这类状态历史查询被误路由成 fact，兜底用历史快照
        if not facts and hist_memories:
            memories.extend(hist_memories)
        # 可选 reranker：候选多于 1 条时精排（LLM listwise 或 cross-encoder，见 rerank()）
        if not offline and len(facts) > 1:
            try:
                facts = rerank(llm, question, facts)
            except Exception as e:
                print(f"    [警告] 重排失败，回退融合排序：{e}")
        # 访问回写：被采用进答案的 top 结果 +1。遗忘组件开启时由 touch_fact 一并写
        # （避免重复计数），否则由 touch_access 写；Frequency/Utility 不依赖遗忘组件。
        if not offline and now and facts:
            accessed_at = now.strftime("%Y-%m-%d")
            touched = set()
            if FORGETTING_ENABLED:
                for f in facts[:TOUCH_TOPK]:
                    base, last, acc, tier = touch_memory(f, now)
                    db.touch_fact(user_id, f["fact_id"], base, last, acc, tier, accessed_at=accessed_at)
                    touched.add(f["fact_id"])
            if FREQUENCY_ON or UTILITY_ON:
                for f in facts[:TOUCH_TOPK]:
                    if f["fact_id"] not in touched:
                        db.touch_access(user_id, f["fact_id"], accessed_at)
        for f in facts:
            memories.append(f"[事实] {f['happened_at']} {f.get('relation')} {f.get('object')}：{f['content']}")
        # flow 类再补充近期事件（含上卷后的月摘要）
        if rtype == "flow":
            for e in db.get_events(user_id, layer="hot") + db.get_events(user_id, layer="cold"):
                memories.append(f"[事件] {e['happened_at']}: {e['content'][:150]}")

    if time_hint and memories:
        memories.append(f"[时间提示] 用户想查的是「{time_hint}」相关")

    mem_text = "\n".join(memories) if memories else "（无相关记忆）"
    if offline:
        return f"[离线模式] 类型={rtype}，命中 {len(memories)} 条。\n" + mem_text
    return llm.chat(ANSWER_SYSTEM, f"记忆：\n{mem_text}\n\n问题：{question}", max_tokens=512)


# ---------------------------------------------------------------- 离线替身（只验流程，不调模型）
def offline_summary(chat_text):
    out = []
    for line in chat_text.split("\n"):
        m = re.match(r"\[(\d{4}/\d{2}/\d{2})[^\]]*\] user: (.+)", line.strip())
        if m:
            out.append(f"- {m.group(2).strip()}[提及于 {m.group(1)}]")
            continue
        # agent 事实：助手消息里的确认/推荐/告知类内容也纳入（带 alias 或无 alias 均支持）
        if AGENT_FACT_ON:
            a = re.match(r"\[(\d{4}/\d{2}/\d{2})[^\]]*\] (?:[^\s(]+\(assistant\)|assistant): (.+)", line.strip())
            if a and any(kw in a.group(2) for kw in ("推荐", "确认", "预约", "告知", "您上次", "给您", "已为您", "建议")):
                out.append(f"- 助手告知：{a.group(2).strip()}[提及于 {a.group(1)}]")
    return "\n".join(out[:30])


def offline_classify(points):
    items = []
    rules = [("电话", "state", "联系方式", "电话"), ("地址", "state", "联系方式", "收货地址"),
             ("住", "state", "联系方式", "所在城市"), ("过敏", "state", "健康状况", "过敏"),
             ("买", "fact", "消费", "购买"), ("退", "fact", "售后", "退货"),
             ("发票", "state", "售后偏好", "发票需求"), ("尺码", "state", "消费偏好", "尺码")]
    for line in points.split("\n"):
        if not line.startswith("- "):
            continue
        content = re.sub(r"\[[^\]]*\]", "", line[2:]).strip()
        date = re.search(r"(\d{4}/\d{2}/\d{2})", line)
        happened = date.group(1).replace("/", "-") if date else "2026-01-01"
        for kw, t, topic, sub in rules:
            if kw in content:
                items.append({"type": t, "topic": topic, "sub_topic": sub, "content": content,
                              "happened_at": happened, "relation": sub, "object": ""})
                break
    return items


def offline_rollup(text):
    clauses = [c.strip() for c in text.split("\n") if c.strip()][:3]
    return "；".join(clauses) + "（等）"


# ---------------------------------------------------------------- 入口
def load_env():
    def rd(name):
        v = os.environ.get(name)
        if v:
            return v
        for line in open(Path.home() / ".bashrc", encoding="utf-8", errors="replace"):
            if line.startswith(f"export {name}="):
                return line.split("=", 1)[1].strip().strip('"').strip("'").strip()
        return ""

    key = rd("OPENAI_API_KEY")
    base = rd("OPENAI_API_BASE")
    chat = rd("OPENAI_API_MODEL") or "glm-4-flash"
    embed = rd("OPEAN_API_EMBED_MODEL") or "text-embedding-3-small"
    return key, base, chat, embed


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0, help="只处理前 N 段对话")
    ap.add_argument("--ask", type=str, default="", help="只做查询（需先跑过写入）")
    ap.add_argument("--no-llm", action="store_true", help="离线模式（规则模拟，只验流程）")
    ap.add_argument("--seed-historical", action="store_true", help="预置一条一年前的历史事实，演示时间过滤")
    ap.add_argument("--mark-important", type=str, default="", help="手动标注：按关键词匹配事实并标记重要度")
    ap.add_argument("--score", type=float, default=0.9, help="配合 --mark-important 的重要度分（默认 0.9）")
    ap.add_argument("--list-facts", action="store_true", help="列出所有事实及当前重要度")
    ap.add_argument("--backfill-entities", action="store_true", help="存量回填：按 object 分组重建 chronicle_entities")
    ap.add_argument("--list-entities", action="store_true", help="列出所有实体及其关联事实")
    ap.add_argument("--backfill-mem-type", action="store_true", help="存量回填：为老事实补 mem_type（规则推断）")
    ap.add_argument("--set-mem-type", type=str, default="", help="手动标注：按关键词匹配事实并设定记忆类型")
    ap.add_argument("--mem-type", type=str, default="semantic", choices=MEM_TYPE_CHOICES,
                    help="配合 --set-mem-type 的类型（默认 semantic）")
    ap.add_argument("--show-summary", action="store_true", help="查看当前滚动摘要")
    ap.add_argument("--clear-summary", action="store_true", help="清空当前滚动摘要")
    args = ap.parse_args()

    key, base, chat_model, embed_model = load_env()
    offline = args.no_llm or not key
    if offline:
        llm = None
        print("离线模式：不调用模型，规则模拟输出（只验证流程）")
    else:
        llm = LLMClient(key, base, chat_model, embed_model)
        print(f"真实模型：chat={chat_model}，embed={embed_model}")

    user_id = "u-chenxiao"
    db = MemoryDB(DB_PATH)

    if args.ask:
        print(f"\n问：{args.ask}\n")
        print(db.conn.execute("SELECT COUNT(*) c FROM event_chronicle WHERE user_id=?", (user_id,)).fetchone()["c"],
              "条事实已入库")
        print("答：", ask(db, llm, user_id, args.ask, offline))
        return

    if args.show_summary:
        row = db.get_summary(user_id)
        print("\n滚动摘要：")
        print(row["summary"] if row and row["summary"] else "（空）")
        if row:
            print(f"  更新于 {row['updated_at']}")
        return

    if args.clear_summary:
        db.save_summary(user_id, "", datetime.now().strftime("%Y-%m-%d"))
        print("已清空滚动摘要")
        return

    if args.list_facts:
        print("\n事实清单（含重要度）：")
        sel = "fact_id, happened_at, relation, object, content, importance, importance_src, mem_type, last_accessed"
        if FORGETTING_ENABLED:
            sel += ", base_strength, access_count, tier"
        for f in db.conn.execute(
                f"SELECT {sel} FROM event_chronicle WHERE user_id=? ORDER BY happened_at", (user_id,)):
            imp = "无" if f["importance"] is None else f"{f['importance']:.2f} ({f['importance_src']})"
            line = (f"  {f['happened_at']}  {f['relation'] or ''} {f['object'] or ''}  "
                    f"{f['content']}  [importance={imp}] [type={f['mem_type'] or '?'}] "
                    f"[上次访问={f['last_accessed'] or '-'}]")
            if FORGETTING_ENABLED:
                line += f"  [str={f['base_strength']:.2f}/{f['tier']}/访问{f['access_count']}]"
            print(line)
        return

    if args.mark_important:
        rows = db.search_facts_keyword(user_id, [args.mark_important])
        for f in rows:
            db.set_fact_importance(user_id, f["fact_id"], args.score)
        print(f"已手动标注 {len(rows)} 条匹配「{args.mark_important}」的事实 importance={args.score}（source=manual）")
        return

    if args.set_mem_type:
        rows = db.search_facts_keyword(user_id, [args.set_mem_type])
        n = sum(1 for f in rows if db.set_fact_mem_type(user_id, f["fact_id"], args.mem_type))
        print(f"已手动标注 {n} 条匹配「{args.set_mem_type}」的事实 mem_type={args.mem_type}")
        return

    if args.backfill_mem_type:
        n = db.backfill_mem_types(user_id)
        print(f"已回填 {n} 条事实的 mem_type（规则推断）")
        return

    if args.backfill_entities:
        n = db.backfill_entities(user_id)
        print(f"已回填 {n} 个实体到 chronicle_entities（按 object 分组）")
        return

    if args.list_entities:
        print("\n实体清单（Graph Memory）：")
        for e in db.conn.execute(
                "SELECT entity, entity_type, linked_fact_ids FROM chronicle_entities WHERE user_id=? ORDER BY entity",
                (user_id,)):
            ids = json.loads(e["linked_fact_ids"]) if e["linked_fact_ids"] else []
            print(f"  [{e['entity_type'] or 'GENERIC'}] {e['entity']}  -> {len(ids)} 条事实")
        return

    # ---- 写入阶段
    sessions = [json.loads(l) for l in open(CHATS_PATH, encoding="utf-8")]
    if args.limit:
        sessions = sessions[:args.limit]
    print(f"对话 {len(sessions)} 段")

    buffer, buffer_tokens = [], 0
    flush_count = 0
    stat = {"state": 0, "fact": 0, "flow": 0}
    for s in sessions:
        size = est_tokens(blob_text(s))
        buffer.append(s)
        buffer_tokens += size
        if buffer_tokens > MAX_BUFFER_TOKENS:
            flush_count += 1
            r = flush(db, llm, user_id, buffer, offline)
            for k in stat:
                stat[k] += r[k]
            print(f"  flush #{flush_count}: {len(buffer)} 段 -> 状态 {r['state']}，事实 {r['fact']}，流水 {r['flow']}")
            dec = r.get("decisions") or {}
            if dec.get("conflict"):
                print(f"    决策：冲突 {dec['conflict']} 次 -> ADD {dec['ADD']} / UPDATE {dec['UPDATE']} "
                      f"/ DELETE {dec['DELETE']} / NOOP {dec['NOOP']} / 回退 {dec['fallback']}")
            buffer, buffer_tokens = [], 0
    if buffer:
        flush_count += 1
        r = flush(db, llm, user_id, buffer, offline)
        for k in stat:
            stat[k] += r[k]
        print(f"  flush #{flush_count}: {len(buffer)} 段 -> 状态 {r['state']}，事实 {r['fact']}，流水 {r['flow']}")
        dec = r.get("decisions") or {}
        if dec.get("conflict"):
            print(f"    决策：冲突 {dec['conflict']} 次 -> ADD {dec['ADD']} / UPDATE {dec['UPDATE']} "
                  f"/ DELETE {dec['DELETE']} / NOOP {dec['NOOP']} / 回退 {dec['fallback']}")

    wait_summary()   # 等后台摘要更新排空，避免 daemon 线程被强杀丢更新
    print(f"\n写入完成：共 {flush_count} 次 flush，状态 {stat['state']}，事实 {stat['fact']}，流水 {stat['flow']}")
    if SUMMARY_CONTEXT_ON:
        srow = db.get_summary(user_id)
        print(f"滚动摘要：{(srow['summary'][:80] + '…') if srow and len(srow['summary']) > 80 else (srow['summary'] if srow else '（空）')}")

    # ---- 压缩阶段（上卷）
    now = parse_date(sessions[-1]["created_at"]) + timedelta(days=1)
    rs = rollup(db, llm, user_id, now, offline)
    print(f"上卷完成：周摘要 {rs['week']}，月摘要 {rs['month']}，年摘要 {rs['year']}（now={now.strftime('%Y-%m-%d')}）")

    # ---- 预置一条一年前的历史事实，演示「一年前」时间过滤
    if args.seed_historical and not offline:
        vec = llm.embed(["购买了 AirPods Pro 降噪耳机"])[0]
        db.insert_fact(user_id, "F-seed-2025", "用户", "购买", "AirPods Pro 降噪耳机",
                       "2025-12-05", "2025年12月购买了 AirPods Pro 降噪耳机", vec, "2025-12-05")
        db.set_fact_importance(user_id, "F-seed-2025", 0.85, "manual")   # 演示手动标注通道
        print("已预置一条 2025-12-05 的历史事实（AirPods Pro，正好一年前，手动标注 importance=0.85）")

        # 预置状态历史：一年前(2025-12)住在北京 -> 半年前(2026-06)搬到上海（当前值保持上海）
        db.conn.execute("DELETE FROM profile_history WHERE user_id=? AND topic=? AND sub_topic=?",
                        (user_id, "联系方式", "所在城市"))
        db.conn.execute(
            "INSERT INTO profile_history(user_id,topic,sub_topic,content,valid_from,valid_to) VALUES(?,?,?,?,?,?)",
            (user_id, "联系方式", "所在城市", "北京", "2024-06-01", "2026-06-20"))
        db.upsert_profile(user_id, "联系方式", "所在城市", "上海", "2026-06-20")
        db.conn.commit()
        print("已预置状态历史：2024-06 北京 -> 2026-06-20 迁至上海")

    # ---- 统计
    p, f, e = db.stats(user_id)
    print(f"\n最终：画像 {p} 条，事实 {f} 条，事件 {e}（hot={e.get('hot', 0)} warm={e.get('warm', 0)} cold={e.get('cold', 0)}）")

    # ---- 演示三类查询
    if not offline:
        print("\n" + "=" * 60)
        for q in ["用户现在住在哪个城市，电话多少？",
                  "用户最近退货的那单处理得怎么样了？",
                  "用户买过哪些电子产品？"]:
            print(f"\n问：{q}")
            print("答：", ask(db, llm, user_id, q, offline))


if __name__ == "__main__":
    main()
