# -*- coding: utf-8 -*-
"""记忆系统 —— 共用逻辑（与存储无关）。

本文件被两个后端实现复用：
  memory_sqlite.py  SQLite 版存储层（MemoryDB、建表语句、命令行入口；已废弃，仅供学习参考）
  memory_pg.py      PostgreSQL + pgvector 版存储层（PgMemoryDB）

这里放的内容：
  常量与开关、LLM 客户端与提示词、事实归一化与分类
  写入流水线 flush、滚动摘要后台任务、检索与问答（rollup / search_facts / ask，通过 db 参数访问存储）

检索管线里的算法（召回、融合、打分因子、重排、回写）在 pipeline/ 下按阶段分文件存放，
本文件开头的 import 把它们再导出了一次，调用方仍可以 from memory import 取用。

用法：命令行入口随各后端所在文件，例如
  python3 memory_sqlite.py --limit 100           跑完整流程
  python3 memory_pg.py --limit 100
"""
import hashlib
import json
import math
import os
import re
import queue
import threading
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timedelta
from pathlib import Path

# 检索管线（召回 / 融合 / 打分 / 重排 / 回写）按阶段放在 pipeline/ 下。
# 这里把它们再导出一次，flush / search_facts / ask 和两个后端仍可以 from memory import 取用。
from pipeline.s001_retrievers import BM25_B, BM25_K1, BM25_TOPK, bm25_search, tokenize  # noqa: F401
from pipeline.s002_fusers import RRF_K, RRF_WEIGHTS, rrf_fuse  # noqa: F401
from pipeline.s003_scorers import (  # noqa: F401
    RETENTION_ENABLED,
    confidence_boost, content_sim, frequency_boost, importance_boost, interference_boost,
    lexical_sim, novelty_boost, recency_boost, retention_boost, type_boost, utility_boost,
    IMPORTANCE_FLOOR, RECENCY_HALF_LIFE_DAYS, RECENCY_R,
    FREQUENCY_ON, UTILITY_ON, NOVELTY_ON, CONFIDENCE_ON, INTERFERENCE_ON,
    CONTRADICTION_RE, MEM_TYPE_WEIGHT_ON, MEM_TYPE_WEIGHTS,
    # 各因子的权重与上限（可用 MEM_*_WEIGHT 等环境变量覆盖）
    FREQUENCY_WEIGHT, FREQUENCY_CAP, UTILITY_WEIGHT, UTILITY_HALF_LIFE_DAYS,
    NOVELTY_WEIGHT, CONFIDENCE_WEIGHT, CONFIDENCE_BY_SRC, INTERFERENCE_WEIGHT,
)
from pipeline.s004_rerankers import RERANK_TOPK, RERANKER_BACKEND, rerank  # noqa: F401
from pipeline.s005_touch import TOUCH_TOPK, touch_retention  # noqa: F401

HERE = Path(__file__).parent          # core/
ROOT = HERE.parent                    # 包根目录；data/ 和 output/ 放在这一级
CHATS_PATH = ROOT / "data" / "chats.jsonl"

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

# importance boost（内容重要度加权，与 recency 正交）——三路来源：LLM / 规则 / 手动，均可空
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
    """解析会话时间，兼容秒精度（新）与分钟精度（老数据）两种格式。"""
    for fmt in ("%Y/%m/%d %H:%M:%S", "%Y/%m/%d %H:%M"):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    raise ValueError(f"无法解析时间: {s!r}")


def week_bucket(d):
    """该日期所在周的周一，作为周的桶 id。"""
    monday = d - timedelta(days=d.weekday())
    return monday.strftime("%Y-%m-%d")


def month_bucket(d):
    return d.strftime("%Y-%m")


def year_bucket(d):
    return d.strftime("%Y")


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
                "{\"type\":\"state|flow|fact\",\"keywords\":[\"关键词\"],\"time_hint\":\"时间提示\","
                "\"include_expired\":false}。\n"
                "state=问当前属性/偏好（住哪、电话多少、喜欢什么、对什么过敏）；"
                "flow=问近期发生的过程（上周退货怎样了、最近查过什么物流）；"
                "fact=问历史事实（哪年买了什么、某年发生了什么）。\n"
                "keywords 填 1~3 个用于检索的实词（去停用词）。\n"
                "time_hint 只填相对时间词（如 一年前/半年前/上个月/上周/最近），问题没提时间就填空字符串，"
                "绝对不要推算或输出具体日期。\n"
                "include_expired：只有当用户明确要查「过期的/ archived 的/不再用的/之前的旧记录」时才填 true，"
                "一般问题（含问历史事实）都填 false。\n"
                "示例：「用户一年前买了什么耳机？」→ {\"type\":\"fact\",\"keywords\":[\"耳机\",\"购买\"],"
                "\"time_hint\":\"一年前\",\"include_expired\":false}。"
                "「查一下我之前过期的地址」→ {\"type\":\"fact\",\"keywords\":[\"地址\"],"
                "\"time_hint\":\"\",\"include_expired\":true}。\n"
                "只输出 JSON。")

# 显式要查过期/归档记录的关键词兜底（路由模型漏填时补充）
EXPIRED_HINT_RE = re.compile(r"过期|已失效|不再用|旧的|旧记录|归档|archived|历史版本|之前那条旧|作废的")

ANSWER_SYSTEM = ("你是记忆问答助手。根据检索到的记忆回答用户问题。\n"
                 "要求：若有多条相关记忆，请综合列出（例如用户买过的电子产品可能有多件），不要只挑一条；"
                 "严格依据给出的记忆回答，不要编造记忆里没有的内容；记忆不足则明确说「没有找到相关记录」。")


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
    if dec in ("UPDATE", "DELETE"):
        # 模型输出的是字符串，这里换回对应的整数行 id；对不上视为解析失败，回退 ADD
        hit = [v for v in valid_ids if str(v) == tid]
        if not hit:
            return None, None, None
        tid = hit[0]
    return dec, tid, str(obj.get("content") or "").strip() or None


def llm_decide(llm, item, old_facts, sims):
    """冲突时调用 LLM 做 ADD/UPDATE/DELETE/NOOP；异常或解析失败返回 None（回退规则）。"""
    lines = []
    for f, sim in zip(old_facts, sims):
        lines.append(f"- id={f['id']} 相似度={sim:.2f} 日期={f.get('happened_at') or ''} "
                     f"内容={f.get('content') or ''}")
    user = (f"新事实：relation={item[1] or ''}，object={item[2] or ''}，日期={item[3]}，内容：{item[4]}\n\n"
            f"语义相近的旧记忆（按相似度降序）：\n" + "\n".join(lines))
    try:
        raw = llm.chat(DECISION_SYSTEM, user, max_tokens=256)
    except Exception as e:
        print(f"    [警告] LLM 决策调用失败（{e}），本条按规则新增")
        return None
    dec, tid, merged = parse_decision(raw, [f["id"] for f in old_facts])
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
def fact_fingerprint(user_id, relation, happened_at, content):
    """事实的内容指纹：由「用户 + 日期 + 归一化槽位 + 正文」哈希得到，正文变了指纹就变。

    与行 id 的分工：行 id 标识这一行，指纹标识这段内容。同一用户下相同内容只写一条，
    靠的就是指纹上的唯一索引；而实体索引、矛盾对认的都是行 id，不受内容改写影响。
    """
    topic, sub = normalize_slot("购物记录", relation or "", content, "fact")
    # fact 的子主题优先跟 relation 走（购买/退货/退款/换货）
    if relation and relation in ("购买", "退货", "退款", "换货"):
        sub = relation
    return stable_id("F", user_id, happened_at, topic, sub, content)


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
            # importance 三路合并（LLM 打分 > 规则兜底 > 手动，手动在写入后经 set_fact_importance 覆盖）。
            # 内容指纹不在这里算：它按最终入库的正文计算，见下方 fact_fingerprint
            importance, imp_src = merge_importance(it.get("importance"), rule_importance(content), None)
            facts_to_embed.append((it.get("subject") or "用户", relation,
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
        vectors = [None] * len(facts_to_embed) if offline else llm.embed([f[4] for f in facts_to_embed])
        existing_vecs = {} if offline else db.get_fact_vectors(user_id)  # {行 id: 向量}，含本批已写入的，避免批内重复
        decisions = {"ADD": 0, "UPDATE": 0, "DELETE": 0, "NOOP": 0,
                     "rule_skip": 0, "conflict": 0, "fallback": 0}
        for item, vec in zip(facts_to_embed, vectors):
            subject, relation, obj, hd, content, importance, imp_src = item
            near = []
            if not offline and vec is not None and existing_vecs:
                ranked = sorted(((cosine(vec, ev), old_id) for old_id, ev in existing_vecs.items()),
                                reverse=True)
                # 规则层：几乎完全一样 -> 老规则跳过，不浪费 LLM 调用
                if ranked and ranked[0][0] >= DEDUP_THRESHOLD:
                    decisions["rule_skip"] += 1
                    continue
                # 冲突区：相似度落在 [CONFLICT_THRESHOLD, DEDUP_THRESHOLD)
                near = [(old_id, s) for s, old_id in ranked if s >= CONFLICT_THRESHOLD][:DECISION_TOPK]
            result = None
            if near and LLM_DECISION_ENABLED and not offline:
                old_facts = db.get_fact_by_ids([old_id for old_id, _ in near])
                by_id = {f["id"]: f for f in old_facts}
                keep = [(old_id, s) for old_id, s in near if old_id in by_id]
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
                # 行 id 不变，内容指纹按改写后的正文重算
                db.update_fact(user_id, tid, subject, relation, obj, hd, merged_content, vec,
                               importance, dec_src,
                               fingerprint=fact_fingerprint(user_id, relation, hd, merged_content))
                db.remove_conflicts_of(user_id, tid)   # 合并后不再是冲突态
                if vec is not None:
                    existing_vecs[tid] = vec
                decisions["UPDATE"] += 1
                continue
            new_id = db.insert_fact(
                user_id, fact_fingerprint(user_id, relation, hd, merged_content), subject, relation,
                obj, hd, merged_content, vec, hd, importance,
                "decision" if (result is not None and imp_src in (None, "llm", "rule")) else imp_src)
            if vec is not None and new_id is not None:
                existing_vecs[new_id] = vec
            # 矛盾对维护：新事实与保留下来的相似旧事实若含否定词，登记为冲突（供 Interference 惩罚）
            if near and new_id is not None:
                old_texts = db.get_fact_by_ids([o for o, _ in near])
                for old in old_texts:
                    old_content = old.get("content") or ""
                    if (CONTRADICTION_RE.search(merged_content) or CONTRADICTION_RE.search(old_content)):
                        db.add_conflict(user_id, new_id, old["id"], now=end_dt)
            decisions["ADD"] += 1
        out["decisions"] = decisions

    # 事件热层：保留本次摘要要点原文（供后续上卷）
    # id 带 4 位随机后缀：同一秒内的多次 flush（极速连续 remember）不会撞 id
    eid = f"E-{end_dt.strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:4]}"
    db.insert_event(user_id, eid, "hot", bucket, points, happened)

    # 滚动摘要：后台异步增量更新（不阻塞写入链路，失败不影响主流程）
    # 离线模式下没有可用 LLM，摘要必然失败，直接跳过避免无意义的告警。
    if not offline:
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


def search_facts(db, llm, user_id, question, keywords, offline, now=None, include_expired=False):
    """事实多路检索：关键词 + 向量 → RRF 融合 → recency boost。

    返回按融合分（含时间衰减）降序的 fact 列表。
    include_expired=False（默认）时四个召回入口都不返回已过期事实；True 时活跃+过期一起召回。
    """
    facts = {}   # 行 id -> fact dict
    sims = {}    # 行 id -> 向量余弦（供 utility 的相关性项使用）

    # 1) keyword 路：BM25（IDF 加权 + 轻量分词，替代 LIKE 命中计数）
    all_facts = db.get_all_facts(user_id, include_expired=include_expired)
    for f in all_facts:
        facts[f["id"]] = f
    qtext = " ".join([question] + [k for k in (keywords or []) if k])
    kw_rank = [fid for fid, _ in bm25_search(all_facts, qtext)]

    # 2) vector 路：按余弦相似度降序排名
    vec_rank = []
    if not offline:
        try:
            qvec = llm.embed([question])[0]
            vecs = db.get_fact_vectors(user_id, include_expired=include_expired)
            scored = sorted(((cosine(qvec, v), fid) for fid, v in vecs.items()), reverse=True)
            for sim, fid in scored:
                if sim < SIM_THRESHOLD:
                    break
                if fid not in facts:
                    # 向量路补齐详情：同样要遵守过期开关（fid 已在上一步的向量集里，理论上不会漏）
                    extra = " AND expired_at IS NULL" if not include_expired else ""
                    facts[fid] = dict(db.conn.execute(
                        f"SELECT * FROM event_chronicle WHERE id=?{extra}", (fid,)).fetchone())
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
                rows = db.get_fact_by_ids([fid], include_expired=include_expired)
                if rows:
                    facts[fid] = rows[0]
                else:
                    continue   # 取不到详情（如已过期被挡）-> 不进排名，否则融合时会 KeyError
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
        if RETENTION_ENABLED and now is not None:   # 保持度（可选组件，关闭时跳过）
            s *= retention_boost(f, now)
        scored_facts.append((s, f))
    scored_facts.sort(key=lambda x: -x[0])
    return [f for _, f in scored_facts]


def ask(db, llm, user_id, question, offline, include_expired=None):
    """意图路由 -> 检索 -> 归纳。

    include_expired=None（默认）时自动识别：路由字段或问题命中「过期/归档」等词则开启；
    显式传 True/False 则覆盖自动识别。
    """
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
    # 过期可见性：显式参数优先；否则路由字段或问题文本命中关键词则开启
    if include_expired is None:
        include_expired = bool(route.get("include_expired")) or bool(EXPIRED_HINT_RE.search(question))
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
        facts = search_facts(db, llm, user_id, question, keywords, offline, now=search_now,
                             include_expired=include_expired)
        tr = parse_time_hint(time_hint, now)
        if tr:
            start, end = tr
            facts = [f for f in facts if start <= f["happened_at"] <= end]
        # 事实检索为空但带时间意图 -> 多为「一年前住哪」这类状态历史查询被误路由成 fact，兜底用历史快照
        if not facts and hist_memories:
            memories.extend(hist_memories)
        # 可选 reranker：候选多于 1 条时用 cross-encoder 精排（MEM_RERANKER=cross-encoder，留空关闭；本地模型，离线模式同样可用）
        if len(facts) > 1:
            try:
                facts = rerank(question, facts)
            except Exception as e:
                print(f"    [警告] 重排失败，回退融合排序：{e}")
        # 访问回写：被采用进答案的 top 结果 +1。保持度组件开启时由 touch_fact 一并写
        # （避免重复计数），否则由 touch_access 写；Frequency/Utility 不依赖保持度组件。
        if not offline and now and facts:
            accessed_at = now.strftime("%Y-%m-%d")
            touched = set()
            if RETENTION_ENABLED:
                for f in facts[:TOUCH_TOPK]:
                    base, last, acc, tier = touch_retention(f, now)
                    db.touch_fact(user_id, f["id"], base, last, acc, tier, accessed_at=accessed_at)
                    touched.add(f["id"])
            if FREQUENCY_ON or UTILITY_ON:
                for f in facts[:TOUCH_TOPK]:
                    if f["id"] not in touched:
                        db.touch_access(user_id, f["id"], accessed_at)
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


# ---------------------------------------------------------------- 环境读取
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
