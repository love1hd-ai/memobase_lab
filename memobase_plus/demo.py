# -*- coding: utf-8 -*-
"""Memobase 记忆压缩流程复刻（精简版，终端实时演示）

流程：
  对话写入缓冲区 -> 攒够一批 -> ① 摘要 -> ② 抽取 -> ③ 合并 -> ④ 整理 -> ⑤ 再摘要
  -> 写入画像（主题/子主题/内容）和事件时间线

用法：
  python3 demo.py                 离线演示：不调用模型，用内置规则模拟每一步输出
  python3 demo.py --llm           真实调用模型（OpenAI 兼容接口），流式输出
                                      密钥、接口、模型依次读环境变量：
                                      LLM_API_KEY / OPENAI_API_KEY
                                      LLM_BASE_URL / OPENAI_API_BASE / OPENAI_BASE_URL
                                      LLM_MODEL / OPENAI_API_MODEL / OPENAI_MODEL
  可选参数：--limit 20   只跑前 20 段对话
            --buffer 1024  缓冲区 token 阈值
            --speed 0.4   每写入一段对话后的停顿秒数
            --strict      只允许配置里列出的主题/子主题
            --no-stream   不打印模型原始输出，只看解析结果
"""
import argparse
import ast
import difflib
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path

# 模拟对话生成脚本在 tmp/ 下
sys.path.insert(0, str(Path(__file__).resolve().parent / "tmp"))
import mock_chats  # noqa: E402

HERE = Path(__file__).parent
SEP = "::"  # 对应 Memobase 的 llm_tab_separator

# 与 Memobase 一致的默认参数
MAX_BUFFER_TOKENS = 1024        # 缓冲区超过这个数就触发一次处理
MAX_PROCESS_TOKENS = 16384      # 单次处理最多带这么多 token 的对话（超出时丢弃最早的）
MAX_PROFILE_SUBTOPICS = 15      # 一个主题下子主题超过这个数就触发“整理”
MAX_PRE_PROFILE_TOKEN_SIZE = 128  # 单条画像超过这个数就触发“再摘要”
TAB = "::"

# ---------------------------------------------------------------- 主题配置（可按业务改写）
# (主题, 简介, [(子主题, 简介, 更新要求)])
TOPICS = [
    ("基本信息", "", [("称呼", "", ""), ("性别", "", "")]),
    ("联系方式", "", [("电话", "用户的联系电话", "只保留最新的号码"),
                     ("收货地址", "", "只保留最新的地址"),
                     ("所在城市", "", "只保留最新的城市")]),
    ("家庭情况", "", [("成员", "", ""), ("宠物", "", "")]),
    ("健康状况", "", [("过敏", "", "")]),
    ("工作与作息", "", [("作息习惯", "", ""), ("通勤习惯", "", "")]),
    ("消费偏好", "", [("品牌偏好", "", ""), ("预算区间", "", ""),
                     ("喜欢的颜色", "", ""), ("尺码", "", "只保留最新的尺码")]),
    ("兴趣爱好", "", [("运动", "", ""), ("电子产品", "", ""), ("家居", "", "")]),
    ("物流偏好", "", [("快递偏好", "", ""), ("配送时间", "", "")]),
    ("售后偏好", "", [("退换货偏好", "", ""), ("发票需求", "", "")]),
]

EXCLUDE_MEMOS = ["无", "未提及", "不清楚", "用户未提及", "对话未提及", "未知", "不详",
                 "没有提到", "没有说明", "无法确定", "无相关内容", "未明确提及",
                 "none", "unknown", "not mentioned", "unclear", "n/a", "no information"]

# ---------------------------------------------------------------- 提示词（取自 Memobase 中文版，分隔符换成 ::）
SUMMARY_PROMPT = """你是一位从聊天记录中记录个人信息、日程安排和事件的专家。
你将获得用户和助手之间的对话内容。

## 要求
- 你需要列出用户信息和日程安排
- {additional_requirements}
- 如果用户事件/日程有具体的提及时间或者事件发生的时间。根据消息中的[TIME]在你提取的事件和日程中补充相关的时间信息。例如：
    输入: `[2024/04/30] user: 我昨天买了一辆新车！`
    输出: `用户买了一辆新车[提及于 2024/04/30, 买车在2024/04/29]。`
    输入: `[2024/04/30] user: 我4年前买了一辆车！`
    输出: `用户买了一辆车[提及于 2024/04/30, 买车在2020]。`
    输入: `[2024/04/30] user: 我上周买了一辆新车！`
    输出: `用户买了一辆新车[提及于 2024/04/30, 买车在2024/04/30之前一周]。`
    输入: `[...] user: 我上周买了一辆新车！`
    输出: `用户买了一辆新车。`
    说明: 因为你不知道具体日期，所以不要附加任何日期是错误的答案。

### 重要信息
以下是你应该从聊天中记录的主题/子主题。
<topics>
{topics}
</topics>
以下是你应该从聊天中记录的重要属性。
<attributes>
{attributes}
</attributes>

## 输入格式
### 已记录
你会收到一系列的已记录信息，你留意需要记录可能和已记录信息相关的信息。
已记录信息的组织形式如下:
- TOPIC::SUBTOPIC::CONTENT... // maybe truncated

### 输入对话
你将收到用户和助手之间的对话。对话格式为：
- [TIME] NAME: MESSAGE
其中NAME是ALIAS(ROLE)或仅ROLE，当ALIAS可用时，使用ALIAS来指代用户/助手。
MESSAGE是对话内容。
TIME是此消息发生的时间，因此你需要根据TIME转换消息中的日期信息（如有必要）。

## 输出格式
请使用Markdown无序列表格式输出你的记录结果。
例如：
```
- Jack画了一幅关于他孩子们的画。[提及于 2023/1/23] // event
- 用户的昵称是Jack，助手是Melinda。[提及于 2023/1/23] // info
- Jack提到他在Memobase工作，是一名软件工程师。[提及于 2023/1/23] // info
- Jack计划去健身房。[提及于 2023/1/23，计划定在 2023/1/24] // schedule
...
```
始终添加你记录的具体提及时间，如果可能的话也要添加事件发生时间。
记住，确保你的记录是纯正和简洁的，任何时间信息都应该移动到[TIME INFO]块中。

## 内容要求
- 你需要列出用户信息和日程安排
- {additional_requirements}

现在请执行你的任务。"""

EXTRACT_PROMPT = """你是一位专业的心理学家。
你的责任是仔细阅读用户的备忘录并以结构化的格式提取用户的重要信息。
然后提取相关且重要的事实、用户偏好，这些信息将有助于评估用户的状态。
你不仅要提取明确陈述的信息，还要推断对话中隐含的信息。
你要使用与用户输入相同的语言来记录这些事实。

## 格式
### 输入
#### 主题建议
你会得到一些需要重点收集和提取的“用户相关”的主题和子主题。
不要收集与用户自身没有关系的主题，会造成混淆。
比如如果备忘录里提到了别人的职位，不要生成一个"工作::职位"的主题，这样会造成信息的混淆。除非是用户提到了自己的工作
如果你认为有必要，可以创建自己的主题/子主题，除非用户明确要求不要创建新的主题/子主题。

#### 已有的主题
你会得到用户已经与助手分享的主题和子主题。
如果对话中再次提到相同的主题/子主题，请考虑使用相同的主题/子主题。

#### 备忘录
你将收到一份用户的备忘录（Markdown格式），其中包含用户信息、事件、偏好等。
这些备忘录是从用户和助手的对话中总结出来的。

### 输出
#### 思考
你需要思考什么主题是可以从备忘录中提取出来的，或者可以推断出什么
#### 画像提取
在你的思考之后，你需要从备忘录中提取事实和偏好，并按顺序列出：
- TOPIC::SUB_TOPIC::MEMO
例如：
- 基本信息::姓名::melinda
- 工作::职称::软件工程师

每行代表一个事实或偏好，包含：
1. TOPIC: 主题，表示该偏好的类别
2. SUB_TOPIC: 详细主题，表示该偏好的具体类别
3. MEMO: 提取的用户相关信息、事实或偏好. MEMO中涉及到时间信息，请使用[...]来表示。
这些元素应以 `::` 分隔，每行应以 `\\n` 分隔，并以 "- " 开头。
如果思考后发现没有可以提取的，这部分不生成即可

最终输出模版如下：
```
POSSIBLE TOPICS THINKING
---
- TOPIC::SUB_TOPIC::MEMO
- ...
```

## 主题抽取示例
以下是一些示例：
{examples}
请按上述格式返回事实和偏好。

#### 主题建议
以下是你应该重点收集和提取的主题和子主题列表：
{topic_examples}

请记住以下几点：
- 如果用户提到时间敏感的信息，试图推理出具体的日期。
- 当可能时，请使用具体日期，而不是使用"今天"或"昨天"等相对时间。
- 如果在以下对话中没有找到任何相关信息，可以返回空列表。
- 确保按照格式和示例部分中提到的格式返回响应。
- 你应该推断对话中隐含的内容，而不仅仅是明确陈述的内容。
- 将所有与该主题/子主题相关的内容放在一个元素中，不要重复。
- 备忘录中会有两种时间，一种是这个备忘录被记录的时间，一种是备忘录中的事件发生的时间, 两种时间都很重要，不要混淆了, 你需要正确的提取时间信息并且在相关的memo后使用时间表示[...]
- 只提取有实际值的属性，如果用户没有提供任何值，请不要提取。

现在开始执行你的任务。
以下是用户的备忘录。你需要从中提取/推断相关的事实和偏好，并按上述格式返回。
你应该检测用户输入的语言，并用相同的语言记录事实。"""

MERGE_PROMPT = """你负责用户的备忘录的维护。
你的工作是判断新的补充信息如何与当前备忘录合并。
用户会提供一系列备忘录的主题/子主题，以及会提供主题描述和特定的更新要求(可能为空)。
对于每条补充信息，你应该判断新的补充信息是直接添加，还是更新当前对应的备忘录，或者放弃合并。

## 输入格式
```
{{
    "memo_id": "1",
    "new_info": "",
    "current_memo": "",
    "topic": "",
    "subtopic": "",
    "topic_description": "",
    "update_instruction": "",
}}
{{
    "memo_id": "2",
    ...
}}
...
```
当进行每条备忘录的判断的时候，你需要思考是否其符合主题以及更新描述

以下是你的输出动作：
1. 直接添加：如果补充信息带来了新的信息，你应该直接添加。如果当前备忘录为空的话，你应该直接添加补充信息。
2. 更新备忘录：如果补充信息与当前备忘录有冲突或者你需要修改当前备忘录才能更好的体现当前的信息，你应该更新备忘录。
3. 放弃合并：如果补充信息本身没有价值，或者信息已经被当前备忘录完全包含了，或者不符合当前备忘录的内容要求，你应该放弃合并。

## 思考
在你输出动作之前，你需要先思考如下的内容：
1. 补充信息是否符合备忘录的主题描述
    1.1. 如果不符合的话，判断是否可以从补充信息中修改得到符合备忘录要求的内容，然后处理你修改后的补充信息
    1.2. 如果无法通过修改补充信息使其满足主题描述，你应该放弃合并
3. 符合当前备忘录要求的补充信息，你需要参考上面的描述进行输出动作的判断
4. 如果选择更新备忘录的话，同时思考下是否当前备忘录有其余的部分可以精简或者去除。

额外情况：
1. 当前备忘录可能为空，在这个情况下，思考1之后如果可以得到符合要求的补充信息，直接添加即可
2. 如果更新要求不为空，你需要参考用户的更新要求进行思考

## 输出动作
假设你正在处理第N个补充信息(memo_id=N)，你应该进行如下的判断:
### 直接添加
```
N. APPEND::APPEND
```
如果选择直接添加，直接输出`APPEND`单词即可，不需要复述内容
### 更新备忘录
```
N. UPDATE::[UPDATED_MEMO]
```
在`[UPDATED_MEMO]`中，你需要重新写出更新后完整的当前备忘录
### 放弃合并
```
N. ABORT::ABORT
```
如果选择放弃合并，直接输出`ABORT`单词即可，不需要复述内容

## 输出模版
根据上述说明，你的输出应该是如下的模版

THOUGHT
---
1. ACTION::...
2. ACTION::...

其中:
- `THOUGHT`是你的思考过程
- 思考和Action之间使用`---`隔开
- `N. ACTION::...`是你对于第N个补充信息的操作(memo_id=N)

## 举例
### 输入举例
{{
    "memo_id": "1",
    "new_info": "准备期末考试[提及于2025/06/01]",
    "current_memo": "准备期中考试[提及于2025/04/01]",
    "topic": "学习",
    "subtopic": "考试目标",
    "update_instruction": "每次更新目标时，需要考虑是否有已经过时或者冲突的目标，并进行删除",
}}
{{
    "memo_id": "2",
    "new_info": "使用多邻国自学日语中",
    "current_memo": "",
    "topic": "学习",
    "subtopic": "使用软件",
}}
{{
    "memo_id": "3",
    "new_info": "用户喜欢吃火锅",
    "current_memo": "",
    "topic": "兴趣",
    "subtopic": "运动",
}}

### 输出举例
```
补充信息中提到了用户当前的学习目标是准备期末考试，当前主题描述记录的是用户的学习目标，符合要求。同时注意到期末考试和期中考试的冲突，所以需要移除期中考试的目标，更新为期末考试。
同时用户提到了他正在使用多邻国进行语言的学习，符合学习软件的需求，由于id为2的补充信息中当前备忘录为空，直接添加即可。
喜欢吃火锅并不属于兴趣/学习的爱好，也无法从这个信息中得到他潜在的爱好，所以放弃合并。
---
1. UPDATE::准备期末考试中[提及于2025/06/01];
2. APPEND::APPEND
3. ABORT::ABORT
```

你需要遵循以下要求：
- 严格遵守正确的输出格式。
- 确保更新后备忘录不超过5句话。始终保持简洁并输出备忘录的要点。
- 永远不要编造输入中未提到的内容。
- 保留新旧备忘录中的时间标注（例如： XXX[提及于 2025/05/05, 发生于 2022]）。
- 如果决定更新，确保最终备忘录简洁且没有冗余信息。（例如："User is sad; User's mood is sad" == "User is sad"）

以上就是全部内容，现在执行你的工作。"""

EXTRACT_EXAMPLES = """<example>
<input>- 用户向助手问好。
</input>
<output>
NONE
</output>
</example>

<example>
<input>
- 用户最喜欢的电影是《盗梦空间》和《星际穿越》 [提及于2025/01/01]
- 用户最喜欢的电影是《信条》 [提及于2025/01/02]
</input>
<output>
- 兴趣爱好::电影::《盗梦空间》、《星际穿越》[提及于2025/01/01]；最喜欢的是《信条》[提及于2025/01/02]
- 兴趣爱好::电影导演::用户似乎是克里斯托弗·诺兰的忠实粉丝
</output>
</example>"""

ORGANIZE_PROMPT = """You will organize memos for user.
The memos are in the same given topic.
You will be given the current messy/too many memos with corresponding sub_topics.
You need to re-organize the memos into no more than {max_subtopics} sub_topics:
- You can discard some memos if they're not relevant to the topic.
- You can merge some memos into one sub_topic if they're related to the same topic.
- You can create new sub_topics if you find it necessary.
- The final result should have no more than {max_subtopics} sub_topics.

## Topics you should be aware of
Below are some sub_topics you can refer to:
{user_profile_topics}
Try to merge the memos into the above sub_topics first, you can create new sub_topics if you find it necessary.

## Formatting
### Input
You will receive a list of memos with sub_topics. The format of the memos is:
topic: TOPIC
- SUBTOPIC::MEMO
- ...
The main topic is TOPIC, and the following lines are the sub_topics: SUBTOPIC is the sub_topic of the memo, and MEMO is the content of the memo.

### Output
You need to re-organize the memos into no more than {max_subtopics} sub_topics:
- NEW_SUB_TOPIC::MEMO

For each line is a new memo of user, containing:
1. NEW_SUB_TOPIC: the new sub_topic of the memo
2. MEMO: the content of the memo
those elements should be separated by `::` and each line should be separated by `\\n` and started with "- ".

Remember the following:
- The final result should have no more than {max_subtopics} sub_topics.
- You can discard some memos if they're not relevant to the topic.
- Prioritize the most important subtopics at the front."""

RESUMMARY_PROMPT = """You are given a user profile with some information about the user.
Extract high-level preference from the profile

## Requirement
- Extract high-level preference from the profile
- The preference should be the most important and representative preference of the user.
  For example, the original perference is "user likes Chocolate[mentioned in 2023/1/23], Ice cream, Cake, Cookies, Brownies[mentioned in 2023/1/24]...", then your extraction should be "user maybe likes sweet food(cake/cookies...)".
- The preference should be concise and clear."""

EVENT_THEME_REQUIREMENT = "Focus on the user's infos, not its instructions."


# ---------------------------------------------------------------- 小工具
def unify(text):
    """对应 Memobase 的 attribute_unify：统一大小写，便于把主题名当字典键。"""
    return text.strip().lower().replace(" ", "_")


def est_tokens(text):
    """token 数的粗略估算：汉字算 1 个，英文单词算 1 个。"""
    cjk = sum(1 for ch in text if ord(ch) > 0x2E7F)
    return cjk + len(re.findall(r"[A-Za-z0-9_]+", text))


def truncate_string(text, max_tokens):
    out, n, in_word = [], 0, False
    for ch in text:
        out.append(ch)
        is_cjk, is_word_char = ord(ch) > 0x2E7F, ch.isascii() and ch.isalnum()
        if is_cjk or (is_word_char and not in_word):
            n += 1
        in_word = is_word_char
        if n > max_tokens:
            return "".join(out[:-1]) + "..."
    return text


def short(text, n=28):
    text = text.replace("\n", " ")
    return text if len(text) <= n else text[:n] + "…"


def meaningful(memo):
    """内容是“无/未提及”之类的，视为没有信息。"""
    return not difflib.get_close_matches(memo.strip().lower(), EXCLUDE_MEMOS)


def format_topics():
    lines = []
    for topic, desc, subs in TOPICS:
        lines.append(f"- {topic}" + (f" ({desc})" if desc else ""))
        lines += [f"  - {name}" + (f"({d})" if d else "") for name, d, _ in subs]
    return "\n".join(lines) + "\n..."


def topic_subs(topic):
    """某个主题下配置的子主题名，整理步骤用作参考。"""
    for t, _, subs in TOPICS:
        if unify(t) == topic:
            return [name for name, _, _ in subs]
    return []


def slot_meta(topic, sub_topic):
    for t, tdesc, subs in TOPICS:
        if unify(t) == topic:
            for name, desc, update in subs:
                if unify(name) == sub_topic:
                    return tdesc, desc, update
    return "", "", ""


def blob_text(session):
    lines = []
    for m in session["messages"]:
        name = f'{m["alias"]}({m["role"]})' if m.get("alias") else m["role"]
        lines.append(f'[{session["created_at"]}] {name}: {m["content"]}')
    return "\n".join(lines)


def bar(current, total, width=10):
    filled = min(width, int(width * current / total))
    return "█" * filled + "░" * (width - filled)


class Ui:
    """终端配色。输出被重定向到文件时自动关闭颜色。"""

    def __init__(self):
        self.on = sys.stdout.isatty()

    def paint(self, code, text):
        return f"\033[{code}m{text}\033[0m" if self.on else text

    def bold(self, s):
        return self.paint("1", s)

    def dim(self, s):
        return self.paint("2", s)

    def red(self, s):
        return self.paint("31", s)

    def green(self, s):
        return self.paint("32", s)

    def yellow(self, s):
        return self.paint("33", s)

    def blue(self, s):
        return self.paint("34", s)

    def cyan(self, s):
        return self.paint("36", s)


UI = Ui()
STATS = {"calls": 0, "in_tokens": 0, "out_tokens": 0, "flushes": 0}
TRACE = []


# ---------------------------------------------------------------- 模型调用
class OpenAICompatLLM:
    """OpenAI 兼容接口，流式返回。"""

    def __init__(self, api_key, base_url, model):
        self.api_key, self.base_url, self.model = api_key, base_url.rstrip("/"), model

    def complete(self, stage, system, user):
        body = json.dumps({
            "model": self.model,
            "messages": [{"role": "system", "content": system},
                         {"role": "user", "content": user}],
            "temperature": 0.2,
            "max_tokens": 2048,
            "stream": True,
        }).encode("utf-8")
        req = urllib.request.Request(
            self.base_url + "/chat/completions", data=body,
            headers={"Content-Type": "application/json",
                     "Authorization": f"Bearer {self.api_key}"})
        with urllib.request.urlopen(req, timeout=180) as resp:
            for raw in resp:
                line = raw.decode("utf-8", "ignore").strip()
                if not line.startswith("data:"):
                    continue
                data = line[5:].strip()
                if data == "[DONE]":
                    break
                try:
                    delta = json.loads(data)["choices"][0]["delta"]
                except (ValueError, KeyError, IndexError):
                    continue
                if delta.get("content"):
                    yield delta["content"]


class OfflineLLM:
    """离线演示用的替身：不调用模型，用关键词规则生成每一步的输出。
    只用来走通流程，输出质量不代表真实模型的效果。"""

    def complete(self, stage, system, user):
        if stage == "summary":
            yield from self._summary(user)
        elif stage == "extract":
            yield from self._extract(user)
        elif stage == "merge":
            yield from self._merge(user)
        elif stage == "organize":
            for line in [l for l in user.split("\n") if l.startswith("- ")][:8]:
                yield line + "\n"
        elif stage == "resummary":
            clauses = [c.strip() for c in re.split(r"[;；]", re.sub(r"\[[^\]]*\]", "", user)) if c.strip()]
            yield "；".join(clauses[:3]) + " 等" if len(clauses) > 3 else user

    @staticmethod
    def _summary(user):
        chat = user.split("### 输入对话", 1)[-1]
        for line in chat.split("\n"):
            m = re.match(r"\[(\d{4}/\d{2}/\d{2})[^\]]*\] user: (.+)", line.strip())
            if not m:
                continue
            date, content = m.groups()
            if re.fullmatch(r"(你好|在吗|谢谢|好的?|行|确认|嗯)(尽快吧)?[!！。?]?", content.strip()):
                continue
            when = f"提及于 {date}"
            if "昨天" in content:
                when += ", 发生于 " + (datetime.strptime(date, "%Y/%m/%d") - timedelta(days=1)).strftime("%Y/%m/%d")
            yield f"- {content.strip()}[{when}]\n"

    RULES = [
        ("电话", "联系方式", "电话"), ("地址", "联系方式", "收货地址"),
        ("住在", "联系方式", "所在城市"), ("我叫", "基本信息", "称呼"),
        ("猫", "家庭情况", "宠物"), ("女儿", "家庭情况", "成员"),
        ("过敏", "健康状况", "过敏"), ("周末", "工作与作息", "作息习惯"),
        ("地铁", "工作与作息", "通勤习惯"), ("小米", "消费偏好", "品牌偏好"),
        ("预算", "消费偏好", "预算区间"), ("色的东西", "消费偏好", "喜欢的颜色"),
        ("码", "消费偏好", "尺码"), ("跑步", "兴趣爱好", "运动"),
        ("顺丰", "物流偏好", "快递偏好"), ("换新", "售后偏好", "退换货偏好"),
        ("发票", "售后偏好", "发票需求"), ("订单", "订单记录", "最近订单"),
    ]

    @classmethod
    def _extract(cls, user):
        yield "思考：从备忘录中找出与用户本人有关的信息。\n---\n"
        memo_text = user.split("#### 备忘录", 1)[-1]
        for line in memo_text.split("\n"):
            if not line.startswith("- "):
                continue
            memo = re.sub(r"\[[^\]]*\]", "", line[2:]).strip()
            # 每个句子最多归到一个槽位
            for clause in [c.strip() for c in memo.split("。") if c.strip()]:
                for keyword, topic, sub in cls.RULES:
                    if keyword in clause:
                        yield f"- {topic}{SEP}{sub}{SEP}{clause}\n"
                        break

    @staticmethod
    def _merge(user):
        memos = ast.literal_eval(user.strip())
        yield "思考：新信息与当前备忘录是否冲突。\n---\n"
        for m in memos:
            new, current = m["new_info"], m["current_memo"]
            plain = re.sub(r"\[[^\]]*\]", "", new).strip()
            if not current:
                action = f"APPEND{SEP}APPEND"
            elif all(c.strip() in current for c in re.split(r"[;；。]", plain) if c.strip()):
                action = f"ABORT{SEP}ABORT"
            elif m["update_instruction"]:
                action = f"UPDATE{SEP}{new}"
            else:
                action = f"APPEND{SEP}APPEND"
            yield f'{m["memo_id"]}. {action}\n'


def call(stage, title, system, user, llm, show_stream):
    """调用一次模型：实时打印输出，同时记入追溯记录。"""
    STATS["calls"] += 1
    STATS["in_tokens"] += est_tokens(system) + est_tokens(user)
    print(UI.bold(UI.cyan(f"  {title}")))
    TRACE.append(f"\n### {title}\n\n系统提示词：\n```\n{system}\n```\n\n输入：\n```\n{user}\n```\n\n输出：\n```\n")
    chunks = []
    started = False
    for chunk in llm.complete(stage, system, user):
        if show_stream and not started:  # 等接口有响应了再画边框，报错时不会留下半截框
            print(UI.dim("  ┌ 模型输出" + "─" * 40))
            sys.stdout.write(UI.dim("  │ "))
            started = True
        chunks.append(chunk)
        if show_stream:
            sys.stdout.write(chunk.replace("\n", "\n" + UI.dim("  │ ")))
            sys.stdout.flush()
    text = "".join(chunks)
    if started:
        sys.stdout.write("\n" + UI.dim("  └" + "─" * 48) + "\n")
    STATS["out_tokens"] += est_tokens(text)
    TRACE[-1] += text + "\n```\n"
    return text


# ---------------------------------------------------------------- 画像存储
class Memory:
    """一个用户的画像和事件时间线。画像按（主题, 子主题）存，一个槽位一条内容。"""

    def __init__(self):
        self.profiles = {}   # (topic, sub_topic) -> {topic, sub_topic, content, updated_at, update_hits}
        self.events = []     # [{time, event_tip}]
        self.flush_count = 0

    def snapshot(self):
        return list(self.profiles.values())

    def already_recorded(self):
        """给摘要步骤看的“已记录”清单：每个槽位只露出前 5 个 token。"""
        rows = [f"- {p['topic']}{SEP}{p['sub_topic']}{SEP}{truncate_string(p['content'], 5)}"
                for p in sorted(self.snapshot(), key=lambda p: (unify(p["topic"]), unify(p["sub_topic"])))]
        return "\n".join(rows)

    def print_snapshot(self):
        current = None
        for p in sorted(self.snapshot(), key=lambda p: (unify(p["topic"]), unify(p["sub_topic"]))):
            if p["topic"] != current:
                current = p["topic"]
                print(UI.bold(f"  {current}"))
            hits = f"，更新 {p['update_hits']} 次" if p["update_hits"] else ""
            print(f"    {p['sub_topic']}: {p['content']}{UI.dim('  [' + p['updated_at'] + hits + ']')}")

    def save(self, folder):
        folder.mkdir(parents=True, exist_ok=True)
        profile = {}
        for p in self.snapshot():
            profile.setdefault(p["topic"], {})[p["sub_topic"]] = p["content"]
        (folder / "profile.json").write_text(
            json.dumps(profile, ensure_ascii=False, indent=2), encoding="utf-8")
        with open(folder / "events.jsonl", "w", encoding="utf-8") as f:
            for e in self.events:
                f.write(json.dumps(e, ensure_ascii=False) + "\n")


# ---------------------------------------------------------------- 解析（与 Memobase 一致）
def parse_facts(text):
    facts = []
    for line in text.split("\n"):
        line = line.strip()
        if not line.startswith("- "):
            continue
        parts = line[2:].split(SEP)
        if len(parts) != 3 or not meaningful(parts[2]):
            continue
        topic, sub_topic, memo = [p.strip() for p in parts]
        facts.append({"topic": unify(topic), "sub_topic": unify(sub_topic), "memo": memo})
    return facts


def merge_by_slot(facts):
    """同一槽位的多条内容用分号拼成一条。"""
    merged = {}
    for f in facts:
        key = (f["topic"], f["sub_topic"])
        if key in merged:
            merged[key]["memo"] += f"; {f['memo']}"
        else:
            merged[key] = f
    return list(merged.values())


def clean_memo(text):
    """去掉模型从“已记录”清单里照抄来的残缺时间标注，例如 [提及于 ...]。"""
    return re.sub(r"\[[^\]]*\.\.\.[^\]]*\]", "", text).strip(" ;；")


def core(text):
    """去掉时间标注后的正文，用来判断一条信息是否已经在画像里。"""
    return re.sub(r"\[[^\]]*\]", "", text).strip(" ;；。")


def parse_actions(text):
    actions = {}
    for line in text.split("\n"):
        m = re.match(r"^(\d+)\.(.*)", line.strip())
        if not m:
            continue
        parts = m.group(2).strip().split(SEP)
        if len(parts) >= 3 and parts[0].upper().strip() == "ACTION":
            parts = parts[1:]  # 模型照抄了模板里的 “ACTION::”，去掉后再判断
        if len(parts) < 2:
            continue
        action = parts[0].upper().strip()
        if action in ("APPEND", "UPDATE", "ABORT"):
            actions[int(m.group(1))] = {"action": action, "memo": SEP.join(parts[1:]).strip()}
    return actions


# ---------------------------------------------------------------- 一次处理（对应 Memobase 的 flush）
def flush(memory, sessions, llm, show_stream, strict):
    """sessions: 缓冲区里的全部对话。"""
    memory.flush_count += 1
    STATS["flushes"] += 1
    tokens = sum(est_tokens(blob_text(s)) for s in sessions)
    kinds = [s["kind"] for s in sessions]
    print(UI.bold(UI.yellow(
        f"\n════ 第 {memory.flush_count} 次处理：{len(sessions)} 段对话，约 {tokens} token"
        f"（订单问询 {kinds.count('订单问询')}，商品咨询 {kinds.count('商品咨询')}）")))
    print(UI.dim(f"     时间 {sessions[0]['created_at']} ~ {sessions[-1]['created_at']}"))

    # 只带最近的一批对话，总量不超过上限
    kept, used = [], 0
    for s in reversed(sessions):
        size = est_tokens(blob_text(s))
        if used + size > MAX_PROCESS_TOKENS:
            break
        kept.append(s)
        used += size
    kept.reverse()
    chat_text = "\n".join(blob_text(s) for s in kept)

    # ① 摘要：一批对话 -> 要点列表
    memo = call("summary", "① 摘要：把这批对话压成要点", SUMMARY_PROMPT.replace(
        "{additional_requirements}", EVENT_THEME_REQUIREMENT).replace(
        "{topics}", format_topics()).replace("{attributes}", ""),
        f"### 已记录\n{memory.already_recorded()}\n\n### 输入对话\n{chat_text}\n",
        llm, show_stream).strip()
    if not memo:
        print(UI.red("  摘要为空，这一次没有写入任何记忆"))
        return

    # ② 抽取：要点 -> 主题/子主题/内容
    extracted = call("extract", "② 抽取：把要点归到主题和子主题", EXTRACT_PROMPT.replace(
        "{examples}", EXTRACT_EXAMPLES).replace("{topic_examples}", format_topics()),
        f"#### 已有的主题\n{memory.already_recorded() or '（暂无）'}\n\n#### 备忘录\n{memo}\n",
        llm, show_stream)
    facts = merge_by_slot(parse_facts(extracted))
    if strict:
        allowed = {(unify(t), unify(n)) for t, _, subs in TOPICS for n, _, _ in subs}
        facts = [f for f in facts if (f["topic"], f["sub_topic"]) in allowed]
    print(f"  → 抽取出 {len(facts)} 条事实")
    if not facts:
        memory.events.append({"time": sessions[-1]["created_at"], "event_tip": memo})
        return

    # ③ 合并：逐条决定 追加 / 更新 / 丢弃
    inputs = []
    for i, f in enumerate(facts):
        current = memory.profiles.get((f["topic"], f["sub_topic"]))
        tdesc, _, update = slot_meta(f["topic"], f["sub_topic"])
        inputs.append({"memo_id": i + 1, "new_info": f["memo"],
                       "current_memo": current["content"] if current else "",
                       "topic": f["topic"], "subtopic": f["sub_topic"],
                       "topic_description": tdesc, "update_instruction": update})
    raw_actions = call("merge", "③ 合并：逐条判断 追加 / 更新 / 丢弃", MERGE_PROMPT,
                       str(inputs), llm, show_stream)
    actions = parse_actions(raw_actions)
    now = sessions[-1]["created_at"]

    counts = {"APPEND": 0, "UPDATE": 0, "ABORT": 0}
    for item in inputs:
        act = actions.get(item["memo_id"])
        if act is None:
            print(UI.dim(f"     {item['memo_id']}. 模型没有给出动作，跳过"))
            continue
        key = (item["topic"], item["subtopic"])
        slot = memory.profiles.get(key)
        label = f"{item['topic']}::{item['subtopic']}"
        new_info = clean_memo(item["new_info"])
        action, memo = act["action"], clean_memo(act["memo"])
        # 代码防护（Memobase 原版没有）：模型选了“追加”，但内容已经在画像里，按“丢弃”处理
        if action == "APPEND" and slot is not None and core(new_info) and core(new_info) in core(slot["content"]):
            action = "ABORT"
        counts[action] += 1
        if action == "ABORT":
            print(f"     {item['memo_id']}. {UI.red('丢弃')}  {label}{UI.dim('  （已包含或没有价值）')}")
        elif action == "APPEND":
            if slot is None:
                memory.profiles[key] = {"topic": item["topic"], "sub_topic": item["subtopic"],
                                        "content": new_info, "updated_at": now, "update_hits": 0}
                print(f"     {item['memo_id']}. {UI.green('新增')}  {label} = {short(new_info, 40)}")
            else:
                slot["content"] += ";" + new_info
                slot["update_hits"] += 1
                slot["updated_at"] = now
                print(f"     {item['memo_id']}. {UI.green('追加')}  {label} += {short(new_info, 30)}")
        elif not memo:
            print(UI.dim(f"     {item['memo_id']}. 模型给出的新内容为空，保留原内容"))
        else:  # UPDATE
            if slot is None:
                memory.profiles[key] = {"topic": item["topic"], "sub_topic": item["subtopic"],
                                        "content": memo, "updated_at": now, "update_hits": 0}
                print(f"     {item['memo_id']}. {UI.yellow('更新')}  {label} = {short(memo, 40)}")
            else:
                print(f"     {item['memo_id']}. {UI.yellow('更新')}  {label}")
                print(UI.dim(f"          旧: {short(slot['content'], 44)}"))
                print(f"          新: {short(memo, 44)}")
                slot["content"] = memo
                slot["update_hits"] += 1
                slot["updated_at"] = now
    print(f"  → 新增/追加 {counts['APPEND']}，更新 {counts['UPDATE']}，丢弃 {counts['ABORT']}")

    # ④ 整理：某个主题下子主题太多时，让模型重新归并
    by_topic = {}
    for p in memory.snapshot():
        by_topic.setdefault(p["topic"], []).append(p)
    crowded = {t: group for t, group in by_topic.items() if len(group) > MAX_PROFILE_SUBTOPICS}
    if not crowded:
        print(UI.dim(f"  ④ 整理：没有主题超过 {MAX_PROFILE_SUBTOPICS} 个子主题，跳过"))
    for topic, group in crowded.items():
        limit = MAX_PROFILE_SUBTOPICS // 2 + 1
        text = call("organize", f"④ 整理：{topic} 下有 {len(group)} 个子主题，归并到 {limit} 个以内",
                    ORGANIZE_PROMPT.replace("{max_subtopics}", str(limit)).replace(
                        "{user_profile_topics}", "\n".join(f"- {n}" for n in topic_subs(topic))),
                    f"topic: {topic}\n" + "\n".join(f"- {p['sub_topic']}{SEP}{p['content']}" for p in group),
                    llm, show_stream)
        fresh = [{"topic": topic, "sub_topic": unify(parts[0]), "content": parts[1].strip()}
                 for parts in (l.strip()[2:].split(SEP, 1) for l in text.split("\n") if l.strip().startswith("- "))
                 if len(parts) == 2]
        fresh = fresh[:limit]
        if not fresh:
            print(UI.red("     整理结果为空，保留原有条目"))
            continue
        for p in group:
            memory.profiles.pop((p["topic"], p["sub_topic"]))
        merged = {}
        for f in fresh:
            merged.setdefault(f["sub_topic"], []).append(f["content"])
        for sub, contents in merged.items():
            memory.profiles[(topic, sub)] = {"topic": topic, "sub_topic": sub, "content": "; ".join(contents),
                                             "updated_at": now, "update_hits": 0}
        print(f"     {len(group)} 个子主题 -> {len(merged)} 个")

    # ⑤ 再摘要：单条画像太长时，压成更概括的说法
    too_long = [p for p in memory.snapshot() if est_tokens(p["content"]) > MAX_PRE_PROFILE_TOKEN_SIZE]
    if not too_long:
        print(UI.dim(f"  ⑤ 再摘要：没有画像超过 {MAX_PRE_PROFILE_TOKEN_SIZE} token，跳过"))
    for p in too_long:
        text = call("resummary", f"⑤ 再摘要：{p['topic']}::{p['sub_topic']} 超过 {MAX_PRE_PROFILE_TOKEN_SIZE} token",
                    RESUMMARY_PROMPT, p["content"], llm, show_stream)
        p["content"] = truncate_string(text.strip(), MAX_PRE_PROFILE_TOKEN_SIZE // 2)
        print(f"     压缩为: {short(p['content'], 50)}")

    memory.events.append({"time": now, "event_tip": memo})
    print(UI.green(f"  ✓ 画像现有 {len(memory.profiles)} 个槽位，事件时间线共 {len(memory.events)} 条"))


# ---------------------------------------------------------------- 主流程
def main():
    parser = argparse.ArgumentParser(description="Memobase 记忆压缩流程演示")
    parser.add_argument("--llm", action="store_true", help="真实调用模型（默认离线演示）")
    parser.add_argument("--limit", type=int, default=0, help="只跑前 N 段对话")
    parser.add_argument("--buffer", type=int, default=MAX_BUFFER_TOKENS, help="缓冲区 token 阈值")
    parser.add_argument("--speed", type=float, default=0.4, help="每写入一段对话后的停顿秒数")
    parser.add_argument("--strict", action="store_true", help="只允许配置里列出的主题和子主题")
    parser.add_argument("--no-stream", action="store_true", help="不打印模型原始输出")
    args = parser.parse_args()
    show_stream = not args.no_stream

    if args.llm:
        # 优先读 LLM_*，其次读 ~/.bashrc 里常见的 OPENAI_* 写法
        api_key = os.environ.get("LLM_API_KEY") or os.environ.get("OPENAI_API_KEY")
        base_url = (os.environ.get("LLM_BASE_URL") or os.environ.get("OPENAI_API_BASE")
                    or os.environ.get("OPENAI_BASE_URL") or "https://api.openai.com/v1")
        model = os.environ.get("LLM_MODEL") or os.environ.get("OPENAI_API_MODEL") or os.environ.get("OPENAI_MODEL") or "gpt-4o-mini"
        if not api_key:
            print("找不到模型密钥：需要环境变量 LLM_API_KEY 或 OPENAI_API_KEY。也可以不带 --llm 先看离线演示。")
            sys.exit(1)
        llm = OpenAICompatLLM(api_key, base_url, model)
        mode = f"真实模型 {llm.model}（接口 {llm.base_url}）"
    else:
        llm = OfflineLLM()
        mode = "离线演示（不调用模型，输出由内置规则模拟）"

    sessions = mock_chats.build_sessions()
    if args.limit:
        sessions = sessions[:args.limit]

    print(UI.bold("Memobase 记忆压缩流程演示"))
    print(f"运行方式：{mode}")
    print(f"对话数据：{len(sessions)} 段（订单问询 {sum(s['kind'] == '订单问询' for s in sessions)}，"
          f"商品咨询 {sum(s['kind'] == '商品咨询' for s in sessions)}），"
          f"{sessions[0]['created_at']} ~ {sessions[-1]['created_at']}")
    print(f"触发条件：缓冲区超过 {args.buffer} token 时处理一次")
    print(UI.dim("─" * 72))

    memory = Memory()
    buffer = []
    buffer_tokens = 0
    for s in sessions:
        size = est_tokens(blob_text(s))
        buffer.append(s)
        buffer_tokens += size
        state = f"缓冲区 {buffer_tokens} / {args.buffer} {bar(buffer_tokens, args.buffer)}"
        print(f"{UI.blue('▸')} 写入 {s['id']} {s['kind']}{UI.dim('  ' + s['created_at'])}  "
              f"{len(s['messages'])} 条消息，约 {size} token  {UI.dim(state)}")
        sys.stdout.flush()
        if args.speed:
            time.sleep(args.speed)
        if buffer_tokens > args.buffer:
            flush(memory, buffer, llm, show_stream, args.strict)
            print(UI.dim("─" * 72))
            buffer, buffer_tokens = [], 0
    if buffer:
        print(UI.bold("\n对话已全部写入，处理缓冲区里剩下的部分（相当于手动 flush）"))
        flush(memory, buffer, llm, show_stream, args.strict)

    print(UI.bold("\n最终画像"))
    memory.print_snapshot()
    out = HERE / "output"
    memory.save(out)
    (out / "trace.md").write_text(
        "# 处理过程记录\n" + "\n".join(TRACE), encoding="utf-8")
    print(UI.bold(f"\n统计"))
    print(f"  处理次数 {STATS['flushes']}，模型调用 {STATS['calls']} 次，"
          f"约输入 {STATS['in_tokens']} token，输出 {STATS['out_tokens']} token")
    print(f"  已保存到 {out}：profile.json（画像）、events.jsonl（事件时间线）、trace.md（每次调用的完整输入输出）")


if __name__ == "__main__":
    try:
        main()
    except urllib.error.HTTPError as e:
        print(f"\n模型接口返回错误 {e.code}：{e.read().decode('utf-8', 'ignore')[:500]}")
        sys.exit(1)
    except urllib.error.URLError as e:
        print(f"\n无法连接模型接口：{e.reason}")
        sys.exit(1)
    except KeyboardInterrupt:
        print("\n已中断")
        sys.exit(130)
