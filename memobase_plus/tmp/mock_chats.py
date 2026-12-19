# -*- coding: utf-8 -*-
"""生成模拟客服对话：50 条订单问询 + 50 条商品咨询（mock 数据脚本）。

运行后写入 memobase_plus/data/chats.jsonl（固定随机种子，重复生成结果相同）：
  python3 tmp/mock_chats.py
根目录的 `demo.py` 也会导入本文件的 build_sessions()。

同一个用户（陈晓）在约两个月里和电商客服的对话。
对话里夹带了用户的个人信息，并且有些信息中途会变（地址、电话、尺码），
用来观察画像合并时的 APPEND / UPDATE / ABORT。
"""
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

SEED = 20261210
START = datetime(2026, 10, 15, 9, 12)

# 用户的“真实情况”，中途会变
PROFILE = {
    "name": "陈晓",
    "nickname": "小陈",
    "early": {
        "phone": "13857210036",
        "address": "杭州市西湖区文三路 88 号 2 幢 501",
        "city": "杭州",
        "size": "L",
    },
    "late": {
        "phone": "13916882251",
        "address": "上海市浦东新区张江路 100 号 3 幢 1203",
        "city": "上海",
        "size": "XL",
    },
}

ITEMS = ["蓝牙耳机", "空气炸锅", "加湿器", "羽绒服", "跑鞋", "咖啡机",
         "平板电脑", "显示器", "双肩包", "腰部按摩仪", "保温杯", "儿童积木"]
COLORS = ["黑", "白", "蓝", "灰"]

# 个人信息句子：(模板, 出现概率)
FACTS = [
    ("我叫{name}，以后叫我{nickname}就行。", 0.04),
    ("我的联系电话是{phone}。", 0.07),
    ("收货地址是{address}。", 0.07),
    ("我现在住在{city}。", 0.05),
    ("我比较喜欢小米和华为的东西。", 0.06),
    ("我只有周末在家，工作日晚上七点以后才到家。", 0.08),
    ("快递只发顺丰可以吗？别的快递我不太放心。", 0.07),
    ("我平时穿{size}码的衣服。", 0.08),
    ("买手机我的预算一般在 3000 到 4000 之间。", 0.05),
    ("我对乳胶过敏。", 0.05),
    ("我家养了一只猫。", 0.05),
    ("我女儿今年三岁了。", 0.05),
    ("我平时晚上跑步，一周三次。", 0.05),
    ("我比较喜欢{color}色的东西。", 0.05),
    ("我每天坐地铁通勤，路上喜欢戴耳机听歌。", 0.05),
]

# 订单问询场景：用户的话和客服的话交替出现
ORDER_SCENARIOS = [
    (["帮我查一下订单 {oid} 的物流，都三天了还没动静。",
      "能不能快一点？我等得有点着急。"],
     ["您好，订单 {oid} 目前已到达{city}转运中心，预计两天内派送，请您耐心等待。",
      "好的，已为您备注加急处理。"]),
    (["我昨天下单的 {oid} 怎么还没发货？",
      "那大概什么时候能到？"],
     ["您好，该订单商品为预售，预计 48 小时内发出。",
      "发货后一般 2 到 3 天送达。"]),
    (["订单 {oid} 我要改收货地址。",
      "改成{address}，收件人{name}。"],
     ["您好，请提供新的收货地址。",
      "已为您修改，请留意物流信息。"]),
    (["订单 {oid} 到了，但是少了一件。",
      "少了一台{item}。"],
     ["非常抱歉，请问少的是哪件商品？",
      "已为您登记补发，24 小时内发出。"]),
    (["{item} 收到的时候外包装破了，里面也压坏了。",
      "照片已上传。我更想直接换新，不想退款。"],
     ["非常抱歉给您带来不好的体验，麻烦您拍照上传，我们为您处理。",
      "好的，已为您安排换新。"]),
    (["发错货了，我买的是{color}色的，寄来的是别的颜色。",
      "行，尽快吧。"],
     ["非常抱歉，我们承担运费为您换货。",
      "换新商品今天寄出。"]),
    (["买的{item} 尺码小了，穿着有点紧。",
      "帮我换大一码。"],
     ["麻烦您申请换码，我们收到退货后 1 天内发出。",
      "已为您登记换码。"]),
    (["退货已经寄回 5 天了，退款还没到账。",
      "单号是 SF13{num}。"],
     ["请提供退货单号，我为您加急处理。",
      "已加急，退款 1 到 2 个工作日到账。"]),
    (["订单 {oid} 我不想要了，帮我取消。",
      "确认取消。"],
     ["您好，订单尚未发货，可以取消。请确认是否取消。",
      "已取消，退款原路返回。"]),
    (["订单 {oid} 可以开发票吗？",
      "个人发票就行，电子版发到我邮箱。"],
     ["可以的，请提供发票抬头。",
      "已为您开具电子普通发票。"]),
    (["下单的时候优惠券没用上，订单 {oid} 能补吗？",
      "谢谢。"],
     ["您好，已为您登记补差，24 小时内返还到账户。",
      "不客气，感谢您的理解。"]),
    (["{item} 不拆封的话多久内可以退换？"],
     ["签收后 7 天内，不影响二次销售可以退换。"]),
    (["买 {item} 可以分期免息吗？"],
     ["该商品支持 12 期分期免息。"]),
    (["{item} 什么时候有货？",
      "好，到货提醒我一下。"],
     ["预计本周五补货，您可以设置到货提醒。",
      "好的，已为您设置到货提醒。"]),
    (["订单 {oid} 是送人的，能不能用礼品包装，不要放价格单？"],
     ["可以的，已为您备注礼品包装并隐藏价格。"]),
    (["我订单上的电话填错了，帮我改成{phone}。"],
     ["已为您修改订单联系电话。"]),
    (["{item} 买了不到一个月就坏了，怎么保修？",
      "订单是 {oid}。"],
     ["您好，请提供订单号，我们为您安排售后检测。",
      "已登记，检测后如属质量问题免费换新。"]),
    (["{item} 我刚买完就降价了，能补差价吗？"],
     ["签收 15 天内降价可以申请价保，已为您登记补差。"]),
]

# 商品咨询场景
PRODUCT_SCENARIOS = [
    (["想买一款 3000 左右的手机，有什么推荐？",
      "我平时主要是拍照和刷视频。"],
     ["这个价位推荐 A 系列，续航和拍照都不错。",
      "那这款很适合您。"]),
    (["小米和华为的平板哪个更适合看剧？",
      "我更喜欢音质好一点的。"],
     ["两款屏幕表现都很好，前者更轻，后者音响更好。",
      "推荐您选后者。"]),
    (["这款羽绒服我身高 175，体重 70 公斤，选什么码？",
      "我平时穿{size}码。"],
     ["建议选 L 码，如果想宽松一点可以选 XL。",
      "按您的习惯选就可以了。"]),
    (["这款枕头是什么材质的？",
      "那有别的选择吗？"],
     ["有乳胶和记忆棉两款。",
      "如果不习惯乳胶，推荐记忆棉款。"]),
    (["这款猫粮适合 3 个月大的幼猫吗？",
      "我家猫刚接回来，之前吃的不是这个牌子。"],
     ["适合，幼猫粮的颗粒更小。",
      "建议用 7 天时间逐步换粮。"]),
    (["这个积木适合 3 岁的小朋友吗？",
      "是给我女儿买的。"],
     ["适合 3 岁以上，没有小零件。",
      "那这款很合适。"]),
    (["有没有适合夜跑的跑鞋？",
      "我每次跑 5 公里左右。"],
     ["这款带反光设计，缓震也比较好。",
      "这个训练量完全够用。"]),
    (["空气炸锅 4 升够几个人用？",
      "我们家三口人。"],
     ["3 到 4 人的家庭足够。",
      "那 4 升很合适。"]),
    (["咖啡机还有货吗？"],
     ["目前有货，今天下单明天发出。"]),
    (["这款耳机能便宜点吗？",
      "那帮我看看还有哪些券可以用。"],
     ["目前已是活动价，领券还可以再减 20。",
      "已为您推荐可用的优惠券。"]),
    (["加湿器可以直接加自来水吗？",
      "卧室 20 平米，选多大容量？"],
     ["建议加纯净水，可以避免水垢。",
      "4 升的容量就可以。"]),
    (["想给妈妈买个生日礼物，500 以内送什么好？",
      "她平时腰不太好。"],
     ["推荐按摩仪或者围巾。",
      "那推荐腰部按摩仪。"]),
    (["显示器保修几年？"],
     ["整机保修 3 年，提供上门服务。"]),
    (["这款手机电池多大，续航怎么样？"],
     ["5000 毫安，正常使用可以用一天半。"]),
    (["买两件可以包邮吗？"],
     ["满 99 元包邮。"]),
    (["商品拆封后还能退吗？"],
     ["非质量问题拆封后不支持退货。"]),
]


def _make_session(sid, kind, users, assistants, rng, ctx):
    messages = []
    for i in range(max(len(users), len(assistants))):
        if i < len(users):
            messages.append({"role": "user", "content": users[i]})
        if i < len(assistants):
            messages.append({"role": "assistant", "alias": "客服小贝", "content": assistants[i]})
    # 随机夹带 0 到 2 句个人信息
    chosen = [tpl for tpl, p in FACTS if rng.random() < p]
    rng.shuffle(chosen)
    if chosen:
        # 个人信息作为开场白单独一轮：用户先说，客服回应，再进入正题
        intro = "".join(tpl.format(color=rng.choice(COLORS), **ctx) for tpl in chosen[:2])
        messages[:0] = [{"role": "user", "content": intro},
                        {"role": "assistant", "alias": "客服小贝", "content": "您好，都记下了，请问有什么可以帮您？"}]
    return {"id": sid, "kind": kind, "messages": messages}


def _build(count, kind, scenarios, start_index, rng, phase):
    ctx = dict(PROFILE["early"] if phase == "early" else PROFILE["late"])
    ctx["name"] = PROFILE["name"]
    ctx["nickname"] = PROFILE["nickname"]
    label = "订单问询" if kind == "order" else "商品咨询"
    sessions = []
    for i in range(count):
        users, assistants = rng.choice(scenarios)
        slots = {
            "oid": f"2026{rng.randint(10, 12):02d}{rng.randint(1, 28):02d}{rng.randint(1000, 9999)}",
            "item": rng.choice(ITEMS),
            "color": rng.choice(COLORS),
            "num": str(rng.randint(10000, 99999)),
            **ctx,
        }
        users = [u.format(**slots) for u in users]
        assistants = [a.format(**slots) for a in assistants]
        sid = f"S{start_index + i + 1:03d}"
        sessions.append(_make_session(sid, label, users, assistants, rng, ctx))
    return sessions


def build_sessions(n_order=50, n_product=50, seed=SEED):
    """返回按时间先后排好序的对话列表。前一半是“搬家前”，后一半是“搬家后”。"""
    rng = random.Random(seed)
    sessions = []
    for phase in ("early", "late"):
        half = _build(n_order // 2, "order", ORDER_SCENARIOS, len(sessions), rng, phase)
        half += _build(n_product // 2, "product", PRODUCT_SCENARIOS, len(sessions) + len(half), rng, phase)
        rng.shuffle(half)
        sessions += half

    now = START
    for s in sessions:
        s["created_at"] = now.strftime("%Y/%m/%d %H:%M")
        now += timedelta(hours=rng.randint(5, 20), minutes=rng.randint(0, 59))
    return sessions


if __name__ == "__main__":
    out = Path(__file__).parent.parent / "data" / "chats.jsonl"
    out.parent.mkdir(parents=True, exist_ok=True)
    data = build_sessions()
    with open(out, "w", encoding="utf-8") as f:
        for s in data:
            f.write(json.dumps(s, ensure_ascii=False) + "\n")
    kinds = {}
    chars = 0
    for s in data:
        kinds[s["kind"]] = kinds.get(s["kind"], 0) + 1
        chars += sum(len(m["content"]) for m in s["messages"])
    print(f"已生成 {len(data)} 段对话 -> {out}")
    print(f"类型分布: {kinds}")
    print(f"时间范围: {data[0]['created_at']} ~ {data[-1]['created_at']}，对话总字数约 {chars}")
