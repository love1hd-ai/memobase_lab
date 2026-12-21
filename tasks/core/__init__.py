# -*- coding: utf-8 -*-
"""long-task checkpoint/resume 的核心实现（编排层）。

本包不依赖 memobase 记忆库；它与记忆库的唯一耦合点是对外接口
enginee.py 里可注入的 remember 回调（T8 桥接，单向）。
"""
