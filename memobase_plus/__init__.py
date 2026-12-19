"""memobase_plus：记忆系统升级版。

对外只暴露一个入口：

    from memobase_plus import Memory

    with Memory(user_id="u1") as m:
        m.remember([{"role": "user", "content": "我叫张三"}])
        m.recall("我叫什么")
"""
from .core.engine import Memory, connect

__all__ = ["Memory", "connect"]
__version__ = "1.0.0"
