"""memobase_plus 内核包。

这里集中放所有实现代码（engine / memory / memory_sqlite / memory_pg /
pipeline/ 等）。各模块之间仍按原方式
``import memory`` 互相引用，因此本文件把当前目录加入 sys.path，
保证包内导入与直接运行脚本两种方式都能工作。

对外请使用上层 ``engine.Memory``，一般不需要直接 import 本包。
"""
import sys
from pathlib import Path

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

__all__ = []
