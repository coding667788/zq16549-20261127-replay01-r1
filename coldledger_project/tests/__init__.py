"""测试包：coldledger 全部 unittest。

在 python -I（隔离模式）下，unittest discover 只把本目录加入
sys.path，这里显式补上项目根目录，使 `import coldledger` 可用，
且不依赖任何环境变量或第三方包。
"""

import os
import sys

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)
