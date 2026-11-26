#!/usr/bin/env python3
"""coldledger 启动器。

显式把本文件所在目录加入 sys.path，从而支持完全隔离模式
`python -I run.py ...`：只使用标准库、忽略环境变量与用户站点包，
防止工作目录中被植入的同名模块（如 json.py）被意外导入。
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from coldledger.cli import main  # noqa: E402

if __name__ == "__main__":
    sys.exit(main())
