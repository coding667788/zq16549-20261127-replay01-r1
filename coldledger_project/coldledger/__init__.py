"""coldledger —— 本地审阅工位的可撤销文件凭证模拟。

仅使用 Python 3.12 标准库，全部离线、全部合成数据。
模块划分：
  ids      确定性标识与摘要
  errors   统一错误码
  storage  SQLite 持久化与三道原子边界
  replay   CASE LOG 回放判定
  recover  至多 14 个动作的恢复规划与执行
  fixtures 合成夹具与崩溃场景
  cli      UTF-8 JSON 命令行
"""

__version__ = "1.0.0"
