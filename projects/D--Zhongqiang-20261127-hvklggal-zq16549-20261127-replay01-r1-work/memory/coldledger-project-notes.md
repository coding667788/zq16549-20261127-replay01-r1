---
name: coldledger-project-notes
description: coldledger 可撤销凭证模拟项目的运行约定与环境坑（保留名、-I 隔离、测试入口）
metadata:
  type: project
---

coldledger 项目位于 `coldledger_project/`，纯 Python 3.12 标准库 + 本地 SQLite，全程离线合成数据，2026-11-27 从空仓库实现并通过 36 个 unittest。

非显性环境约束：
- 该 Windows 沙箱对 `com1/com2` 等名字做保留名过滤，创建 `com2.json` 这类文件会抛 `PermissionError: [Errno 13]`（与代码无关），夹具/临时文件要避开 `com*` 命名。
- `Remove-Item` 用相对路径在此环境会报 "Access to the path 'D:\' is denied"，删文件改用 Python `os.remove`/`shutil.rmtree`。
- 必须用 `python -I` 隔离运行；`run.py` 显式把自身目录插入 `sys.path`，因此 `python -I run.py ...` 可导入本地 `coldledger` 包，且不受工作目录植入的同名模块影响。
- 跑测试：`python -I run_tests.py` 或 `python -I -m unittest discover -s tests -t .`（必须带 `-t .`，否则 tests 包的路径引导不生效）。
- 控制台中文乱码只是 PowerShell 代码页问题，文件本身是无 BOM 的正确 UTF-8。

设计要点：三道原子边界 prepare/commit/publish 各一个 BEGIN IMMEDIATE 事务（WAL+synchronous=FULL）；replay 缺 ack 的 prepare 用影子登记、由后续高边界确认补齐；recover 上限 14 个动作，按总代价→次数→确定性动作 ID 排序。
