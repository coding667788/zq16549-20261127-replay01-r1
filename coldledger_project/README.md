# coldledger —— 本地审阅工位的可撤销文件凭证模拟

全部使用 **Python 3.12 标准库**、**本地自建 SQLite**、**合成数据**、**全程离线**。
CLI 输入输出均为 **UTF-8 JSON**。

---

## 1. 它解决什么问题

模拟一个本地审阅工位上的“可撤销文件凭证”台账，核心规则：

- 每份材料（源对象）可以经**多个分区**各自形成**派生摘要**。
- 每次**打开**摘要都要绑定三件事：**源对象版本 + 审批人实体 + 当时政策摘要**。
- 一次写入由三道**持久化原子边界**组成：
  1. `prepare` 准备摘要
  2. `commit` 提交对象
  3. `publish` 发布回执（状态与回执在**同一个 SQLite 事务**落盘）
- 进程中断后，**只认已 COMMIT 的原子边界**：
  - 停在 `prepared` 的写，在新进程恢复扫描中被原子中止（`aborted`）；
  - 已 `committed` 未 `published` 的写保持稳定，可由 recover 修复。
- 新进程可以：
  - 先读到来自旧有效阶段的**稳定读**（已发布回执，撤销后仍保留）；
  - 或收到明确的 **`recovering`（恢复中）** 响应。
- **独立撤销**在一个原子事务内同时：
  - 阻断未完成发布（`prepared → aborted`，`committed → sealed`）；
  - 阻断后续打开（记录 `open.denied` 拒绝证据）；
  - **保留撤销落盘前已返回回执的原始理由**（只打 `retained_after_revoke` 标记）。

---

## 2. 目录结构

```
coldledger_project/
├── run.py                 # 启动器（支持 python -I 隔离运行）
├── run_tests.py           # 测试便捷入口
├── README.md
├── coldledger/
│   ├── ids.py             # 确定性 ID、SHA-256 摘要、规范化 JSON
│   ├── errors.py          # 统一错误码
│   ├── storage.py         # SQLite 持久化、三道原子边界、撤销、恢复扫描
│   ├── replay.py          # CASE LOG 回放：不可确认/违规/安全
│   ├── recover.py         # 至多 14 个动作的恢复规划与可恢复执行
│   ├── scenario.py        # 确定性场景引擎（含真实硬退出崩溃点）
│   ├── fixtures.py        # 合成夹具与崩溃/共享源场景
│   └── cli.py             # UTF-8 JSON 命令行
├── tests/
│   ├── reference.py       # 逐状态参考模型（纯 Python，独立于 storage）
│   ├── test_storage.py
│   ├── test_replay.py
│   ├── test_recover.py
│   ├── test_subprocess_crash.py   # 真实子进程退出 + 换进程恢复
│   └── test_fixtures.py
└── fixtures/              # 已生成的合成夹具（JSON + 样本 SQLite）
```

---

## 3. 运行环境与启动方式

要求：Windows 普通 CPU、Python 3.12（开发验证版本 3.12.8）、SQLite 3.45+，
**不安装任何第三方包，不访问网络**。

推荐用隔离模式运行，防止工作目录里被植入的同名模块（如 `json.py`）被导入：

```powershell
python -I run.py <子命令> [--db 台账路径] [--input 请求.json] [--out 响应.json]
```

通用参数在子命令前后都可以写。成功时 stdout 打印一个 UTF-8 JSON 对象，
退出码 `0`；业务错误退出码 `2`；崩溃场景硬退出码 `87`；参数/IO 错误 `3`。

跑全部测试（含真实子进程崩溃恢复）：

```powershell
python -I run_tests.py
# 或
python -I -m unittest discover -s tests -t .
```

---

## 4. 统一输入格式

所有变更类子命令通过 `--input` 读取一个 UTF-8 JSON 请求体；
查询类（`status`/`readable`/`events`/`snapshot`/`recover-plan` 等）只需 `--db`。

### 4.1 实体注册

```jsonc
// register-source
{
  "source_id": "src_001",          // 必填，源对象 ID
  "version": 1,                    // 源对象版本（整数）
  "content_sha256": "…",           // 必填，内容 SHA-256
  "content_ref": "可选的内容定位串"
}

// register-policy
{ "policy_id": "pol_std", "policy": { "任意": "政策对象" } }

// register-approver
{ "approver_id": "ap_01", "display_name": "审批人甲" }
```

### 4.2 三道写入边界

```jsonc
// prepare（边界 1）
{
  "source_id": "src_001",
  "partition": "partition_alpha",  // 分区
  "round_no": 1,                   // 同源同分区的轮次
  "approver_id": "ap_01",
  "policy_id": "pol_std",
  "digest_body": { "可选": "自定义摘要体；缺省自动合成" },
  "reason": "可选理由"
}
// 响应含 write_id 与确定性 digest_id

// commit（边界 2）
{ "write_id": "wr_…" }

// publish（边界 3）
{ "write_id": "wr_…", "reason": "准予公开的理由" }
```

### 4.3 打开 / 撤销

```jsonc
// open —— 绑定源版本、审批人、当时政策摘要
{
  "source_id": "src_001",
  "digest_id": "dg_…",
  "approver_id": "ap_02",
  "policy_id": "pol_std"
}
// 源已撤销时返回 "allowed": false 并落 open.denied 证据；
// 台账处于 recovering 时返回 "recovering": true 加稳定读列表

// revoke —— 独立撤销
{ "source_id": "src_001", "reason": "密级调整" }
```

### 4.4 replay / recover / 夹具 / 崩溃场景

```jsonc
// replay
{ "case_path": "fixtures/case_safe.json", "db_path": "可选，做交叉核验" }

// recover-apply（可选 crash_after 模拟恢复中途硬退出）
{ "crash_after": 1 }

// recover-resume
{ "run_id": "run_…" }

// make-fixtures
{ "out_dir": "fixtures", "with_sample_db": true }

// crash-run
{ "scenario": "crash_after_prepare" }
```

---

## 5. 命令清单

| 子命令 | 作用 |
|---|---|
| `init` | 新建/打开台账并初始化表结构 |
| `register-source` / `register-policy` / `register-approver` | 实体注册 |
| `prepare` / `commit` / `publish` | 三道持久化边界 |
| `open` | 打开摘要（绑定源版本/审批人/政策摘要） |
| `revoke` | 独立撤销（阻断未完成发布与后续打开、保留旧回执） |
| `status` | 计数与 recovering 标志 |
| `get-receipt` / `get-digest` / `readable` | 稳定读（强制摘要始终可读） |
| `events` / `snapshot` | 仅追加事件流 / 确定性状态快照 |
| `recovery-scan` | 新进程恢复扫描，原子中止悬挂 prepared |
| `export-case-log` | 导出全确认 CASE LOG |
| `replay` | CASE LOG 三档判定 |
| `recover-plan` / `recover-apply` / `recover-resume` | 恢复规划/执行/续跑 |
| `make-fixtures` | 落盘合成夹具 |
| `crash-run` | 在命名持久点真正 `os._exit(87)` |
| `shared-scenario` | 共享源撤销 + 另一摘要已提交未发回执的重点次序 |

---

## 6. replay：CASE LOG 三档判定

输入是按时间排序的本地记录，每条目可带 `ack`（确认落到哪道边界），
**允许部分确认缺失**（直接不写 `ack`）。

三档结论：

- `safe` 能确认安全：所有条目都被稳定证据确认且无违规；
- `unconfirmable` 不可确认：存在确认缺失，且没有后续高边界证据补齐；
- `violation` 确实违规：状态机检出明确违约，或与持久台账交叉核验不符。

关键语义：

- **高边界确认补齐低边界缺失**：若 `prepare`/`commit` 缺 `ack`，
  但同一 `write_id` 后续出现已确认的 `publish`，则前序缺失被追溯补齐。
- 输出 `first_unsafe_prefix`：第一个结论不是 `safe` 的前缀，
  含 `prefix_length`、`verdict`、`violation_code` 与稳定证据（事件序号、边界）。
- 内置违规码：`double_publish`（同源第二张公开回执）、
  `open_after_revoke`（撤销后仍 `allowed=true`）、
  `publish_without_commit`、`commit_without_prepare`、
  `unknown_reference`、`ledger_mismatch`（与 SQLite 交叉核验不符）。
- 撤销后 `allowed=false` 的打开是 **`enforced_denial`**，判 `safe`。

夹具 `fixtures/case_*.json` 覆盖：安全、不可确认、缺失后补齐、
双发布违规、撤销后打开违规。

---

## 7. recover：至多 14 个已允许动作的修复

候选动作与合成代价（仅用于方案比较）：

| 动作 | 适用状态 | 代价 |
|---|---|---|
| `abort_prepared` | 悬挂 `prepared` | 1 |
| `seal_committed` | `committed` 未发布 | 2 |
| `annotate_seal` | 已 `sealed` 但无理由 | 1 |
| `republish` | 源有效、无回执的 `committed` | 4 |

三条硬约束：

1. **强制摘要可读**：任何动作只改状态，绝不删除 `writes`/摘要行；
2. **同一源只能产生一次公开回执**：每个源至多一个 `republish`，
   且台账中该源无任何回执、源未被撤销；
3. **所有步骤可恢复**：每步一个独立事务并登记 `recovery_steps`，
   崩溃后凭 `recovery_runs.next_step` 幂等续跑，已完成步骤自动跳过。

待修复动作超过 **14** 个时计划直接判 `infeasible`。
方案选择是确定性全序：**总恢复代价 → 动作次数 → 动作 ID 字典序**，
响应同时返回 `alternatives_considered`（枚举到的可行组合数）。

---

## 8. 崩溃与换进程恢复（测试真实验证）

`crash-run` 在命名持久点的事务 **COMMIT 之后**调用 `os._exit(87)`，
不执行任何 Python 清理器；测试用 `subprocess` 启动独立进程，
再由**全新进程**打开同一 SQLite 文件：

- `crash_after_prepare`：prepared 已落盘 → 新进程 `recovery-scan` 原子中止；
- `crash_after_commit`：committed 稳定保留 → recover 选择封存/补发；
- `crash_during_recovery`：恢复执行 1 步后崩溃 → 新进程 `recover-resume`
  跳过已 done 的第 0 步，只执行第 1 步。

`shared-scenario` 覆盖重点次序：共享源一个分区已发布、另一分区
**已提交但未发回执**时执行独立撤销——撤销事务把后者封存、
保留前者回执原始理由，并拒绝撤销后的打开。

持久化保证：SQLite `PRAGMA journal_mode=WAL` + `synchronous=FULL`，
事件流与状态变更在同一事务内提交。

---

## 9. 端到端示例（PowerShell）

```powershell
python -I run.py init --db work\a.sqlite3
python -I run.py register-policy --db work\a.sqlite3 --input req\policy.json
python -I run.py prepare --db work\a.sqlite3 --input req\prepare.json
python -I run.py commit  --db work\a.sqlite3 --input req\commit.json
python -I run.py publish --db work\a.sqlite3 --input req\publish.json
python -I run.py status  --db work\a.sqlite3
python -I run.py replay  --input req\replay.json
```

错误响应示例：

```json
{
  "ok": false,
  "error": {
    "code": "SOURCE_REVOKED",
    "message": "源对象 src_001 已撤销，不能准备新摘要",
    "details": { "revoke_reason": "密级调整" }
  }
}
```

---

## 10. 设计取舍与安全说明

- 所有 ID 中，摘要 ID 与回执 ID 是**确定性派生**（同输入同 ID，便于跨进程核对），
  写操作/打开/run ID 带 UTC 时间前缀与随机熵保证唯一。
- 全部内容（源材料、政策、审批人、摘要体）均由 `fixtures.py` 合成，
  不含任何真实数据；程序不发起任何网络调用。
- 建议始终用 `python -I` 运行：忽略环境变量与用户站点包，
  `run.py` 显式加入自身目录，避免当前目录里的同名模块被误导入。
- SQLite 文件即全部状态；删除该文件等于清空台账（不可恢复）。
