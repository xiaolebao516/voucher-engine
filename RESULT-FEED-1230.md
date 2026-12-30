# Voucher Frozen Baseline Capacity Status (`VOUCHER-FROZEN-CAPACITY-1230`)

- **Task ID**: `VOUCHER-FROZEN-CAPACITY-1230`
- **Leader**: EE317 Antigravity Desktop Gemini Neon (XHigh) (`dalebao516` Google AI Pro，仅本会话既有额度，无额外模型/账号/回退)
- **Protocol**: `v1.3.0`（已读 v1.3.0 / 资源卡；本轮由我在上述范围与资源执行，交回 PR #6 及原会话）
- **锁定冻结业务 SHA**: **`565e3c0c7b087f0e36ae6740d1854ec061c37390`**（含 `c56cdd8` pending NACK/RETURN 修复 + `active_user_id` 墓碑修复，零后续优化或业务改动；`main` `ff5aedd` 与 `README.md` 零改动）
- **隔离工作树与构建产物**: `D:/wyl/voucher-engine-wt-frozen-1230`（detached `565e3c0`，clean），JAR SHA-256 `194e789d7c778fef0a2e555d4f9236ac0f72f3ecd1188f0be2b36b76bc784ebb`，6 队列 fail-closed 采集器 `run_bench_frozen.py` 10/10 单测通过
- **当前实际状态**: **安全预检已通过（Windows `Available = 6,253 MB`，`Commit = 47.05 GB`，WSL `21 GiB` 可用），冻结版 `565e3c0` 第一阶段三指标实测已正式启动运行中**（正在执行，尚未产出最终成绩，不将启动当完成）。

---

## 一、授权终端内存清理与飞书监听恢复实证（脱敏资源指标，零消息/凭据泄露）

1. **前置核查**：
   - 核实关联 `WindowsTerminal.exe`（原 PID `463548`，`WS = 2,824 MB / Priv = 9,532 MB`）的唯一任务为计划任务 `DoudouFeishuBridge-Listener-1226`（用户 `Administrator`、`InteractiveToken`、`Limited`、`MultipleInstancesPolicy=IgnoreNew`、`RestartOnFailure=3/PT1M`）。
   - 核实源码 `transport.py` / `inbox.py` / `immediate_publisher.py` / `receipt_worker.py`：全部事件/去重/状态持久化于 `inbox.sqlite3` 与 `wake/*.json`，SDK 日志禁用，终端无业务状态；只读聚合核查确认 `reply_attempt` 与 `receipt_attempt` 均无 `in_flight` 在途项，`staged_attachment = 0`；完整备份原任务 XML 后执行切换。
2. **切换与自动回退核实**：
   - 停止原任务并清理旧子进程（0 残留）后，原膨胀 `WindowsTerminal`（PID `463548`）正常退出，一次性释放 **`9.45 GB` Private / `2.72 GB` WS**。
   - 首次注册无窗 `conhost.exe --headless` 内联命令因 PowerShell 引号转义立即退出，脚本自动触发回退机制恢复原备份任务 XML 并拉起原计划任务，零配置漂移。
3. **当前监听与伴随服务无副作用健康核验（未发任何测试群消息）**：
   - `DoudouFeishuBridge-Listener-1226`：`State = Running`，`LastResult = 267009`（运行中）；
   - 单实例核实：仅 **1 组**监听进程（venv shim PID `384956` + 实际 `python.exe` PID `422860`），确认与远端 `443` 端口已建立 `Established` TCP 长连接；
   - 新起 `WindowsTerminal.exe`（PID `441316`）仅占 **`100.1 MB` WS / `81.1 MB` Private**；
   - 伴随服务 `DoudouFeishuBridge-Publisher-1226`、WSL `dsh`/`lark-cli`/`dsh-panel-proxy`、ComfyUI（`779.5 MiB`、8188 队列空）与 PR #6 通道均完好未受影响。
4. **内存释放前后对比（达标）**：
   - 清理前：Windows `Available = 2,666–3,676 MB`，`Committed = 56.46 GB`（最初 ComfyUI 重启前 `62.43–67.75 GB`）；
   - 清理后：**Windows `Available = 6,253 MB`（~6.11 GB）**，**`Committed = 47.05 GB`**，WSL2 可用 `21 GiB` → **正式通过 ≥ 5.5–6.0 GB 安全预检**，无需再次中断监听。

---

## 二、已正式启动的 `565e3c0` 冻结版 Stage 1 三指标实测（严格零 V2 性能优化参数）

- **固定硬件与冻结配置**：App 12c (`3g / -Xms2g -Xmx2g G1GC`) / MySQL 6c (`2g`, **默认 `256M` Buffer Pool**、双 1 + `REPEATABLE-READ`、无额外 Redo 参数) / MQ 4c (`1536m`, `+S 4:4 +A 8`, **单队列 `order.create.queue` + 5 辅助 = 6 条持久化队列**) / Redis 2c (`1g/768mb`, AOF `everysec/noeviction`, **无 `--io-threads 2`**) / LoadGen 8c (`2g/1536m`, 2,048 lanes 经空靶 50k/65k `disp_p99=0.14ms` 校准)；应用 `rate-limit=false`，`timeout-scan`/`reconcile`/`pending-recovery`/`refund-relay`/`cache-refresh` 全开，`hikari=10`、`c4×b250×pf500×rt10`、`pub 4×8/4cb`、`buckets=16`，**Tomcat 100% 默认（无 `app-extra`，默认 200 线程、`max-keep-alive-requests=100`）**。
- **正在执行的 Stage 1 序列（预计 9–11 分钟）**：
  1. `frozen_http_grad`：Metric A（15s HTTP，`18k, 21k, 24k, 27k`）定位临界档；
  2. `frozen_sust_grad`：Metric B（30s 持续落库，`16k, 18k, 19k, 20k, 21k`）定位临界档；
  3. `frozen_drain_3x`：Metric C（纯 MQ 排空，0 HTTP，`N=300,000 × 3`，单队列 `c4×b250`）。
- **待 Stage 1 结束后立即衔接 Stage 2**：对最高稳档补齐 **3/3 连续稳定复测**及 **`lg_valid=True` 的有效服务端首失败档**，随后全量本地归档并带逐文件 `SHA256SUMS` 回传 PR #6 供独立验收。
