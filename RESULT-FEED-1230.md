# Voucher Frozen Baseline Capacity Status (`VOUCHER-FROZEN-CAPACITY-1230`)

- **Task ID**: `VOUCHER-FROZEN-CAPACITY-1230`
- **Leader**: EE317 Antigravity Desktop Gemini Neon (XHigh) (`dalebao516` Google AI Pro，仅本会话既有额度，无额外模型/账号/回退)
- **Protocol**: `v1.3.0`（已读 v1.3.0 / 资源卡；本轮由我在上述范围与资源执行，交回 PR #6 及原会话）
- **锁定冻结业务 SHA**: **`565e3c0c7b087f0e36ae6740d1854ec061c37390`**（含 `c56cdd8` pending NACK 修复 + `active_user_id` 墓碑修复，零后续优化或业务改动；`main` `ff5aedd` 与 `README.md` 零改动）
- **隔离工作树与离线构建**: `D:/wyl/voucher-engine-wt-frozen-1230`（detached `565e3c0`，clean），JAR SHA-256 `194e789d7c778fef0a2e555d4f9236ac0f72f3ecd1188f0be2b36b76bc784ebb`，6 队列 fail-closed 采集器 10/10 单测通过
- **当前实际是否已开跑压测**: **未开跑（核查确认无可安全清理的闲置终端/标签，保留全部活跃进程；Windows 可用内存仍为 `2,666 MB`，未达预检门槛，遵令未擅自扩大操作或降低配额口径）**。

---

## 一、终端与 Edge 浏览器只读核查结果（实际清理对象：0 个）

1. **`WindowsTerminal.exe`（PID `463548`，`WS = 2,824 MB` / `Private = 9,532 MB`）**：
   - 经只读进程树与 UI Automation 核查，该终端窗口**仅有 1 个标签页**（自 `2026-12-26 22:51` 运行至今），关联 `OpenConsole.exe`（PID `486388`）与 `powershell.exe`（PID `483432`），其下正在持续运行**实时飞书桥接监听进程**（PID `397152`，自 `2026-12-28 11:31` 处于实时监听状态）。
   - **处置**：**不存在闲置旧终端标签**；严禁关闭或重启该终端（否则会中断飞书转发），故 **0 清理、完整保留**。其 2.82 GB WS / 9.53 GB Private 源于多日持续运行累计的终端滚动缓冲。
2. **`msedge.exe`（PID `356960`，18 进程合计 WS ~`2.4 GB`）**：
   - 经只读窗口标题与 UIA 核查，浏览器**仅有 2 个页面**：主可见页为 **`Messenger - Feishu`**（渲染进程 PID `381788` 占 **`807 MB`**，属活跃通讯工具，不可关闭）；其余仅 1 个页面（另两个非扩展渲染进程合计约 `560 MB`），无法在不窥探页面内容的前提下证明无未保存工作或登录态，且即便关闭也远不足以将宿主机可用内存拉至 ≥ 5.5–6.0 GB。
   - **处置**：按“无法证明闲置则保留”红线，**0 清理、完整保留**。
3. **WSL `pts/*` 会话**：`pts/5`（`dsh` + `lark-cli` 飞书事件消费）与 `pts/6`（`dsh-panel-proxy`）均为活跃服务，严禁触动；`pts/2`/`pts/3` 仅两枚 `1.7 MB` 空 shell，合计不足 `4 MB`，无清理收益。
4. **ComfyUI**：按指令未再次重启，维持 `779.5 MiB` 健康空载、8188 队列为空。

---

## 二、清理前后内存实证（未泄露任何会话内容）

| 指标 | 核查前（ComfyUI 重启+`compact_memory`后） | 核查后（0 清理） | 说明 |
|---|---:|---:|---|
| Windows `Available MBytes` | `2,700 MB` | **`2,666 MB`（~2.60 GB）** | 低于 5 容器冻结压测安全门槛（≥ 5.5–6.0 GB） |
| Windows `Committed` | `57.49 GB` | **`56.40 GB`** | 相比 ComfyUI 重启前 `62.43 GB` 已净降 ~6 GB |
| WSL2 `MemAvailable` | `21 GiB` | **`21 GiB`** | WSL 内部余量充足，瓶颈在宿主机物理 RAM |
| 实际关闭终端 / Edge 标签数 | — | **0 / 0** | 全部为飞书桥接、飞书网页或不可证闲置页面 |

---

## 三、可行下一步（需 Owner 拍板，Agent 不擅自扩大动作）
1. **【推荐，保持 100% 严格 1229 同配额、零换页干扰】由 Owner 自行择机释放约 3.5–4.5 GB Windows 物理内存**：
   - 例如：在可控时机重启/切后台运行飞书桥接以关闭高内存 `WindowsTerminal`（可立刻释放 **`~2.8 GB` 物理 WS + `9.5 GB` Commit**），再辅以关闭暂不用的桌面应用（如 `WeChatAppEx` ~1.1 GB、`Xilinx XIC` 后台托盘 `0.41 GB` 或不再使用的 Edge 页面）。宿主机 `Available` 达到 ≥ 5.5–6.0 GB 后即刻以完全同配额启动 `565e3c0` 三指标实测。
2. **【备选，需 Owner 明确授权方可采用】**：
   - 若 Owner 不方便动飞书桥接终端或桌面应用，可二选一授权：① 允许在当前 `~2.6–2.8 GB` Windows 可用内存下直接试跑 1 轮（存在宿主机换页抬高 P99 的风险，我们将如实监测页面错误与容器延迟并判真伪）；或 ② 允许在明确标注「小堆口径」的前提下将 App/LoadGen 堆临时调小（注意会偏离 1229 `-Xmx2g / -Xmx1536m` 严格同配额口径，未经批准不执行）。
