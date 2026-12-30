# Voucher Frozen Baseline Capacity Status (`VOUCHER-FROZEN-CAPACITY-1230`)

- **Task ID**: `VOUCHER-FROZEN-CAPACITY-1230`
- **Leader**: EE317 Antigravity Desktop Gemini Neon (XHigh) (`dalebao516` Google AI Pro，仅本会话既有额度，无额外模型/账号/回退)
- **Protocol**: `v1.3.0`（已读 v1.3.0 / 资源卡；本轮由我在上述范围与资源执行，交回 PR #6 及原会话）
- **Owner 19:10 裁决锁定冻结业务 SHA**: **`565e3c0c7b087f0e36ae6740d1854ec061c37390`**（保留父提交 `c56cdd8` 迟到 NACK/RETURN/同步异常改走 Pending 修复 + `active_user_id` 墓碑修复；严格不引入 `409c846`/`d409a62`/`11aa749`/`c4aa42f` 或任何后续优化/业务改动；不提前开展精简优化）
- **Main Repository (`D:/wyl/voucher-engine-p0-fix-20261213`)**: `main` 保持 **`ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce`** 零改动，不改 `README.md`
- **Isolated Frozen Worktree**: `D:/wyl/voucher-engine-wt-frozen-1230`（detached HEAD `565e3c0`，clean）
- **Built Frozen Artifact JAR SHA-256**: `194e789d7c778fef0a2e555d4f9236ac0f72f3ecd1188f0be2b36b76bc784ebb`（97 个 runtime 依赖已解包；6 队列 fail-closed 采集器 `run_bench_frozen.py` 10/10 单测已通过）
- **当前实际是否已开跑压测**: **未开跑（安全预检未过）**。实时核查 EE317 CPU/GPU/IO 真空闲，但 Windows 物理可用内存经可逆 WSL `drop_caches` 后仍仅 **`2,708 MB`（~2.64 GB）**，低于 5 容器冻结压测安全门槛（实测常驻需 ~4.3–4.8 GiB + OS 缓冲 ≥ 5.5–6.0 GB）。未触动任何用户业务、容器、终端或会话；待安全余量释放后即刻自动按最小梯度开跑，无须另请示。

---

## 一、EE317 独立内存归属与空闲诊断（解答 Owner「没跑任务为何内存不足」）

### 1. 算力与 IO 状态（确认真空闲，无 Studio/渲染任务）
- **CPU**：总占用 **`0.55%`**；无 Studio / Blender / FFmpeg / 渲染任务运行。
- **GPU**：RTX 4080 `1,580 MiB / 16,376 MiB`（仅桌面合成，利用 11%）；无活跃训练或推理计算任务。
- **Disk IO**：`% Disk Time = 1.97%`，队列深度 `0`。

### 2. 31.79 GB 物理内存与 63.9–67.2 GB Commit 精确归属
- **Windows 可用物理内存**：`Available = 2,708 MB`（`Free = 920 MB` + `Standby = 1,751 MB`）；总物理 `32,549 MB`（31.79 GB），`Committed = 63.9–67.2 GB / 114.1–122.5 GB`（55%）。
- **已执行的可逆零影响动作**：在 WSL2 内执行 `sync && echo 3 > /proc/sys/vm/drop_caches`（仅释放约 200 MB Linux 页缓存，对运行中容器与进程零影响；WSL2 页缓存本身仅 801 MiB，已配置 `autoMemoryReclaim=dropcache`）。
- **主要物理内存与提交归属（Top 实测）**：

| 归属项 | 物理常驻（WS / Guest） | 私有提交（Private） | 说明 |
|---|---:|---:|---|
| **`comfy-wan22-i2v-comfyui-1`（WSL2 Docker 容器）** | **`6.69 GiB`**（WSL 内 `Inactive(anon) 7.28 GiB`；宿主机 `vmmemWSL` WS `2.08 GB` + Hyper-V guest 页） | `10.45 GB`（`vmmemWSL`） | 已运行 2 天、当前 CPU **`0.08%`** 完全空闲，但 Python 进程仍将加载的 Wan22 模型权重留在匿名内存中未释放；`.wslconfig` 上限 `memory=24GB` |
| **`WindowsTerminal.exe`**（PID `463548`） | **`3.47 GB`** | **`9.51 GB`** | 长运行终端回滚与渲染缓冲累计 |
| **Windows 内核池**（`Nonpaged 2.68 GB` + `Paged Resident 1.62 GB`） | **`4.30 GB`** | — | 系统/驱动常驻内核内存 |
| **`msedge`**（18 进程） | **`2.46 GB`** | `2.08 GB` | 浏览器常驻标签页 |
| **`Antigravity` + `language_server` + `ChatGPT` + `codex`** | **`2.38 GB`** | `3.69 GB` | 当前工作中的 AI 客户端与语言服务 |
| **`WeChatAppEx`**（9 进程）+ `svchost`（98 进程）+ `msedgewebview2`（22 进程） | **`2.79 GB`** | `3.89 GB` | 微信、系统服务与 WebView2 组件 |
| **`clash-verge`**（PID `56632`） | `0.21 GB` | **`4.53 GB`** | 代理前端长期运行内存提交膨胀（大部已换出至 pagefile） |
| **`Xilinx XIC` 后台更新程序**（`java.exe` PID `29284`） | `0.41 GB` | `0.75 GB` | `com.xilinx.xic.XIC -c -t` 常驻后台更新器 |

### 3. 压测所需安全内存估算与可行释放方案（由 Owner 决定，Agent 严禁擅停）
- **冻结 5 容器压测实测内存需求**（参考 `b0_http_c56cdd8` 实采常驻）：App `~2.50 GiB`（`-Xms2g -Xmx2g -XX:+AlwaysPreTouch`）+ LoadGen `~1.0–1.5 GiB` + MySQL `~0.47 GiB`（256M BP）+ MQ `~0.20 GiB` + Redis `~0.02 GiB` ≈ **`4.3–4.8 GiB` 常驻**，加 OS 缓冲建议宿主机 **`Available ≥ 5.5–6.0 GB`**，否则 5 容器起动即触发宿主机 pagefile 剧烈换页导致 P99 失真。
- **建议释放方案（按可逆性与影响从小到大排序）**：
  1. **【首选，释放约 6.5 GB 物理内存，单步即可达标】停止空闲 2 天的 `comfy-wan22-i2v-comfyui-1` 容器（或在 ComfyUI 内卸载模型权重）**：
     - 效果：立即释放 WSL2 内 `6.69 GiB` 匿名内存，配合 `autoMemoryReclaim=dropcache` 归还宿主机后，Windows 可用内存预计升至 **~8–9 GB**；
     - 影响：仅暂停闲置生图容器，后续使用时 `docker start` 即可恢复，**零影响任何终端、浏览器、代理或 AI 会话**。
  2. **【次选，释放约 3.2 GB 物理内存 + 9.5 GB Commit】由 Owner 清理旧终端标签或重启 `WindowsTerminal`**：
     - 影响：会关闭终端内未持久化的交互会话，须 Owner 自行操作。
  3. **【补充，合计释放约 2–3 GB 物理内存 + 5.3 GB Commit】关闭闲置 Edge 标签（`2.46 GB` WS）、退出 `Xilinx XIC` 后台托盘（`0.41 GB` WS）、或重启膨胀的 `clash-verge`（`4.53 GB` Private，重启瞬间断网几秒）**。

---

## 二、已就绪离线证据与冻结压测方案（安全预检一过即自动开跑）
- **隔离工作树**：`D:/wyl/voucher-engine-wt-frozen-1230` @ `565e3c0c7b087f0e36ae6740d1854ec061c37390`（`main` `ff5aedd` 零改动）
- **构建产物与工具**：`target/voucher-engine-1.0.0.jar`（SHA-256 `194e789d7c778fef0a2e555d4f9236ac0f72f3ecd1188f0be2b36b76bc784ebb`）、`/tmp/ve1230-tools/{OpenLoopLoadGen,NullHttpServer,DrainBenchLauncher}.class`
- **6 队列 fail-closed 采集器验证**：`/tmp/ve1230-harness/run_bench_frozen.py`（SHA-256 `eb63493e986178be6e1fda165aabf69847168c0005a7126c6335ac924612bb51`），10/10 单测原始日志：`D:/wyl/_archive/voucher-frozen-capacity-1230-raw-evidence/run_bench_frozen_fail_closed_parser.log`
- **既有 B0 审计与 Node.js vs Java 对比**：详见上一提交 `cc4b2d3`，结论不变（旧 B0 曾关闭 `timeout-scan`/`reconcile` 且缺 fail-closed 落盘，仅作梯度范围参考；本轮采用经独审的 Java `OpenLoopLoadGen` 兼容默认 Tomcat `Connection: close`，零 V2 性能参数混入）。
- **最小必要执行梯度（安全余量达标即跑）**：
  1. Metric A（15s HTTP，2,048 lanes）：`18k, 21k, 24k, 27k` 摸底 → 最高稳档 **3/3 复测** + 有效服务端首失败档（`lg_valid=True`）；
  2. Metric B（30s 持续落库，98% 窗口门槛，2,048 lanes）：`16k, 18k, 19k, 20k, 21k` 摸底 → 最高稳档 **3/3 复测** + 有效服务端首失败档（`lg_valid=True`）；
  3. Metric C（纯 MQ 排空，0 HTTP，单队列 `c4×b250`，`N=300,000 × 3`）：总均与 10–90% 稳态 TPS（不硬造失败档）。
- **已知业务历史缺口声明**：`565e3c0` 未含 7 天 `orderId` 退库守卫/HSCAN 去重、`RabbitQueueInspector` 缺队列/字段 fail-closed 与 `next_retry_time` 秒截断，测试报告将严格区分「正常负载对账通过」与「全部故障可靠性」，不修改业务代码。

## 待解除阻断
- [ ] **等待宿主机可用内存释放至 ≥ 5.5–6.0 GB**（当前 `2,708 MB`，推荐先由 Owner 停用或授权停用空闲 `comfy-wan22-i2v-comfyui-1`），预检通过后即按上述最小梯度自动执行三指标实测并归档回传 PR #6。
