# Voucher Frozen Baseline Capacity Status (`VOUCHER-FROZEN-CAPACITY-1230`)

- **Task ID**: `VOUCHER-FROZEN-CAPACITY-1230`
- **Leader**: EE317 Antigravity Desktop Gemini Neon (XHigh) (`dalebao516` Google AI Pro，仅本会话既有额度，无额外模型/账号/回退)
- **Protocol**: `v1.3.0`（已读 v1.3.0 / 资源卡；本轮由我在上述范围与资源执行，交回 PR #6 及原会话）
- **锁定冻结业务 SHA**: **`565e3c0c7b087f0e36ae6740d1854ec061c37390`**（保留父提交 `c56cdd8` pending NACK/RETURN 修复 + `active_user_id` 墓碑修复，零后续优化或业务改动；`main` `ff5aedd` 与 `README.md` 零改动）
- **隔离工作树与构建产物**: `D:/wyl/voucher-engine-wt-frozen-1230`（detached `565e3c0`），JAR SHA-256 `194e789d7c778fef0a2e555d4f9236ac0f72f3ecd1188f0be2b36b76bc784ebb`，6 队列 fail-closed 采集器 `run_bench_frozen.py` 10/10 单测通过
- **当前实际是否已开跑压测**: **仍未开跑（安全预检未通过）**。已按授权安全评估并实测 ComfyUI 内建 `/free` 接口（HTTP 200），仅释放 18 MiB，Windows 可用内存仍仅 **`2,459 MB`**，需 Owner 审批方可释放被 ComfyUI 进程堆持有的 `6.69 GiB`。

---

## 一、ComfyUI 内建 `/free` 实测证据与内存回收未达标根因

1. **安全前置核实（全只读）**：
   - Studio/渲染进程：无；整机 CPU `0.55%`，Disk IO `1.97%`（队列 0）。
   - ComfyUI 容器（`comfy-wan22-i2v-comfyui-1`，启动参数含 `--lowvram --disable-cuda-malloc --disable-dynamic-vram`）实时接口回读：
     - `GET http://127.0.0.1:8188/queue` → `{"queue_running": [], "queue_pending": []}`（0 运行、0 排队）；
     - `GET http://127.0.0.1:8188/system_stats` → `torch_vram_total = 44 MB`（无活跃推理）；
   - 源码核实 `/opt/ComfyUI/server.py:1195-1204` 与 `/opt/ComfyUI/main.py:386-402`：`POST /free` (`{"unload_models": true, "free_memory": true}`) 仅触发 `comfy.model_management.unload_all_models()`、`e.reset()`（执行节点缓存复位）与 `gc.collect()`，**不停止容器、不清空队列、不删除历史、可自动重载模型**。
2. **实际执行与前后量化对比**（调用 `POST http://127.0.0.1:8188/free` → `HTTP 200`，随后执行可逆 `sync && echo 3 > /proc/sys/vm/drop_caches` 并等待 13s）：

| 指标 | 调用 `/free` 前 | 调用 `/free` 后（t+13s） | 变化 |
|---|---:|---:|---:|
| `comfy-wan22-i2v-comfyui-1` 内存 | `6.705 GiB` | **`6.687 GiB`** | 仅 `-18 MiB` |
| WSL2 `AnonPages` / `MemAvailable` | `~7.55 GiB` / `15 GiB` | `7.53 GiB` / `15 GiB` | 基本无变化 |
| Windows `Available MBytes` | `2,741 MB` | **`2,459 MB`** | **未达 ≥ 5.5–6.0 GB 安全门** |
| Windows `vmmemWSL` WS / Private | `2,089 MB` / `10,406 MB` | `2,399 MB` / `10,331 MB` | 宿主机未获大块物理归还 |
| ComfyUI `/queue` | `[] / []` | `[] / []` | 容器与队列完全无损 |

3. **根因查证（日志与 `/proc/7/status`）**：
   - `docker logs --tail 20 comfy-wan22-i2v-comfyui-1` 显示前次 Wan22 161 帧渲染（耗时 `01:13:35`，峰值 `max_reserved=12.367 GB`）早已结束，调用 `/free` 仅打印 `[INFO] Using RAM pressure cache.`。
   - `/proc/7/status` 显示主进程 PID 7：`VmPeak = 161.68 GB`、`VmSize = 110.98 GB`、`VmRSS = 7,435,080 kB`、**`RssAnon = 6,901,720 kB`（~6.58 GiB）**、`VmPin = 0`、`VmLck = 0`。
   - **结论**：该 `6.69 GiB` 属于长跑 Wan22 推理后留存在 Python 进程内的 **glibc malloc arena / PyTorch CPU 分配器碎片及插件驻留匿名内存**，ComfyUI 内建 `/free`（`unload_all_models` + `gc.collect`）**无法将其归还 Linux 内核与 Windows 宿主机**，仅进程退出/容器重启才能释放。
4. **当前实际所需审批（未获批前严禁擅动）**：
   - **【最小影响推荐】请求 Owner 授权执行 `docker restart comfy-wan22-i2v-comfyui-1`（或临时 `docker stop` 待 B0 测完后 `docker start`）**：
     - 效果：PID 7 重启后即刻释放约 `6.5 GiB` 匿名内存（容器保持 8188 端口在线待命，新进程空载仅占 ~200–300 MB），配合 WSL 回收使 Windows 可用内存升至约 `8–9 GB` 满足安全预检；
     - 影响：仅重启闲置无队列的 ComfyUI 容器，**不触碰任何终端、代理、浏览器或 AI 会话**。
   - **备选（需 Owner 自行操作）**：关闭旧 `WindowsTerminal` 标签/重启终端（释放 `3.47 GB` WS / `9.51 GB` Priv）+ 关闭闲置 Edge（`2.46 GB` WS）或重启 `clash-verge`（释放 `4.53 GB` Priv）。

---

## 二、回答 Owner 19:12 追问：为何以前 Node.js 发压器换成了 Java？（严格依据一手提交与原始归档）

### 1. 先直接纠正核心误区：**`24k / 512 lanes / disp_p99 = 420ms` 是 Java 发压器，不是 Node.js！**
- 一手证据：`experiments/capacity-1229/results/b0_http_c56cdd8/http-burst_2_r24000_result.json`（提交 `c574154`，2026-12-29 实跑）。
- **实际工具**：正是 **2026-12-29 初版 Java `OpenLoopLoadGen.java`**（提交 `409c846`，参数 `--groups 16 --sockets-per-group 32` = `512 lanes`、`1024m` 堆、`long[]` 延迟数组），对象为默认 Tomcat `max-keep-alive-requests=100` 的 `c56cdd8`。
- **实测现象与归因**：服务端实受理 `23,997.87/s`（`http_p99=16.74ms`），但第 4 秒出现 ~400ms 卡顿（`per_sec_written[3]=15,025`, `max_in_flight=512`, `disp_p99=420.0ms`），属于**客户端并发槽位参数（512 lanes 偏小）+ 初版数组/GC 实现 + Tomcat 默认每 100 次请求断连重连**叠加所致，**与 Node.js 语言无关**。

### 2. 真实历史演进清单（提交、工具、瓶颈证据与切换时间）

| 阶段与时间 | 工具与源码/提交 | 真实参数与实测证据 | 当时瓶颈归因（区分语言 / 实现 / 并发参数） |
|---|---|---|---|
| **阶段 1**：2026-11-27–29 | **Node.js** `bench/load.js`（`52bcaeb` → `a09814c` → `161f86d`） | 8 进程 × 100 lanes，实测至 `4,000 QPS`（30 轮一致） | 早期问题是**统计口径与实现缺陷**（闭环 600 假排队、多进程未分 userId 区间、墙钟截断），修正后 4k 正常 |
| **阶段 2**：2026-12-21 | **Node.js** `experiments/archived-evidence/openloop-final/openloop_client.js`（`a6ca40a`，源自 `voucher-openloop-ebe7ba15`） | `node:20-alpine` 容器内 8×200 = 1,600 lanes，离线方案硬上限 `12,000 QPS`，锁死目标 `cap-openloop-app:8081` 及 `f1` 契约 | 切换进 Linux 容器是为了消除 **Windows ~15.6ms 定时器噪声**；该脚本设计上限仅 12k 且强绑定 `f1` 契约 |
| **阶段 3**：2026-12-21–23（Phase 2 `exp/mature-capacity-1221`） | **Node.js** 适配脚本 `scripts/ceil_probe.js`（`D:/wyl/_archive/voucher-branch-closeout-2026-12-23/PHASE2.md`） | 初期 `8×64=512` 空靶 `24k` 失败（`70,737/72,000, disp_p99=21.79ms`）；冷连 `18k` 失败（`disp_p99=90.85ms` 首 200ms 建连抖动）。**改为 `8×512=4,096` lanes + 错峰 GET 预连全员屏障后**：①空靶 `24k` `disp_p99=1.653ms`；②空靶 **`27k/30k` `disp_p99=1.65/1.71ms`**；③真实业务 **`24k×15s`** 实接并落库 360,000（窗内 `23,997.47/s`, **`disp_p99=2.66ms`**, `HTTP P99=14.77ms`, `phase2-long24k.txt`） | **实证反驳「Node 语言打不到 24k」**：早期失败主因是**并发参数（512 vs 4,096）与冷连接实现（缺预热屏障）**；补齐后 Node.js 空靶稳过 30k、实测稳过 24k×15s。当时未跑 27k/30k 实业务仅因 EE317 宿主空闲内存 5.2GB < 6GiB 门禁，并非 Node 语言撞墙 |
| **阶段 4**：2026-12-29 20:12（`409c846` → `11aa749`） | **Java** `experiments/capacity-1229/tools/OpenLoopLoadGen.java` | 初版 `512 lanes` 在 B0 `24k` 触发 `disp_p99=420ms`；随后升级为 `1,024` / `2,048` lanes + 紧凑 `int[]` 直方图 + `CLOCK_MONOTONIC`（空靶 2,048 lanes **`50k/65k` 均 `disp_p99=0.14ms`**） | **切换至 Java 的真实工程原因**（非 Node 性能实测败北）：① 复用了已钉死的 `eclipse-temurin:17-jre` 镜像，免引入额外 Node 镜像依赖；② 仓库现存 `openloop_client.js` 硬编码 `cap-openloop-app:8081` 与 12k 上限，Phase 2 脚本在归档 bundle 内且仅校准至 30k，而 12/29 四分片优化目标需覆盖 35k–65k；③ 单 JVM 原生字节 Socket + `int[]` 直方图可直接导出 `orderId\tuserId` TSV 并留足 65k 余量 |

### 3. 是否存在「同硬件、同并发」的 Node.js vs Java 严格对照？
- **明确结论：没有。** 历史上不存在同一宿主机、同一并发 lanes、同一预连屏障、同一统计实现下的 Node.js vs Java A/B 对照；上述各阶段均为**多变量同时变化**（语言运行时、连接数 `512/1,024/2,048/4,096`、冷连 vs 预热屏障、数组/GC 实现、时钟口径、Tomcat `max-keep-alive-requests`）。因此**绝不能将 12/29 的能力提升或旧 24k `disp_p99=420ms` 归咎于 Node.js 语言本身**；本轮也无需为语言之争另做无意义重跑，直接沿用经独审、2,048 lanes 空靶 65k `0.14ms` 且源码核实遵循 `Connection: close` 的 Java `OpenLoopLoadGen.java` 测冻结版 `565e3c0` 即可。

---

## 待解除阻断
- [ ] **待 Owner 审批释放内存方案**（推荐最小影响：`docker restart comfy-wan22-i2v-comfyui-1` 或临时 `docker stop` 释放 `~6.5 GiB` PID 7 滞留匿名内存），待 Windows `Available ≥ 5.5–6.0 GB` 安全预检通过后即刻自动执行冻结版 `565e3c0` 三指标最小必要实测。
