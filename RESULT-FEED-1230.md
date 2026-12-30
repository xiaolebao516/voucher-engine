# Voucher Frozen Baseline Capacity Status (`VOUCHER-FROZEN-CAPACITY-1230`)

- **Task ID**: `VOUCHER-FROZEN-CAPACITY-1230`
- **Leader**: EE317 Antigravity Desktop Gemini Neon (XHigh) (`dalebao516` Google AI Pro，仅本会话既有额度，无额外模型/账号/回退)
- **Protocol**: `v1.3.0`（已读 v1.3.0 / 资源卡；本轮由我在上述范围与资源执行，交回 PR #6 及原会话）
- **锁定冻结业务 SHA**: **`565e3c0c7b087f0e36ae6740d1854ec061c37390`**（保留 `c56cdd8` pending NACK/RETURN 修复 + `active_user_id` 墓碑修复，零后续优化或业务改动；`main` `ff5aedd` 与 `README.md` 零改动）
- **隔离工作树与离线构建**: `D:/wyl/voucher-engine-wt-frozen-1230`（detached `565e3c0`，clean），JAR SHA-256 `194e789d7c778fef0a2e555d4f9236ac0f72f3ecd1188f0be2b36b76bc784ebb`，6 队列 fail-closed 采集器 10/10 单测通过
- **当前实际是否已开跑压测**: **尚未开跑（宿主机物理内存预检仍未达标，遵令未擅自扩大操作）**。已完成经 Owner 19:29 批准的 `comfy-wan22-i2v-comfyui-1` 单次重启并验证 8188 健康与队列无损，但实测发现原 ComfyUI 的 `6.69 GiB` 此前大部已被 Windows 换出至 `pagefile.sys`，重启 + `compact_memory` 虽回收了 **`5.1 GB` Windows Commit（`vmmemWSL` Private `10,323 -> 5,215 MB`）** 且使 WSL2 空闲达 `21 GiB`，但 Windows 物理可用内存仅恢复至 **`2,700 MB`（~2.64 GB）**，仍低于 5 容器安全门槛（≥ 5.5–6.0 GB）。

---

## 一、ComfyUI 单次授权重启实证与前后对比

1. **重启前实时安全核实**：
   - Studio/渲染进程：0；Windows CPU `1.08%`；
   - 容器身份：`/comfy-wan22-i2v-comfyui-1`（ID `f50d52a56564...`，镜像 `comfy-wan22-i2v-comfyui`，不删数据/卷）；
   - 实时队列：`GET http://127.0.0.1:8188/queue` → `{"queue_running": [], "queue_pending": []}`。
2. **执行操作（严格限权）**：仅执行 `docker restart comfy-wan22-i2v-comfyui-1` 一次 + 可逆 Linux `compact_memory` / `drop_caches`；**未重启 WSL / Windows / 代理 / 终端，未停任何其他服务**。
3. **重启后健康验证与内存实测**：
   - 容器 `41s` 内就绪，`GET http://127.0.0.1:8188/queue` → `{"queue_running": [], "queue_pending": []}`，`GET /system_stats` 正常返回（ComfyUI `0.37.0`），队列完全无损。

| 指标 | 重启前 | 重启后 + `compact_memory` | 变化与归因 |
|---|---:|---:|---|
| `comfy-wan22-i2v-comfyui-1` 内存 | `6.689 GiB` | **`779.5 MiB`** | 释放 `-5.93 GiB`（容器健康待命） |
| WSL2 `AnonPages` / `MemAvailable` | `7.53 GiB` / `15 GiB` | **`1.35 GiB` / `21 GiB`** | WSL 内部已释放 `~6.2 GiB` |
| Windows `vmmemWSL` Private / WS | `10,323 MB` / `2,259 MB` | **`5,215 MB` / `3,206 MB`** | 宿主机 Commit 回收 **`-5.1 GB`**；WS 反增 `+0.95 GB`（新启动 780 MiB 进物理内存） |
| Windows 总 `Committed` | `62.43 GB` | **`57.49 GB`** | 回收 **`-4.94 GB`** 提交（主要来自原已换出到 `pagefile.sys` 的旧页） |
| **Windows `Available MBytes`** | `3,520 MB` | **`2,700 MB`（~2.64 GB）** | **仍未达 ≥ 5.5–6.0 GB 安全门槛** |

---

## 二、为什么重启 ComfyUI 后 Windows 物理可用内存仍只有 2.7 GB？（精准归因）

- **关键发现**：重启前 `vmmemWSL` 虽然 Private 高达 `10.32 GB`，但其中约 `8 GB` 早已处于 Windows `pagefile.sys` 换出状态（物理常驻 WS 仅 `2.26 GB`）。因此重启 ComfyUI + `compact_memory` 实打实减少了 **`~5.1 GB` 的虚拟提交与页面文件压力**，但释放出的主要是页面文件空间而非宿主机物理内存；同时新启动 ComfyUI 读入 `780 MiB` 进物理 RAM，使 `vmmemWSL` WS 为 `3.21 GB`。
- **当前真正占满 31.79 GB 宿主机物理内存的 Top 归属**（总计已用 ~29.1 GB，仅余 `2.70 GB`）：
  1. Windows 内核池（Nonpaged `2.68 GB` + Paged Resident `1.62 GB`）：**`4.30 GB`**
  2. `vmmemWSL`（Docker Desktop + 空载 ComfyUI `780 MiB` + `dsh` `390 MiB` 等）：**`3.21 GB` WS**（`5.22 GB` Priv）
  3. **`WindowsTerminal.exe`**（PID `463548`）：**`2.93 GB` WS**（`9.53 GB` Priv）
  4. **`msedge`**（18 进程）：**`~2.46 GB` WS**
  5. **`Antigravity + language_server + ChatGPT + codex`**：**`~2.4 GB` WS**
  6. **`WeChatAppEx`（`~1.1 GB`）+ `svchost`（`~1.0 GB`）+ `Memory Compression`（`0.79 GB`）+ `msedgewebview2`（`0.66 GB`）+ `Xilinx XIC`（`0.41 GB`）+ `explorer/dwm/DingTalk/clash-verge`** 等桌面进程集合。
- **重要判断**：即便再彻底停止 ComfyUI 容器（`780 MiB -> 0`），也最多只能再腾出约 `0.7 GB` 物理内存（`2.7 -> ~3.4 GB`），仍不足 `5.5–6.0 GB`；**真正需要释放的是 Windows 桌面侧物理常驻内存**。

---

## 三、解除阻断的可行选项（待 Owner 决定，严禁 Agent 擅动桌面应用/终端）
1. **【推荐】由 Owner 在桌面侧主动释放约 3.5–5 GB 物理内存**：
   - 关闭闲置 `WindowsTerminal` 旧标签 / 重启 `WindowsTerminal`（可释放 **`~2.9 GB` 物理 WS + `9.5 GB` Commit**）；
   - 关闭暂不用的 `msedge` 标签页（可释放 **`~1.5–2.2 GB` 物理 WS**）或微信/Xilinx XIC 后台托盘（`~0.4–1.5 GB`）。
   - 上述完成后 Windows `Available MBytes` 预计升至 **`6–8 GB`**，即可零换页干扰、以完全相同的 1229 容器配额（`App 3g/-Xmx2g`、`LoadGen 2g/-Xmx1536m` 等）干净启动 `565e3c0` 三指标最小梯度实测。
2. **附注**：历史 Node.js → Java 溯源与 `24k / 512 lanes / disp_p99=420ms` 归属结论见上一提交 `32dd1f9`，本轮未做无意义重跑，未改动任何业务或 `main` 分支。
