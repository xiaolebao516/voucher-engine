# Voucher callback and capacity validation status — FINAL CLOSEOUT

- **Task ID**: `VOUCHER-CAPACITY-1229`
- **Leader**: EE317 Antigravity Desktop Gemini Neon (XHigh) (`dalebao516` Google AI Pro)
- **Protocol**: `v1.3.0` (`sha256:4407e45736efd7c07cc1a2fb7b55aa107bee7624400bf28fd6bc51c2d5fe56b9`)
- **Base `origin/main`**: `df87f19d0e70cd08b14719b851a8f60ac075ce05`
- **Fixed Production Application Code SHA (`src/` + `pom.xml` 零漂移)**: `c4aa42f426c824122a8086f03cab577bf5d47601`（Dot 已独审通过 77/77 & 14/14，生产限流默认配置未修改）
- **Final Feature Tip SHA（含 2,048-lane 有界边界补测、`REPRODUCE.md` 与 `README.md` 更新）**: `922e590cb23a3b1baa4fd285976dbacfe597e437`（`git diff c4aa42f..922e590cb23a3b1baa4fd285976dbacfe597e437 -- src/ pom.xml` 为空）
- **Integrated `origin/main` Head SHA**: `ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce`（已正式集成并推远端，未合并 PR #5）
- **Built Artifact JAR SHA-256**: `2c465f92e92f64f7ebc2e129f117416aa56b56221ac5bb260d2f17640059b1a3`（`target/voucher-engine-1.0.0.jar`）
- **Status**: **按 Dot `4f2e137` 最终独审结论与 Owner 授权完成有界 2,048-lane 容量边界补测、归档保全、`README.md` 更新、`origin/main` 正式集成及任务工作树/分支清理。PR #5 保持 OPEN Draft 仅作回传，待 Dot 复核本次新增有界边界归档 `v2_2_boundary_probe_fc.tar.gz`（83 文件）与 `main` 集成提交后关闭监听。**

---

## 一、新增有界 2,048-lane 容量边界补测（针对 `4f2e137` 终审仅余边界项，`c4aa42f` 零代码改动）
- **成因与方案**：原 1,024 lanes 下，`30k` 持续落库仅因第 29.99s 瞬时 123ms 尾延触达 `max_in_flight=1024` 致末尾缺 321 槽（`lg_valid=False`），`38k` HTTP 亦因 `1024` lanes 满槽耦合了 `disp_p99` 与 `http_p99`。在不改动 32 vCPU 配额、代码与任何可靠性配置前提下，仅通过 `run_bench.py` 内置参数扩至 **2,048 lanes（`16×128`）** 以按 Little's Law 解耦 30k–40k 下的发压器与服务端延迟。
- **2,048 lanes 空靶校准（`results/v2_2_boundary_probe_fc/null_cal_2048/`）**：
  - `50,000 req/s`：`written=250,000/250,000`（0 丢槽），`acc=49,985.6/s`，**`disp_p99=0.140ms`**，`http_p99=0.180ms`；
  - `65,000 req/s`：`written=325,000/325,000`（0 丢槽），`acc=64,999.6/s`，**`disp_p99=0.140ms`**，`http_p99=0.260ms`。
- **5 轮有界边界实测（全轮 `verified=True`、`pairs_sha256_equal=True`、`users_sha256_equal=True`、`9/9 durable & zero`、`pending=0`）**：

| 档位（主链路口径 `c4aa42f`，2,048 lanes） | 发压有效 | 服务端/落库指标 | 严格门禁判定 |
|---|---|---|---|
| **持续 30s @ `30,000`** | **`lg_valid=True`**（`disp_p99=0.14ms`, `0` 丢槽） | `acc=29,999.3/s`, `http_p99=29.48ms`, **`db_win=29,303.3 TPS`（`97.68% < 98%`）**, `db_mid=30,012.7`, `catchup=0.972s` | **`http_pass=True`, `sust_pass=False`**（有效发压下纯服务端首未过 98% 窗口落库门禁） |
| **持续 30s @ `32,000`** | **`lg_valid=True`**（`disp_p99=4.61ms`, `0` 丢槽） | `acc=31,998.1/s`, **`http_p99=46.78ms`**（紧贴 50ms 线）, `db_win=31,885.9 TPS`（`99.65%`）, `catchup=0.671s` | `sust_pass=True`（边缘单轮通过） |
| **持续 30s @ `34,000`** | **`lg_valid=True`**（`disp_p99=1.03ms`, `0` 丢槽） | `acc=33,999.5/s`, `http_p99=45.69ms`, **`db_win=33,074.1 TPS`（`97.28% < 98%`）**, `catchup=1.273s` | **`http_pass=True`, `sust_pass=False`**（再次有效发压下未过 98% 窗口落库门禁） |
| **HTTP 15s @ `38,000`** | `lg_valid=False`（`disp_p99=95.4ms`） | `acc=37,946.8/s`, `http_p99=71.78ms > 50ms`, `catchup=2.973s` | 端到端严格门禁未过（0/2，不冒称纯服务端首失败） |
| **HTTP 15s @ `40,000`** | **`lg_valid=True`**（`disp_p99=0.43ms`, `0` 丢槽） | `acc=39,910.2/s`, **`http_p99=50.86ms > 50.0ms`**, `db_win=39,309.1`, `catchup=0.915s` | **`http_pass=False`**（有效发压下纯服务端 HTTP P99 首失败） |

- **本地原始归档（不推公开 Git）**：`D:/wyl/_archive/voucher-capacity-1229-raw-evidence/v2_2_boundary_probe_fc.tar.gz`（83 文件，`113,251,740` bytes，SHA-256 `db46f1b11fdfb525a3bbdf5881a075311abf68603d171cd518fbddd40b86b850`；清单 `v2_2_boundary_probe_fc.SHA256SUMS`）。

---

## 二、最终三项容量指标与多口径总览（已同步至 `README.md`、`REPRODUCE.md` 与 `CAPACITY-ROLLUP.json`）
- **主链路口径（Owner 明确口径：`c4aa42f`，`rate-limit=false`，`timeout-scan` / `reconcile` / `pending-recovery` / `refund-relay` / `cache-refresh` / MySQL 双 1 / Redis AOF / 4 持久化分片全开）**：
  - **A. HTTP 15s**：已测最高 3/3 档 **`34,000 req/s`**（新 fail-closed 3/3 均 `33,993.1/s`, `http_p99=31.76ms`，**历史同口径累计 6/6**）；`36k` 单轮通过；`38k` 端到端严格门禁未过（0/2）；**`40k`**（2,048 lanes，`lg_valid=True, disp_p99=0.43ms`）纯服务端 `http_p99=50.86ms > 50ms` 首失败。
  - **B. 持续落库 30s**：已测最高 3/3 档 **`28,000 req/s`**（新 fail-closed 3/3 窗口落库均值 **`27,574.2 TPS`**、中段 **`27,992.1 TPS`**、`http_p99=27.13ms`、`db_catchup=0.716s`，**明确注明历史同口径累计 5/6**）；2,048 lanes 有效发压下 **`30k`** 首次未过 98% 窗口落库门禁（`29,303.3 TPS = 97.68%`），`32k` 边缘单轮通过（`http_p99=46.78ms`），`34k` 再次未过 98% 门禁（`33,074.1 TPS = 97.28%`）。
  - **C. 纯 MQ 排空（0 HTTP，N=500,000，统一 `c8×b500`）**：本机 4 核 MQ 接近满载已测最高 **`109,651.0 total TPS / 117,759.1 steady (10–90%) TPS`**（2 轮 fail-closed 均值，不硬造失败档）。
- **全功能限流对照（不改生产限流默认）**：同实例单 Redis 开启 `rate-limit=true`（实验阈值 `600k/100k, user=5/2`）下，HTTP/持续已测最高 3/3 档 **`10,000 req/s`**（`12k` 2/3、`14k` 1/3 或 0/3、`15k` 0/1），纯排空 `104,084.55 / 112,050`（`c8`×3）与 `100,521 / 125,057`（`c16`×3）。
- **B0 多变量归因**：已明确披露 B0 `24k` 在旧 512 lanes 下实受理 `23,997.87/s`（`http_p99=16.74ms`）仅因 `disp_p99=420ms` 违背发压门禁，不将 `18k → 34k` 全部归于单项；持续落库（`18k → 28k`）与纯排空（`28.4k → 109.7k`）为真实消费与批量持久化增益。
- **线上升级前置**：已有 Docker MySQL 卷上线前**必须先执行 `spec/migrations/003_tombstone_active_unique_key.sql`**（严禁旧 schema/新服务混跑）。

---

## 三、本地 5 份全量原始大包索引（`D:/wyl/_archive/voucher-capacity-1229-raw-evidence/`，完整保留，未推公开 Git）
1. `v2_2_boundary_probe_fc.tar.gz`（83 文件，`113,251,740` bytes，SHA-256 `db46f1b11fdfb525a3bbdf5881a075311abf68603d171cd518fbddd40b86b850`）— **待 Dot 最终核验**
2. `v2_2_main_pipeline_fc.tar.gz`（138 文件，`158,857,935` bytes，SHA-256 `ac84d514cc317d5e930f4c92a33f0e3656bc3b85683fce007721b5d1de2521b0`）— Dot 已独验通过
3. `v2_2_fc_confirm.tar.gz`（120 文件，`69,021,041` bytes，SHA-256 `f9e62e06a8076a63f4f13c3bfdbb1d2246d665f8a74cd1fbb0ab03475dd79ca6`）— Dot 已独验通过
4. `v2_2_full_features.tar.gz`（431 文件，`378,417,387` bytes，SHA-256 `44cfa3e74dedd044c0db0c4e7d6553c61f6be18c04f144b2de6683afbdb7812a`）— Dot 已独验通过
5. `ve1229-runs.tar.gz`（Dot 保全，582 文件，`793,996,737` bytes，SHA-256 `034a4b6909ba0ca15d1bfe3c2a7f14d9450471dd43d554cbc0035d0d0871ba57`）— Dot 已独验通过

---

## 四、结项集成、Notion 与清理状态
- **Git 正式集成**：主仓库 `D:\wyl\voucher-engine-p0-fix-20261213` 已先将本地 `main` 快进至原 `origin/main`（`df87f19`），并正式集成 `922e590cb23a3b1baa4fd285976dbacfe597e437` 后推送至 `origin/main`（`ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce`）；`git diff c4aa42f..ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce -- src/ pom.xml` 为空，集成后本地 `test_run_bench_fail_closed.py` 10/10 PASS 与 `mvn -q test-compile` 通过。
- **Notion 同步状态（如实说明）**：当前 EE317 会话未连接 Notion MCP/CLI 或 Notion 凭据，未执行 Notion API 写入；上述固定 SHA、三项容量指标、可靠性证据与归档路径已完整汇总供直接同步。
- **安全清理确认**：已核实 `origin/main` 含全部已审提交且无未提交改动后，已移除任务工作树 `D:\wyl\voucher-engine-wt-1229`、删除本地与远端临时任务分支 `feat/voucher-callback-capacity-1229`、清理 WSL 临时压测目录 `/tmp/ve1229-runs` 与 `/tmp/ve1229-tools`；保留本地 5 份归档压缩包与无关容器 `comfy-wan22-i2v-comfyui-1` 未触动；PR #5 (`report/voucher-capacity-1229`) 未合并，静候 Dot 核验 `v2_2_boundary_probe_fc.tar.gz` 与 `ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce` 后关闭 PR #5。
