# Voucher Frozen Baseline Capacity Final Report (`VOUCHER-FROZEN-CAPACITY-1230`)

- **Task ID**: `VOUCHER-FROZEN-CAPACITY-1230`（冻结学习封板三指标对照实验 — 严格不引入任何后续优化，不改 `main` / `README.md`，不合并实验）
- **Leader**: EE317 Antigravity Desktop Gemini Neon (XHigh)（`dalebao516` Google AI Pro 既有额度，无额外模型/账号/回退）
- **Protocol**: `v1.3.0`（本报告为 Leader 自测与本地全量归档证据，**尚未经 Dot 独立验收**，自测不冒充独立验收）
- **锁定冻结业务 SHA**: **`565e3c0c7b087f0e36ae6740d1854ec061c37390`**（含父提交 `c56cdd8` pending NACK/RETURN/同步发布异常修复 + `active_user_id` 墓碑修复，零后续 `409c846`/`d409a62`/`11aa749`/`c4aa42f` 或新业务改动）
- **冻结构建 JAR SHA-256**: `194e789d7c778fef0a2e555d4f9236ac0f72f3ecd1188f0be2b36b76bc784ebb`（`D:/wyl/voucher-engine-wt-frozen-1230/target/voucher-engine-1.0.0.jar`，detached `565e3c0`，`git status` clean）
- **主仓保护校验**: `D:/wyl/voucher-engine-p0-fix-20261213` 保持 `main = ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce` 干净零改动，`README.md` 零改动
- **当前状态**: **全部 30 轮实测（Stage 1 + Stage 2 + Stage 3）完成，30/30 严格 fail-closed 对账通过（累计 13,827,184 笔真实订单，零丢单/零超卖/零重单/零非 0 状态行），本地原始归档 `427/427` 文件 `sha256sum -c` 全部通过；提交至 PR #6 等待 Dot 独立验收。**

---

## 一、核心结论一览与同口径优化对照（供 Owner 复盘与后续精简优化基准）

在**完全相同的 32 vCPU 容器隔离拓扑、同一套 2,048-lane 已校准 Java 开环发压器、同一主链路口径（仅关限流 `rate-limit=false`，其余全部可靠性任务与持久化红线全开）及同一套严格 fail-closed 逐单核验**下，冻结封板 `565e3c0`（零 V2 性能参数）与当前主线优化版 `c4aa42f`（`main = ff5aedd`）的真实纯服务端+配置对照如下：

| 指标 | 冻结基线 `565e3c0`（单队列默认，零 V2 性能参数，30 轮新实测） | 主线优化版 `c4aa42f`（4 分片+全优化，同 32 vCPU / 仅关限流） | 真实净提升（同发压器同口径） |
| --- | --- | --- | --- |
| **指标 A：HTTP 成功受理 QPS（15s 开环）** | **已测最高 3/3 稳定档 `24,000 req/s`**（均 `23,993.4/s`，`disp_p99=0.15ms`，**`http_p99=7.86ms`**，`http_max≤45.4ms`）；`25k` 1/1 探针通过；`26k` 起出现 1–2.5s 尖刺（`26k` 2/3、`27k` 1/2、`28k` 1/1）；`30k`/`32k` 饱和坍塌至 **`25.87k–26.14k/s`**（0/1，端到端严格门禁未过） | **已测最高 3/3 档 `34,000 req/s`**（新 3/3 均 `33,993.1/s`，`http_p99=31.76ms`，历史同口径累计 6/6）；`36k` 1/1；`38k` 0/2 端到端未过；`40k` 有效发压下纯服务端首失败（`http_p99=50.86ms`） | **`+10,000 req/s`（`+41.7%`）**<br>注：澄清旧 B0 512 lanes 造成的 `18k→34k` 假象 |
| **指标 B：正常开环持续落库 TPS（30s 开环，98% 窗口 + `catchup≤2.0s`）** | **已测最高 3/3 稳定档 `18,000 req/s`**（窗口落库均 **`17,918.7 TPS`**，中段 **`17,994.5 TPS`**，`http_p99=3.43ms`，`catchup=0.558s`，`mq_peak=0`）；**首个有效发压纯服务端失败档 `19,000 req/s`（0/2，双轮 `lg_valid=True, disp_p99=0.09ms`，`97.80% / 97.56% < 98%`）**；`20k/21k/22k` 均 `1/2` 波动（`lg_valid=True`）；`24k` 硬坍塌（0/1，`18,651.9 TPS`，`mq_peak=5,707`） | **已测最高 3/3 档 `28,000 req/s`**（新 3/3 窗口落库均 **`27,574.2 TPS`**，中段 `27,992.1 TPS`，`http_p99=27.13ms`，`catchup=0.716s`，历史累计 5/6）；有效发压下 `30k` 首未过 98% 门禁（`29,303.3 TPS = 97.68%`），`32k` 边缘 1/1，`34k` 0/1 | **`+9,655.5 TPS`（`+53.9%` / `+10k` 稳定档）** |
| **指标 C：纯 MQ 积压排空 TPS（0 HTTP，真实持久化预积压）** | **单队列 `c4×b250` 已测最高（N=300k × 3 轮均值）**：**`27,726.9 total TPS`**（`26,234.8–29,083.3`）/ **`31,426.3 steady (10–90%) TPS`**（`27,579.4–34,726.6`）；无硬造失败档 | **4 分片 `c8×b500` 已测最高（N=500k × 2 轮均值）**：**`109,651.0 total TPS` / `117,759.1 steady (10–90%) TPS`**（4 核 MQ 近满载，无严格首失败档） | **`3.95×` 总排空 / `3.75×` 稳态排空** |

> **关键工程发现（为什么 `565e3c0` 在 24k HTTP / 18k 持续落库 / 27.7k 纯排空触顶）**：
> 1. **HTTP 层（24k 稳、26k 现 1–2.5s 尖刺、30k 坍塌至 ~26k）**：冻结版 Tomcat 保持 100% 默认（`max-keep-alive-requests=100`，200 线程），每 100 个请求即触发 `Connection: close` 建拆连接风暴（在 26k QPS 下每秒重建 ~260 次 TCP 连接），叠加未优化的受理热路径与单队列消费线程争抢 12 核 App CPU，导致 26k 起 `http_max` 从 `40.9 ms` 突增至 `989.8–2,469.1 ms`，30k/32k 时 `http_p99` 飙升至 `529–760 ms` 回压占满全部 2,048 条发压连接。
> 2. **持续落库层（18k 稳 3/3，19k 0/2 纯服务端首失败，20k–22k 1/2 抖动）**：冻结版采用默认 `256M` InnoDB Buffer Pool + MySQL 双 1 + `hikari=10` + 单队列 `c4×b250`（未开启多行批写优化）。`18k` 以内刷盘余量充足（`catchup ≤ 0.85s`、`mq_peak=0`）；从 `19k` 起受 `256M` BP 脏页刷新/检查点抖动与单队列消费竞争影响，30s 窗口内落库比例跌破 98% 或追平超 2.0s，已丧失稳定 3/3 能力，至 `24k` 出现持续正向堆积斜率（`+113.16 msg/s`、`mq_peak=5,707`）。
> 3. **纯排空层（27.7k total / 31.4k steady）**：在 0 HTTP 干扰下，单队列 `c4×b250` + `hikari=10` + `256M` BP + 原 MyBatis 批写路径天然受限于单队列串行消费度与小缓冲池刷盘速度。

---

## 二、固定硬件、软件配置与统计口径（零 V2 性能参数混入）

### 1. 隔离资源配额（与 `VOUCHER-CAPACITY-1229` 完全一致，总计 32 vCPU）
- **App 容器 (`ve1230-app`)**：`cpus 0-11`（12 核），`3g` 内存，`-Xms2g -Xmx2g -XX:+UseG1GC`
- **MySQL 8.0 (`ve1230-mysql`)**：`cpus 12-17`（6 核），`2g` 内存，**`innodb_buffer_pool_size=268435456`（默认 `256M`）**，`sync_binlog=1`，`innodb_flush_log_at_trx_commit=1`，`log_bin=1`，`transaction_isolation=REPEATABLE-READ`，`max_connections=200`，`mysql_extra=""`（零 Redo 调大）
- **RabbitMQ (`ve1230-mq`)**：`cpus 18-21`（4 核），`1536m` 内存，`+S 4:4 +A 8`，**单下单队列 `order.create.queue` + 5 辅助队列 = 6 条全 `durable=true` 持久化队列**（`order.create.queue`, `order.retry.5s.queue`, `order.retry.30s.queue`, `order.dlq.queue`, `order.delay.queue`, `order.timeout.dlq`）+ Publisher Confirm + `mandatory` + DB 提交后手动 ACK
- **Redis (`ve1230-redis`)**：`cpus 22-23`（2 核），`1g` 内存，`maxmemory=768mb`，`appendonly=yes`，`appendfsync=everysec`，`maxmemory-policy=noeviction`，`redis_extra=""`（无 `--io-threads 2`）
- **LoadGen (`OpenLoopLoadGen`)**：`cpus 24-31`（8 核），`2g / -Xmx1536m`，`16 groups × 128 sockets = 2,048 lanes`（空靶校准 `50k` / `65k` `disp_p99 = 0.14 ms`）

### 2. 应用冻结配置（100% 保持 `565e3c0` 原实现与默认参数，仅关限流）
- **主链路开关**：`rate-limit.enabled=false`（不改生产默认文件，仅实验启动参数覆盖）；`timeout-scan.enabled=true`、`reconcile.enabled=true`、`pending-recovery.enabled=true`、`refund-relay.enabled=true`、`cache-refresh.enabled=true` **全部开启**。
- **冻结默认业务/中间件参数**：`order-queue-shards=1`（旧版无分片参数，harness 不传递 V2 参数）、`consumer.concurrency=4`、`consumer.batch-size=250`、`consumer.prefetch=500`、`consumer.receive-timeout=10`、`hikari.maximum-pool-size=10`、`pub=4 connections × 8 channels / 4 callbacks`、`buckets=16`、`app_extra=""`（Tomcat 100% 默认：200 线程、`max-keep-alive-requests=100`）。

### 3. 压测器选型说明与统计/门禁口径
- **为何使用已校准 Java `OpenLoopLoadGen`（2,048 lanes）而非旧 Node.js 脚本**（详证见本 PR 前序提交 `32dd1f9`）：
  1. 原仓库 `565e3c0` 及 `1229` 链路无内置 Node.js 压测器，且经实查原始档案，此前 B0 `24k / 512 lanes / disp_p99=420.0ms` 实为早期 Java `OpenLoopLoadGen`（`409c846`）受限于 `512 lanes` 与 `Tomcat max-keep-alive-requests=100`，**并非 Node.js**；历史 `PHASE2.md` 的 Node.js（`8×512` + pre-warm）也曾跑过空靶 `30k`（`1.71ms`）与实业 `24k×15s`（`2.66ms`），历史不存在同硬件同并发 Node vs Java A/B 对照。
  2. `OpenLoopLoadGen.java:452-485` 原生解析 `Connection: close` 并自动重连，可无损兼容冻结版默认 `max-keep-alive-requests=100`，同时输出逐单 `(orderId, userId)` TSV 与精确 `CLOCK_MONOTONIC` 调度延迟（`disp_p99`），并已在 1229 独立验收中经 `50k/65k` 空靶校准，确保本次与 `c4aa42f` 的对比完全控制发压端变量一致。
- **统计与判定口径**：
  - `loadgen_valid`：`planned_slots == written_total` 且 `disp_p99_ms <= 5.0`；
  - `http_pass`（指标 A）：`loadgen_valid=True`、`accepted_in_window_qps >= 0.99 * rate`、`http_p99_ms <= 50.0`、`verified=True`；
  - `sustained_pass`（指标 B）：`http_pass=True`、`window_db_tps >= 0.98 * accepted_in_window_qps`、`post_window_db_catchup_sec <= 2.0`、`verified=True`；
  - `post_window_db_catchup_sec`：发压窗口结束至 MySQL `COUNT(*)` 达到全部受理单数的耗时；`post_window_all_quiet_sec`：至 MySQL、Redis Pending、6 条 MQ 队列全部归零静默的耗时（两者严格区分，不混写）；
  - `total_drain_tps` / `steady_10_90_tps`（指标 C）：预装 `300,000` 条持久化消息且确认 `HTTP=0`、MQ `ready=300,000` 后启动消费，`N / total_drain_sec` 为总均排空 TPS，`(c90 - c10) / (t90 - t10)` 为 10–90% 稳态排空 TPS；
  - `verified=True`（严格 fail-closed 逐单核验，`run_bench_frozen.py` 经 `10/10` 解析单测通过）：`http_pairs_sorted_sha256 == db_pairs_sorted_sha256`、`redis_users_sorted_sha256 == db_users_sorted_sha256`、16 桶库存守恒、`db_non_zero_status_orders == 0`、`redis_pending == 0`、终态原始 `/api/queues/%2f` JSON 严格校验 6/6 队列 `durable=true` 且 `messages_ready == 0` & `messages_unacknowledged == 0`（严禁缺项/bool/字符串/负值默认 0）。

---

## 三、全部 30 轮原始实测明细（30/30 `verified=True`，累计 13,827,184 笔订单零差错）

### 1. 指标 A：15s 开环 HTTP 受理梯度与临界复测（共 14 轮）

| 组别 / Tag | 目标 Rate | `lg_valid` | `http_pass` | 实受理 QPS | `disp_p99` | `http_p99` | `http_max` | 窗口 DB TPS | `db_catchup` | `all_quiet` | 实核订单 / 对账 |
| --- | ---: | :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `stage1/http-burst_1_r18000` | 18,000 | True | **PASS** | 17,999.27 | 0.19 ms | 6.78 ms | 77.8 ms | 17,461.60 | 0.476 s | 5.123 s | 270,000 / PASS |
| `stage1/http-burst_2_r21000` | 21,000 | True | **PASS** | 20,999.73 | 0.11 ms | 4.06 ms | 36.1 ms | 19,985.87 | 1.466 s | 6.531 s | 315,000 / PASS |
| `stage1/http-burst_3_r24000` | **24,000** | True | **PASS (1/3)** | 23,992.53 | 0.16 ms | 7.98 ms | 45.4 ms | 21,311.01 | 1.951 s | 6.180 s | 360,000 / PASS |
| `stage2/http-burst_1_r24000` | **24,000** | True | **PASS (2/3)** | 23,995.73 | 0.15 ms | 6.95 ms | 31.6 ms | 21,558.28 | 1.439 s | 5.147 s | 360,000 / PASS |
| `stage2/http-burst_2_r24000` | **24,000** | True | **PASS (3/3)** | 23,992.00 | 0.15 ms | 8.66 ms | 37.9 ms | 20,231.63 | 2.322 s | 6.207 s | 360,000 / PASS |
| `stage2/http-burst_3_r25000` | 25,000 | True | PASS (1/1) | 24,994.47 | 0.11 ms | 8.67 ms | 40.9 ms | 20,170.65 | 3.678 s | 8.604 s | 375,000 / PASS |
| `stage2/http-burst_4_r26000` | 26,000 | True | PASS (1/3) | 25,994.07 | 0.15 ms | 15.07 ms | **989.8 ms** | 19,261.77 | 6.281 s | 11.246 s | 390,000 / PASS |
| `stage3/http-burst_1_r26000` | 26,000 | True | PASS (2/3) | 25,994.07 | 0.16 ms | 40.18 ms | **1,018.1 ms** | 19,536.03 | 9.691 s | 16.636 s | 390,000 / PASS |
| `stage3/http-burst_2_r26000` | 26,000 | False* | **FAIL (2/3)** | 25,954.47 | 138.00 ms | **98.67 ms** | **2,469.1 ms** | 17,479.96 | 9.950 s | 13.504 s | 390,000 / PASS |
| `stage1/http-burst_4_r27000` | 27,000 | False* | **FAIL (0/1)** | 26,991.00 | 177.00 ms | **62.19 ms** | **2,112.2 ms** | 19,646.12 | 5.932 s | 11.676 s | 405,000 / PASS |
| `stage2/http-burst_5_r27000` | 27,000 | True | PASS (1/2) | 26,997.07 | 0.11 ms | 13.92 ms | **1,515.1 ms** | 19,090.08 | 6.797 s | 13.028 s | 405,000 / PASS |
| `stage3/http-burst_3_r28000` | 28,000 | True | PASS (1/1) | 27,989.27 | 0.16 ms | 17.48 ms | **1,013.8 ms** | 21,003.20 | 5.388 s | 13.358 s | 420,000 / PASS |
| `stage3/http-burst_4_r30000` | **30,000** | False* | **FAIL (0/1)** | **26,140.27** | 1,620.00 ms | **760.00 ms** | **2,125.0 ms** | 18,027.82 | 7.079 s | 12.170 s | 394,152 / PASS |
| `stage3/http-burst_5_r32000` | **32,000** | False* | **FAIL (0/1)** | **25,868.20** | 2,967.00 ms | **529.00 ms** | **3,434.8 ms** | 18,287.25 | 8.764 s | 14.137 s | 390,258 / PASS |

> \* 口径严谨说明：`26k` 第 3 轮、`27k` 第 1 轮及 `30k/32k` 因服务端 `1.0–3.4 s` 长尾阻塞导致响应积压回压 2,048 条发压连接、触发 `disp_p99 > 5 ms`（`lg_valid=False`），严格归类为“**端到端严格门禁未过（由服务端长尾回压引起）**”；`30k/32k` 实测受理不升反降至 `~25.9k–26.1k/s`，对照同发压器空靶 `50k/65k`（`0.14 ms`）及优化版 `c4aa42f` 同 2,048 lanes 稳过 `34k`（`0.14 ms`），可明确排除发压器算力不足。因此指标 A 严格结论：**已测最高 3/3 稳定档为 `24,000 req/s`（`25k` 仅 1/1 探针未复测）；`26k–28k` 进入 1–2.5s 尖刺边际失稳区；`30k/32k` 饱和坍塌至 ~26k。**

### 2. 指标 B：30s 正常开环持续落库梯度与临界复测（共 13 轮）

| 组别 / Tag | 目标 Rate | `lg_valid` | `sustained_pass` | 实受理 QPS | `disp_p99` | `http_p99` | 窗口 DB TPS（占比） | 中段稳态 DB TPS | `db_catchup` | `all_quiet` | `mq_peak` | 实核订单 / 对账 |
| --- | ---: | :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `stage1/sustained_1_r16000` | 16,000 | True | **PASS** | 16,000.00 | 0.14 ms | 2.71 ms | 15,951.13 (99.69%) | 16,006.69 | 0.544 s | 4.740 s | 0 | 480,000 / PASS |
| `stage1/sustained_2_r18000` | **18,000** | True | **PASS (1/3)** | 17,997.87 | 0.14 ms | 3.12 ms | 17,887.11 (99.38%) | 17,976.19 | 0.354 s | 5.843 s | 0 | 540,000 / PASS |
| `stage2/sustained_1_r18000` | **18,000** | True | **PASS (2/3)** | 18,000.00 | 0.13 ms | 3.66 ms | 17,956.32 (99.76%) | 18,021.16 | 0.475 s | 5.863 s | 0 | 540,000 / PASS |
| `stage2/sustained_2_r18000` | **18,000** | True | **PASS (3/3)** | 17,999.97 | 0.15 ms | 3.51 ms | 17,912.72 (99.52%) | 17,986.14 | 0.846 s | 5.212 s | 0 | 540,000 / PASS |
| `stage1/sustained_3_r19000` | **19,000** | **True** | **FAIL (0/2)** | 18,999.57 | **0.09 ms** | 4.62 ms | **18,581.49 (97.80%)** | 18,618.98 | 1.600 s | 4.672 s | 5 | 570,000 / PASS |
| `stage2/sustained_3_r19000` | **19,000** | **True** | **FAIL (0/2)** | 19,000.00 | **0.09 ms** | 4.04 ms | **18,535.48 (97.56%)** | 19,004.43 | 1.122 s | 4.857 s | 0 | 570,000 / PASS |
| `stage1/sustained_4_r20000` | 20,000 | True | PASS (1/2) | 19,997.33 | 0.14 ms | 4.98 ms | 19,811.36 (99.07%) | 19,994.89 | 0.294 s | 9.330 s | 395 | 600,000 / PASS |
| `stage2/sustained_4_r20000` | 20,000 | **True** | **FAIL (1/2)** | 19,999.20 | 0.14 ms | 3.29 ms | 19,852.56 (99.27%) | 20,027.06 | **2.814 s** | 9.030 s | 0 | 600,000 / PASS |
| `stage1/sustained_5_r21000` | 21,000 | **True** | **FAIL (1/2)** | 20,999.40 | 0.09 ms | 7.39 ms | **19,382.32 (92.30%)** | 19,580.06 | **2.555 s** | 8.770 s | 3,095 | 630,000 / PASS |
| `stage2/sustained_5_r21000` | 21,000 | True | PASS (1/2) | 20,998.87 | 0.10 ms | 6.53 ms | 20,636.66 (98.28%) | 20,982.42 | 0.927 s | 8.506 s | 128 | 630,000 / PASS |
| `stage3/sustained_1_r22000` | 22,000 | True | PASS (1/2) | 21,996.83 | 0.15 ms | 4.42 ms | 21,800.76 (99.11%) | 22,002.47 | 0.423 s | 5.993 s | 0 | 660,000 / PASS |
| `stage3/sustained_2_r22000` | 22,000 | **True** | **FAIL (1/2)** | 21,999.50 | 0.15 ms | 6.57 ms | **21,054.68 (95.71%)** | 21,425.60 | 1.426 s | 4.779 s | 1,388 | 660,000 / PASS |
| `stage3/sustained_3_r24000` | **24,000** | False* | **FAIL (0/1)** | **22,687.03** | 1,942.00 ms | **618.00 ms** | **18,651.85 (82.21%)** | 18,095.27 | **7.919 s** | 14.026 s | **5,707** | 682,774 / PASS |

> **指标 B 严格结论**：**已测最高 3/3 稳定档为 `18,000 req/s`（窗口落库均 `17,918.72 TPS`，中段 `17,994.50 TPS`，`catchup=0.558 s`）**；**首个有效发压纯服务端失败档为 `19,000 req/s`（0/2，双轮 `lg_valid=True, disp_p99=0.09 ms`，窗口落库 `97.80% / 97.56%` 低于 98% 门槛）**；`20k/21k/22k` 全部 `lg_valid=True` 但均呈 `1/2` 间歇落库/追平违例（InnoDB `256M` BP 刷盘抖动）；`24k` 进入硬坍塌（队列持续净增长 `+113.16 msg/s`，`mq_peak=5,707`，`catchup=7.919 s`）。

### 3. 指标 C：纯 MQ 积压排空 TPS（0 HTTP，单队列 `c4×b250`，`N = 300,000 × 3`）

| 组别 / Tag | 预积压条数 `N` | 总耗时 | 总均排空 TPS | 10–90% 稳态排空 TPS | 采样区间 (`t10/c10 -> t90/c90`) | `db_catchup` | `all_quiet` | 实核订单 / 对账 |
| --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- |
| `stage1/pure_drain_r1_n300000` | 300,000 | 10.3152 s | **29,083.29** | **27,579.39** | `3.0344s / 99,200 -> 10.3152s / 300,000` | 0.091 s | 4.281 s | 300,000 / PASS |
| `stage1/pure_drain_r2_n300000` | 300,000 | 10.7671 s | **27,862.66** | **34,726.64** | `3.1417s / 98,950 -> 8.1753s / 273,750` | 0.094 s | 4.079 s | 300,000 / PASS |
| `stage1/pure_drain_r3_n300000` | 300,000 | 11.4352 s | **26,234.78** | **31,972.92** | `0.9817s / 30,800 -> 8.5162s / 271,700` | 0.123 s | 3.273 s | 300,000 / PASS |
| **3 轮均值** | **300,000** | **10.8392 s** | **`27,726.91`** | **`31,426.32`** | 0 HTTP 干扰，先真实预装后启消费 | **0.103 s** | **3.878 s** | **3/3 PASS** |

> 注：纯排空不硬造失败档，仅称冻结版单队列 `c4×b250` + `hikari=10` + `256M` BP 在 0 HTTP 下的实测最高排空吞吐；R1 因采样步长 `c90` 恰好落在完成点 `300,000`，故其稳态斜率包含末段收敛而略低于总均，R2/R3 均反映中段 `32k–34.7k` 峰值速率。

---

## 四、可靠性边界明确区分（普通负载对账 vs 历史已知故障可靠性缺口）

1. **普通负载数据一致性（已实证 30/30 通过）**：
   - 本次 30 轮共受理并落库 **`13,827,184` 笔真实订单**，全部通过逐单 `(orderId, userId)` 排序 SHA-256 双向相等、Redis/MySQL 用户集合排序 SHA-256 相等、16 桶库存守恒、`db_non_zero_status_orders == 0`、`redis_pending == 0` 及 6/6 持久化 MQ 队列终态严格整数 `0` 校验（零丢单、零超卖、零重复订单、零残留）。
2. **`565e3c0` 仍存在的 3 项历史已知故障可靠性缺口（按冻结要求未修复，不得宣称具备终版 `c4aa42f` 全故障可靠性）**：
   - **缺口 1**：`seckill_rollback.lua` 无 7 天原子 `orderId` 退库守卫，且 `SeckillPendingRecoveryTask` 无 `HSCAN` 批内去重（该修复在 `409c846` 引入；在重复扫描/同用户极短窗口复领竞态下存在错退新单库存风险）。
   - **缺口 2**：`RabbitQueueInspector` 对 AMQP `getQueueInfo == null` 与 Management HTTP 200 缺追踪队列/缺计数字段均默认记 `0`、非 fail-closed（该修复在 `c4aa42f` 引入；极端队列缺失/API 残缺场景下无法拦截误补偿或静默对账）。
   - **缺口 3**：`OrderTimeoutScanTask` / `LocalMessageService` 的 `next_retry_time` 未做秒级截断（MySQL `DATETIME(0)` 半秒进位问题，在 `11aa749` 修复）。

---

## 五、可复现执行指令与本地原始归档索引（大包保留本地，不推公开 Git）

### 1. 复现核心指令（完整脚本已内置于归档 `ve1230-runs/_harness/`）
```bash
# 1) 隔离冻结工作树（绝不触碰 main ff5aedd）
git -C D:/wyl/voucher-engine-p0-fix-20261213 worktree add --detach D:/wyl/voucher-engine-wt-frozen-1230 565e3c0c7b087f0e36ae6740d1854ec061c37390
# 2) 解析器 10/10 fail-closed 单测
python3 -B /tmp/ve1230-harness/test_run_bench_frozen_fail_closed.py
# 3) 三阶段实测（均使用 --order-queue-shards 1 --consumer-concurrency 4 --consumer-batch-size 250 --consumer-prefetch 500
#    --hikari-max-pool 10 --mysql-buffer-pool 256M --mysql-extra="" --redis-extra="" --app-extra=""
#    --loadgen-groups 16 --loadgen-sockets-per-group 128 --rate-limit-enabled false --timeout-scan-enabled true --reconcile-enabled true）
bash ve1230-runs/_harness/run_frozen_stage1.sh
bash ve1230-runs/_harness/run_frozen_stage2.sh
bash ve1230-runs/_harness/run_frozen_stage3.sh
```

### 2. 本地归档与本 PR 随附轻量化汇总清单
本地归档目录：`D:/wyl/_archive/voucher-frozen-capacity-1230-raw-evidence/`（427 个原始文件全量经 `sha256sum -c` 通过）：

| 文件名 | 大小 (Bytes) | SHA-256 | 说明 |
| --- | ---: | --- | --- |
| `ve1230-frozen-565e3c0-runs.tar.gz` | 373,161,096 | `9408f21d80c426d121695310da95788d69c3aee5fe58aad30a89c1a6419ae6bc` | 全部 30 轮原始 pair/DB/Redis/MQ/samples/logs + `_harness`（共 427 文件，**仅存本地，未推 Git**） |
| `ve1230-frozen-565e3c0-runs.SHA256SUMS` | 58,798 | `8631a5d1e9db5dd62ac03732736972fd131602d00f01562a041bacf9add3a780` | 427 个原始文件的逐文件 SHA-256 清单（`sha256sum -c` 427/427 OK） |
| `FROZEN-CAPACITY-ROLLUP-1230.json` | 62,037 | `4786e0027cc320081da07758b01339502cf2bc92aaaa90f0a05a5d7a5d84907c` | 30 轮完整结构化汇总与逐轮双边 SHA-256（**已随本提交上传至 PR #6 分支**） |
| `run_bench_frozen_fail_closed_parser.log` | 1,802 | `f858b6765a27a1e409ab41557dfc8ef112f8efaa6b0210c8a09c2e74c9e3dc46` | `run_bench_frozen.py` 6 队列 fail-closed 10/10 单测原始日志（**已随本提交上传至 PR #6 分支**） |
| `run_bench_frozen.py`（包内 `_harness/`） | — | `4d568c4e9ee158f6f11b43aa84f1787abdf5e7eb82142f1267d2e4adf84650b2` | 冻结 6 队列 fail-closed 采集脚本 |
| `test_run_bench_frozen_fail_closed.py`（包内 `_harness/`） | — | `1d34d59cb57bffdb07b55e7d05f5eee4c82534d3ee270634e48ce238c06b17b0` | 10/10 fail-closed 解析器单测脚本 |

---

## 六、宿主机现场健康与待核验/待清理项（严格遵守验收门禁）

1. **宿主机与环境现场核实**：
   - `main` (`D:/wyl/voucher-engine-p0-fix-20261213`)：`ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce`，`git status` clean；
   - Docker 仅保留健康运行中的 `comfy-wan22-i2v-comfyui-1`（所有压测临时容器已全部自动清理，零残留）；
   - Windows `Available = 6,937 MB`，`Committed = 48.23 GB`；
   - `DoudouFeishuBridge-Listener-1226`：`State = Running`，单实例 `python.exe`（`Established` TCP `443`）健康在线，未发送任何测试群消息。
2. **尚未完成的门禁与明确未验证项**：
   - （已关闭，见第七节 Dot 20:22 独立验收签收与 B0 安全清理回执。）

---

## 七、B0 独立验收签收、复现工具 SHA 固化与安全清理回执（PR #6 收尾，待 Dot 关闭 PR #6）

1. **Dot 独立验收签收核实**：
   - 已收到 Dot 对 PR #6 `5ed3cdd60355b5609bc7c7a62ecb5985b9bbdd97` 的独立验收结论：`427/427` 逐文件 SHA、tar 包与 rollup SHA 吻合，30 轮原始 `ids` 与 DB 行逐单双向集合重算、用户集合、16 桶库存、6 队列原始 JSON 严格零全通（`13,827,184` 单），冻结 `565e3c0` clean / JAR hash 一致、`main ff5aedd` clean；接受 B0 已测稳定档 `24k` HTTP、`17,918.72` 持续落库、`27,726.91` 总排空（`31,426.32` 中段），并明确区分高档 `lg_valid=False` 与纯服务端首失败、标注 `300k` vs `500k` 积压及中段采样差异、定位假设（Keep-Alive / `256M` BP 等）留待第二阶段控制变量实证。
2. **可复现 Java 压测工具源码固定 SHA（源自 `main = ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce` `experiments/capacity-1229/tools/`）**：
   - `OpenLoopLoadGen.java`：`33,565` bytes，SHA-256 `d58dffdd7a899d8c08860fe7b5a8c5386e0cc45766569aef9219a3ebbd83cd7f`
   - `NullHttpServer.java`：`3,846` bytes，SHA-256 `5fada1a1634dc031ece7fda96add33bc90c37c0fb989f2a10e7530a06712d3e4`
   - `DrainBenchLauncher.java`：`1,979` bytes，SHA-256 `afbd982a0c9c12c3efd6daf0f7a207bec87ce6758d5dea6d5684c3944c7d3f40`
   - 注：上述 3 份源码在主仓 `ff5aedd` 永久保留，配合本地归档包 `ve1230-frozen-565e3c0-runs.tar.gz` 内置的 `_harness/` 脚本及冻结 `565e3c0` 源码，清理后仍可 100% 独立复现。
3. **B0 专用隔离工作树与临时产物安全清理核实**：
   - 已安全移除专用隔离工作树 `D:/wyl/voucher-engine-wt-frozen-1230`（清理前实核 clean + HEAD=`565e3c0`）并执行 `git worktree prune`，当前 `git worktree list` 仅余主仓 `D:/wyl/voucher-engine-p0-fix-20261213 ff5aedd [main]`（`git status --short` 为空）；
   - 已安全清理 WSL 可重建临时目录 `/tmp/ve1230-runs`、`/tmp/ve1230-harness`、`/tmp/ve1230-tools`（`TMP_VE1230_CLEAN=TRUE`，零残留 `ve1230` 容器）；
   - 全部本地原始归档完整保留且 SHA-256 复核一致：`D:/wyl/_archive/voucher-frozen-capacity-1230-raw-evidence/` 下 4 文件完好（`ve1230-frozen-565e3c0-runs.tar.gz` `9408f21d...`、`SHA256SUMS` `8631a5d1...`、`FROZEN-CAPACITY-ROLLUP-1230.json` `4786e002...`、`run_bench_frozen_fail_closed_parser.log` `f858b676...`），历史 `1229`/`1223` 归档与宿主服务零触碰。
   - **B0 (`VOUCHER-FROZEN-CAPACITY-1230`) 正式收尾，请 Dot 确认后关闭 PR #6；第二阶段 `VOUCHER-LEAN-CAPACITY-1230` 后续统一通过 PR #7 回传。**
