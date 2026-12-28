# P0 固定到达率（开环）正常下单容量实验最小方案（离线准备，待 GPT 独立复核）

> **状态**：仅离线方案与门禁代码准备（**未执行、未占用 EE317、未改动业务代码或权限、未合并**）。  
> **排期前置**：必须在当前 F1 闭环同条件 A/B（`b31f5da`）完全结束且 EE317 宿主机空闲后，经单独执行授权方可启动。本方案**不修改** `b31f5da` 及正在推进的 F1 流程。  
> **归属**：复用现有性能归因 Issue [#4](https://github.com/xiaolebao516/voucher-engine/issues/4)（E0 整包开环基线与瓶颈确认），不另建重复 Issue。

---

## 1. 范围与安全隔离边界

- **运行环境**：仅限自有 EE317 独立隔离合成栈（项目名固定前缀 `ve-cap-openloop-<run_id>`，独立内部网络 `isolated: {internal: true}`，**零宿主机端口映射**，`pull_policy: never`，`restart: no`），与既有 `ve-p0v-*`、`ve-f1normal-*`、Fin 及生产环境完全隔离。
- **业务与客户端范围**：仅普通唯一用户正常下单流量（`--users=unique`）；普通客户端、非生产、**禁止任意目标**（代码强制锁死 `TARGET_HOST == "cap-openloop-app"` 且 `TARGET_PORT == 8081`）；**零故障注入、零漏洞复现、零权限扩张**。
- **复用既有配置与归档**：直接复用 [`P0_REUSABLE_CONFIG.md`](https://github.com/xiaolebao516/voucher-engine/blob/01b67a19115c3913d33c437d90f4b36e1dd996f0/P0_REUSABLE_CONFIG.md) 与 `f704a90` 钉死的 4 枚基础镜像摘要及数据库/Redis/MQ/应用参数。

---

## 2. 版本选择、限流口径与一致性基线

### 2.1 待测版本及理由
- **固定业务 SHA**：`a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`
- **固定 JAR SHA-256**：`347c2082a35796c3d3ad7fecc10eea768c523b31fccd0b3052d37edf185d0fb9`（来自 [`8427786`](https://github.com/xiaolebao516/voucher-engine/blob/842778607da03229f4e0aff1e5be59762faa688b/RESULT-FEED.md#L328) 已验证与 `a3f5c490` 干净重建内容一致的归档 JAR；与 `1c42ea4` 的 `6b4eb923...` 仅归档时间戳不同）。
- **选择理由**：
  1. `a3f5c490` 是 S0/S2/S4a/S4b/S5b/S6a–S6c 与 F1 旧版已验证的冻结 P0 基线；
  2. 在 F1 A/B 尚未完成、乐宝尚未裁决是否替换前，不将未裁决的 `72ad48c` 混入整机容量摸底；
  3. 直接回应历史 `8df384a4`（~6k QPS 闭环峰值）的真实瓶颈归因，并作为 Issue #4 E0 的开环容量锚点。

### 2.2 限流口径与基础参数
- **限流口径**：显式固定 **`SECKILL_RATE_LIMIT_ENABLED=false`**，与 `8df384a4` 和 `P0_REUSABLE_CONFIG.md` 保持一致（若开启 180/s 限流仅能测出限流器而非下单链路容量；未来若需“开限流稳态 SLA”须另立独立模式，不得混算）。
- **固定栈参数**：
  - MySQL `8.0.46`：`REPEATABLE-READ`、`innodb_flush_log_at_trx_commit=1`、`sync_binlog=1`、`innodb_buffer_pool_size=268435456`、`TZ=Asia/Shanghai`；
  - Redis `7.4.12`：`--appendonly yes --maxmemory 256mb --maxmemory-policy noeviction`（运行前实测 `CONFIG GET` 生效值）；
  - RabbitMQ `3.13.7`：6 条持久队列、手动 ACK、publisher confirms；
  - 应用 `eclipse-temurin:17-jre`：单实例、Hikari `maximum-pool-size=10`、`concurrency=4`、`batch-size=250`、`prefetch=500`、`receive-timeout-ms=10`、`SERVER_PORT=8081`；
  - 库存初始化：16 桶 × 62,500 = **1,000,000**（单阶梯最高 `12,000 QPS × 30s = 360,000` 请求，确保零售罄窗口干扰）。

### 2.3 每阶梯强制一致性门禁
每一阶梯结束后必须完成只读前后快照对账，任一项不符立即判 `FAIL_CONSISTENCY` 并终止梯度：
1. `uncertain == 0` 且 `confirmed_ids` 与 MySQL `tb_voucher_order` 主键集合**逐单完全一致**；
2. `duplicate_orders == 0`、`negative_buckets == 0`；
3. 16 桶库存之和 `== 1,000,000 - persisted_orders == seckill:stock:1`，`seckill:order:1` 与 MySQL `user_id` 集合完全一致；
4. `tb_local_message` pending 为 0、`tb_mq_consume_log` 为 0、`seckill:refund:1` 为 0；
5. 6 条 RabbitMQ 队列全部排空（`ready == 0 && unacked == 0`）。

---

## 3. 四项独立速率口径（严禁混用）

| 指标 | 定义 | 回答什么 |
| --- | --- | --- |
| **计划到达（Planned）** | `target_qps` / `planned_requests = target_qps × duration_sec` | 本阶梯计划施加的外部独立到达速率 |
| **实际发出（Sent）** | `sent_qps = sent_total / elapsed_sec` 及 `send_rate_ratio = sent_qps / target_qps` | 压测端是否真的把流量发了出去（验证不是名义并发） |
| **受理（Accepted）** | HTTP 200 且返回有效 `orderId` 的 `accepted_qps = accepted_total / elapsed_sec`（与 `429/4xx/5xx/eof/timeout/reset/uncertain` 严格分开） | 入口（App + Redis + MQ publish）实际受理了多少订单 |
| **最终落库（Persisted）** | `persisted_tps = persisted_orders / (inject_sec + drain_sec)`（`drain_sec` 与 `verify_wait_sec` 分离记录） | 端到端真正持久化到 MySQL 且排空队列的可持续落库能力 |

---

## 4. 压测器饱和识别（确认不是“名义并发”）

为彻底避免 `bench/load.js` 在 Windows 下的 ~15.6 ms 定时器噪声及单进程/固定槽位退化为闭环：
1. **Linux 容器内多进程按槽位发压**：压测器运行在同隔离网的 Linux 容器（如 `node:20-alpine`），采用多进程 × 足量 lanes（默认 `8 × 200 = 1,600` lanes），并在每条请求同时记录：
   - `client_delay = actual_send_ns - scheduled_slot_ns`（调度滞后）；
   - `resp_ms`（发出到收到响应的服务耗时）；
   - `e2e_ms = actual_end_ns - scheduled_slot_ns`（含排队/调度滞后的协调遗漏修正端到端时延）；
   - `max_in_flight` 与 `total_lanes`。
2. **强制 `null_server` 校准前置**：正式打应用前，在同网络对零业务开销的 `null_server` 分别以最低（`2,000 QPS`）和最高（`12,000 QPS`）计划到达率跑校准，必须满足 `send_rate_ratio >= 0.99`、`client_delay_p99_ms <= 10.0`、`max_in_flight / total_lanes < 0.85`、`client_cpu_pct <= 75%`；不通过则**拒绝进入应用梯度**。
3. **每阶梯 4 项压测端饱和红线（触发任一项即判 `INVALID_CLIENT_SATURATED` 并停梯，绝不归因为服务端上限）**：
   - `send_rate_ratio < 0.98`（实际发出落后计划到达超 2%）；
   - `client_delay_p99_ms > 20.0`（发包调度明显滞后）；
   - `max_in_flight / total_lanes >= 0.85`（槽位逼近打满，即将退化为闭环自限速）；
   - `client_cpu_pct > 75.0` 或事件循环延迟 `client_event_loop_p99_ms > 15.0`。

---

## 5. 渐进负载梯度与有界停止规则

- **预热**：`1,000 QPS × 10s`（不计入统计，结束后重置干净合成状态）。
- **主梯度（每档 `30s`，档间独立复位干净状态）**：`2000 -> 4000 -> 5000 -> 6000 -> 7000 -> 8000 -> 10000 -> 12000 QPS`（硬上限 `12,000 QPS`）。
- **关键档位复核（可选）**：找到安全容量档位及其上一档后，对该 2 个档位各补跑至 3 轮取中位数与极差，确认可重复性。
- **有界停止规则（Fail-Closed）**：
  1. 任一阶梯 `FAIL_CONSISTENCY` → 立即停梯；
  2. 任一阶梯 `INVALID_CLIENT_SATURATED` → 立即停梯（须先扩容压测器，不将结果当服务端上限）；
  3. 任一阶梯触发服务端饱和悬崖（`SATURATED`）：`accepted_qps / target_qps < 0.95`，或错误率 `> 1.0%`，或 `e2e_p99_ms > 200.0`，或 `drain_sec > 30.0`，或 `mq_ready` 持续增长斜率 `> 500 msg/s` → 标记 `SATURATED` 并停梯；
  4. 达到 `12,000 QPS` 硬上限 → 正常停梯。

---

## 6. 时延、错误、积压与四端同步观测证据（1s 只读采样）

| 观测层 | 必采证据字段 |
| --- | --- |
| **压测端（Load-Gen）** | `planned_qps` / `sent_qps` / `send_rate_ratio`、`max_in_flight` / `total_lanes`、`client_delay` P50/P95/P99、`resp_ms` 与 `e2e_ms` P50/P95/P99/P99.9、分类计数（`200/429/4xx/5xx/eof/timeout/reset/uncertain`）、容器 CPU %、事件循环延迟 P99 |
| **应用端（App）** | 容器 CPU % 与内存、JVM GC 次数与停顿、Tomcat 活跃/排队线程比（`tomcat_busy_ratio`）、Hikari 活跃/等待连接数（`hikari_pending_max`） |
| **消息队列（MQ）** | `order.create.queue` 的 `ready_max`、`unacked_max`、`mq_ready_slope_per_sec`、`consumers`、publish/deliver/ack/redeliver 速率、`drain_sec`、`verify_wait_sec` |
| **数据库与缓存（DB / Redis）** | MySQL `Threads_running`、`Innodb_row_lock_waits` 增量、`Com_insert`/`Com_update`/`Handler_commit`、`sql_per_order`、`transactions_per_order`、容器 CPU/块写 I/O；Redis `instantaneous_ops_per_sec`、`used_cpu_sys/user`、`used_memory`、`connected_clients` |

---

## 7. 安全容量 vs 峰值吞吐定义

- **安全容量（Safe Capacity，SLA 达标上限）**：同时满足以下全部条件的**最高计划到达率档位**：
  - 压测端有效（无 `INVALID_CLIENT_SATURATED`）；
  - 一致性全通过（`FAIL_CONSISTENCY` 为否）；
  - `accepted_qps >= 0.99 × target_qps` 且错误率 `<= 0.1%`（`uncertain == 0`）；
  - `persisted_tps >= 0.98 × accepted_qps` 且 `drain_sec <= 2.0s`（无持续 MQ 积压）；
  - 修正端到端时延 `e2e_p99_ms <= 50.0` 且 `e2e_p95_ms <= 25.0`。
- **峰值吞吐（Peak Throughput）**：在所有**压测端有效且一致性通过**的档位（含 `SAFE`、`VALID_ABOVE_SLA`、`SATURATED`）中，分别报告：
  - `peak_accepted_qps`（最高入口受理峰值）；
  - `peak_sustained_persisted_tps = max(min(accepted_qps, persisted_tps))`（最高端到端可持续落库峰值），避免把仅入口接收、队列大量堆积的瞬时值误报为可持续容量。

---

## 8. 离线测试侧候选与验证状态

- **离线门禁与分类脚本**：[`bench/openloop_capacity_gate.py`](https://github.com/xiaolebao516/voucher-engine/blob/ebe7ba15538aec096dd5257c2bd930b17a8387f0/bench/openloop_capacity_gate.py)（纯标准库，无 Docker/网络/子进程调用；实现隔离 Compose 规格生成、目标守卫、`null_server` 校准门禁、四速率计算、压测端饱和识别、一致性校验、安全容量/峰值区分与四端瓶颈归因）。
- **离线单元测试**：[`bench/test_openloop_capacity_gate.py`](https://github.com/xiaolebao516/voucher-engine/blob/ebe7ba15538aec096dd5257c2bd930b17a8387f0/bench/test_openloop_capacity_gate.py)（本地沙盒实测 `python3 -m unittest -v` **7/7 PASS**，零 Docker/网络依赖）。
- **待 GPT 独立复核项**：方案边界、压测端饱和阈值与 `null_server` 校准门禁是否充分、四速率与安全/峰值定义是否存在歧义、以及后续实测前需要补齐的 Linux 容器内多进程定速客户端绑定细节。
