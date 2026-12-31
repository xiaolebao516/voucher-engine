# Voucher Engine

用 Java 17 和 Spring Boot 实现的高可靠抢券、核销与超时退库服务。项目在严格持久化红线（MySQL 双 1 + `REPEATABLE-READ`、Redis AOF `everysec`/`noeviction`、RabbitMQ 持久化队列 + Publisher Confirm + `mandatory` + DB 提交后手动 ACK）下，使用开环压测追踪每笔已受理订单，并对每轮结果做逐单 `(orderId, userId)` 双向对账、Redis/DB 用户集合一致、16 桶库存守恒与全部 9 条队列清零校验。

**主线最终选型与实测（`Lean-MQ-MyBatis` 架构，业务代码 `9ea5b94` / 工具与文档 `3a3921e`，32 vCPU 固定容器隔离，主链路口径：仅关限流，其余全部可靠性任务开启；生产默认配置[保持限流开启](src/main/resources/application.yml)）**：
- **HTTP 成功受理 QPS（15s 开环）**：实测稳定 3/3 档 **`26,000 req/s`**（均值 `25,990.29/s`，`http_p99 = 26.51 ms`）；边界探测 `28k` **2/3**、`30k` 对齐预热 **3/6**（两轮分别 2/3、1/3，全部轮次对账 100% 通过）。
- **正常开环持续落库 TPS（30s 开环）**：实测稳定 3/3 档 **`26,000 req/s`**（窗口落库均值 **`25,821.97 TPS`**，`http_p99 = 28.32 ms`，`db_catchup = 0.933 s`）。
- **纯 MQ 积压排空 TPS（0 新 HTTP，N = 500,000，4 分片 `c8×b500`）**：3/3 通过，总均 **`89,745.61 TPS`** / 10%–90% 稳态 **`97,028.19 TPS`**。
- **全链路守恒与可靠性闭环**：27 个完成压测轮次累计 **14,158,179 单**逐单双向对账、用户集合、16 桶库存与 9 队列清零零差错；`fe515e3` 补齐 6 项 Pending 重试清理竞态定向测试后，22 类 **96/96** 自动化回归（原 `90/90` + 竞态定向 `6/6`）全量通过，6 项分片与边界专项连续 3 轮 `6/6` 通过。

开箱即用的教学可读版压测工具与中文指南见 [bench/capacity/GUIDE.md](bench/capacity/GUIDE.md) · [bench/capacity/run_capacity_bench.py](bench/capacity/run_capacity_bench.py)（配套 20/20 fail-closed 单测 [test_run_capacity_bench_fail_closed.py](bench/capacity/test_run_capacity_bench_fail_closed.py)）。

## 一张券如何完成交易

```mermaid
flowchart LR
    A["抢券请求"] --> B["Redis Lua<br/>去重、预扣、记录 Pending"]
    B --> C["RabbitMQ 4 持久化分片<br/>发布确认 / mandatory"]
    C --> D["独立消费池批量消费<br/>标准 MyBatis 批量落库"]
    D --> E["MySQL 双 1<br/>写订单、扣 16 库存桶"]
    E --> F["核销"]
    E --> G["超时退库<br/>同事务写 Outbox"]
    G --> H["Redis Pipeline<br/>逐单幂等返还"]
```

- **受理与确认**　[抢券接口](src/main/java/com/engine/voucher/service/VoucherOrderServiceImpl.java) 调用 [seckill.lua](src/main/resources/lua/seckill.lua) 原子完成用户去重（`SADD == 0`）、预扣库存与写入 Pending，经 [分片复用发布通道](src/main/java/com/engine/voucher/config/StripedPublisherConnectionFactory.java) 持久化投递至 4 条 `durable=true` 下单分片队列（`order.create.queue` 及 `.1`–`.3`）。迟到 Broker `basic.nack`、`mandatory basic.return+ack` 与同步发送异常**绝不直接回调 Redis 退库**，统一保留 Pending 交由恢复任务与 MySQL 线性化裁决。
- **独立消费池与标准 MyBatis 批写**　[批量消费者](src/main/java/com/engine/voucher/mq/OrderCreateConsumer.java) 使用独立消费端连接池，将同券微批定向到单个库存桶并通过标准 MyBatis `<foreach>` 批量落库（异常/冲突安全降级逐单处理，目标桶不足按桶序加锁重分配），DB 事务提交后手动 ACK；不引入绕过 MyBatis 的定制 JDBC 快路径或手写 JSON 解析器，在收益与可维护性之间取得平衡。
- **可靠性闭环（墓碑复购、原子重试清理、幂等退库、9 队列 fail-closed、整秒调度精度）**　[恢复任务](src/main/java/com/engine/voucher/task/SeckillPendingRecoveryTask.java) 依赖 `STORED` 生成列 `active_user_id`（`status=4` 墓碑置 `NULL`）+ `UNIQUE KEY uk_user_voucher (active_user_id, voucher_id)` 防止旧墓碑阻断恢复复购，通过 [seckill_pending_clear.lua](src/main/resources/lua/seckill_pending_clear.lua) 与 [seckill_pending_backoff.lua](src/main/resources/lua/seckill_pending_backoff.lua) 保证 [PendingOrderTracker](src/main/java/com/engine/voucher/service/PendingOrderTracker.java) Confirm ACK 清理与恢复退避并发交错时原子双清且绝不复活已确认记录；配合 [seckill_rollback.lua](src/main/resources/lua/seckill_rollback.lua) 的 **7 天（604,800s）原子 `orderId` 退库守卫（非永久幂等）+ HSCAN 批内去重**防止重复退库；[RabbitQueueInspector](src/main/java/com/engine/voucher/service/RabbitQueueInspector.java) 对全部 9 条追踪队列实施 AMQP `getQueueInfo==null` 与 Management HTTP 200 缺队列/非 durable/缺字段/非法类型严格 **fail-closed**；[LocalMessageService](src/main/java/com/engine/voucher/service/LocalMessageService.java) 与 [OrderTimeoutScanTask](src/main/java/com/engine/voucher/task/OrderTimeoutScanTask.java) 等统一整秒 `next_retry_time` 调度语义，消除 MySQL `DATETIME(0)` 毫秒舍入导致的漏扫或提前触发。

> **升级前置提醒**：已有 Docker MySQL 数据卷不会重新执行 `init.sql`。部署包含 `active_user_id` 生成列的新版服务前，**必须先执行** [spec/migrations/003_tombstone_active_unique_key.sql](spec/migrations/003_tombstone_active_unique_key.sql)（严禁旧 schema 与新服务混跑）。

## 容量演进对照（保留历史探索记录，不混口径）

下表区分主线最终采纳的 `Lean-MQ-MyBatis` 与历史冻结基线 B0、以及历史全套极限优化探索版（V2.2，保留于 `experiments/capacity-1229/` 作实验参考）：

| 维度（均 32 vCPU / MySQL 双 1 / Redis AOF / 持久化确认 / 仅关限流） | 冻结基线 B0（`565e3c0`，单队列默认） | **主线最终版 `Lean-MQ-MyBatis`（`9ea5b94` / `3a3921e`，4 分片 + MyBatis）** | 历史极限探索对照 V2.2（`c4aa42f`，含多行 JDBC + 手写 JSON） |
| --- | --- | --- | --- |
| **HTTP 15s** | `24,000 req/s`（稳定 3/3） | **稳定 3/3 档 `26,000 req/s`**（`http_p99=26.51 ms`）；边界 `28k` 2/3、`30k` 3/6 | `34,000 req/s`（3/3，累计 6/6；单 Redis 限流对照 `10,000 req/s`） |
| **持续落库 30s** | `17,918.72 TPS`（18k 3/3） | **稳定 3/3 档 `26,000 req/s`**（均 **`25,821.97 TPS`**，`http_p99=28.32 ms`） | `28,000 req/s`（均 `27,574.2 TPS`，历史累计 5/6） |
| **纯 MQ 排空** | `27,726.91 total / 31,426.32 steady`（300k） | **500k 3/3：`89,745.61 total / 97,028.19 steady TPS`** | `109,651.0 total / 117,759.1 steady TPS`（500k×2） |
| **核心取舍** | 单队列 Erlang Actor 瓶颈 | **以最小改动获得 90%+ 持续/排空收益，保留标准 MyBatis 与高可读性** | 需维护自定义 JDBC 快路径、手写 JSON 与发布池重构 |

- **最简本地压测复现（详见 [bench/capacity/GUIDE.md](bench/capacity/GUIDE.md)）**：
  ```bash
  mvn -DskipTests package
  python3 bench/capacity/run_capacity_bench.py --mode sustained --rates 26000,26000,26000 --out-dir /tmp/bench_sust_26k --dry-run
  python3 bench/capacity/run_capacity_bench.py --mode sustained --rates 26000,26000,26000 --out-dir /tmp/bench_sust_26k
  ```
- **历史实验归档索引**：历史 V2.2 全套极限优化与单 Redis 限流对照保留于 [REPRODUCE.md](experiments/capacity-1229/REPRODUCE.md) · [CAPACITY-ROLLUP.json](experiments/capacity-1229/results/CAPACITY-ROLLUP.json)；早期版本（`a5755ed` 17,609 TPS）保留于 [report-publish/REPORT.md](experiments/p0-verify-20261211/report-publish/REPORT.md)。

## 真实中间件故障恢复复验（不同基线口径分列）

> **基线区分说明**：上方容量峰值数字实测于 `9ea5b94` / `3a3921e`（集成于 `3220c94`），合入 `fe515e3` 后未重跑峰值寻顶（HTTP 热路径与 ConfirmCallback 零改动，后台 flusher 维持单次 Redis RTT/批，常态无 `retry` 键时仅 O(1) `EXISTS`）。下方两项真实中间件故障实验均在 MySQL 双 1、Redis AOF `everysec`/`noeviction`、RabbitMQ 9 持久化队列、全部可靠性任务与限流（全局实验阈值 `10000/10000`）开启下，以 2,000 QPS × 45s 开环流量（90,000 唯一用户，先跑 10,000 单预热）在 `t=10s` 注入 `SIGKILL`、宕机 8s 后原容器原卷重启并做全口径逐单对账：

| 实验场景 | 实测代码基线 | 严格门禁 | 核心观测与收敛证据 | 边界说明 |
| --- | --- | :---: | --- | --- |
| **Redis 突然 SIGKILL** | `3220c94`（未在 `fe515e3` 重跑） | **`PASS`** | 宕机 `8.031s`（`ExitCode=137`），故障期 400 活跃线程经 Redisson 重试后统一 Fail-Closed 返回 HTTP 503（`400/400` DB 与 Redis 均无残留）；同容器原卷重启后 AOF `0.318s` 回放、`+1.506s` 恢复首笔 HTTP 200、`+1.18s` 自动清理 26 笔在途 Pending、`+6.09s` 全排空；逐单 `89,600/89,600` 精确 `orderId` 落库，0 重复/超卖/DLQ，16 桶与用户集 SHA256 一致 | 容器 `SIGKILL` 保留 Linux 内核 page cache，**不证明物理断电或内核崩溃下 `appendfsync=everysec` 零丢失** |
| **RabbitMQ 突然停机（初测 → 修复复验）** | 初测 `3220c94`（`FAIL`）→ 修复版 **`fe515e3`**（**`PASS`**） | **`PASS`**（`fe515e3`） | 初测 `3220c94` 业务 90,000/90,000 守恒但因 Confirm ACK 与恢复交错残留 21 条已成单 `seckill:pending:retry` 记 `FAIL`；`fe515e3` 原子双清并防复活后复测（`8.033s` 宕机，全新数据卷）：全程 0 5xx/超时（`61,127` 正常 + `28,873` 平滑降级待确认 + `66` 在途 NACK 保留），4 分片重投 `1,600` 条持久化消息、`+6.436s` 恢复首笔 HTTP 200、停压后 `+24.57s` 严格收敛至 `90,000/90,000`、`pending=0`、`retry=0`（AOF 峰值 11,197 / `HINCRBY` 18,107 归零）、9 持久队列与 DLQ 全 0，16 桶与用户集 SHA256 一致 | 初测 `FAIL` 与复验 `PASS` 均完整留档对照，6 项定向竞态测试覆盖正反向交错、有效重试保留、Redis 故障重刷与并发幂等 |
| **历史应用 SIGKILL 对照** | 历史 `63358d0`（单队列、无 Pending/对账） | 未在 4 分片新版重跑 | 历史 F2（`214af5d`）实测 MQ 持久化保住 `827` 条并重投、`15,480/15,480` 已确认 HTTP 200 落库，但旧版无 Pending 遗留 `2` 笔进 MQ 前 Redis 预扣滞留 | 新版 4 分片架构的实机 App `SIGKILL` 未重测，不混同为新版实测结论 |

## 项目资料

[教学版压测与对账指南](bench/capacity/GUIDE.md) · [历史 V2.2 极限容量对照](experiments/capacity-1229/REPRODUCE.md) · [接口与状态](spec/PROJECT_SPEC.md) · [分桶实验](spec/STOCK_BUCKET_EXPERIMENT.md) · [监控配置](monitoring/README.md) · [早期压测与失败记录](experiments/p0-verify-20261211/report-publish/REPORT.md)

项目采用人机协作开发。维护者负责需求与实验约束、技术取舍和结果复核，AI 参与代码实现、实验采集与分析。
