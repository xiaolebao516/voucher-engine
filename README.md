# Voucher Engine

用 Java 17 和 Spring Boot 实现的高可靠抢券、核销与超时退库服务。项目在严格持久化红线（MySQL 双 1 + `REPEATABLE-READ`、Redis AOF `everysec`/`noeviction`、RabbitMQ 持久化队列 + Publisher Confirm + `mandatory` + DB 提交后手动 ACK）下，使用开环压测追踪每笔已受理订单，并对每轮结果做逐单 `(orderId, userId)` 双向对账、Redis/DB 用户集合一致、分桶库存守恒与全队列清零校验。

**最新实测（固定代码 `c4aa42f`，32 vCPU 固定容器隔离，主链路口径：仅关限流，其余全部可靠性任务开启）**：
- **HTTP 成功受理 QPS（15s 开环）**：已测最高 3/3 档 **`34,000 req/s`**（新 fail-closed 3/3 均 `33,993.1/s`，`http_p99 = 31.76 ms`；历史同口径累计 **6/6**）；`36k` 单轮通过；`38k` 端到端严格门禁未过（0/2）；2,048 lanes 有效发压下 **`40k`** 纯服务端 `http_p99 = 50.86 ms > 50 ms` 首失败。
- **正常开环持续落库 TPS（30s 开环）**：已测最高 3/3 档 **`28,000 req/s`**（新 fail-closed 3/3 窗口落库均值 **`27,574.2 TPS`**、中段 **`27,992.1 TPS`**、`http_p99 = 27.13 ms`、`db_catchup = 0.716 s`；历史同口径累计 **5/6**）；2,048 lanes 有效发压下 **`30k`** 首次未过 98% 窗口落库门禁（`29,303.3 TPS = 97.68%`），`32k` 单轮边缘通过（`http_p99 = 46.78 ms`），`34k` 再次未过 98% 门禁（`33,074.1 TPS = 97.28%`）。
- **纯 MQ 积压排空 TPS（0 HTTP，N = 500,000，4 分片 `c8×b500`）**：本机 4 核 MQ 接近满载已测最高 **`109,651.0 total TPS / 117,759.1 steady (10–90%) TPS`**（2 轮 fail-closed 均值，无严格首失败档）。
- **同实例单 Redis 限流对照**：生产默认配置[保持限流开启](src/main/resources/application.yml)；同实例 2 核 Redis 叠加 `token_bucket.lua`（实验阈值 `600k/100k, user=5/2`）下，HTTP 与持续落库已测最高 3/3 档为 **`10,000 req/s`**（`12k` 2/3、`14k` 1/3 或 0/3、`15k` 0/1），纯排空 `100.8k–104.1k total / 111.6k–125.1k steady`。

复现指南、全量指标 JSON 与原始日志索引见 [REPRODUCE.md](experiments/capacity-1229/REPRODUCE.md) · [CAPACITY-ROLLUP.json](experiments/capacity-1229/results/CAPACITY-ROLLUP.json)。

## 一张券如何完成交易

```mermaid
flowchart LR
    A["抢券请求"] --> B["Redis Lua<br/>去重、预扣、记录 Pending"]
    B --> C["RabbitMQ 4 持久化分片<br/>发布与确认 / mandatory"]
    C --> D["批量消费<br/>零 DOM JSON + 多行 JDBC 批写"]
    D --> E["MySQL 双 1<br/>写订单、扣库存桶"]
    E --> F["核销"]
    E --> G["超时退库<br/>同事务写 Outbox"]
    G --> H["Redis Pipeline<br/>逐单幂等返还"]
```

- **受理与确认**　[抢券接口](src/main/java/com/engine/voucher/service/VoucherOrderServiceImpl.java) 调用 [seckill.lua](src/main/resources/lua/seckill.lua) 原子完成用户去重（单次 `SADD == 0`）、预扣库存与写入 Pending，经 [分片复用发布通道](src/main/java/com/engine/voucher/config/StripedPublisherConnectionFactory.java) 持久化投递至 4 条 `durable=true` 下单队列。迟到 Broker `basic.nack`、`mandatory basic.return+ack` 与同步发送异常**绝不直接回调 Redis 退库**，统一保留 Pending 交由恢复任务与 MySQL 线性化裁决。
- **降低锁竞争与批量落库**　[批量消费者](src/main/java/com/engine/voucher/mq/OrderCreateConsumer.java) 将同券批次定向到单个库存桶并用多行 JDBC `INSERT IGNORE` 写入（冲突/异常回退 MyBatis 逐单处理），DB 事务提交后手动 ACK；目标桶不足时按桶序加锁重分配。
- **墓碑复购、幂等退库与 fail-closed 巡检**　[恢复任务](src/main/java/com/engine/voucher/task/SeckillPendingRecoveryTask.java) 通过 `STORED` 生成列 `active_user_id`（`status=4` 墓碑置 `NULL`）+ `UNIQUE KEY uk_user_voucher (active_user_id, voucher_id)` 防止旧墓碑阻断恢复复购，配合 [seckill_rollback.lua](src/main/resources/lua/seckill_rollback.lua) 的 **7 天（604,800s）原子 `orderId` 退库守卫 + HSCAN 批内去重**避免错退；[超时退库](src/main/java/com/engine/voucher/task/RedisRefundRelayTask.java) 执行 [逐单幂等脚本](src/main/resources/lua/seckill_refund_outbox.lua)；[RabbitQueueInspector](src/main/java/com/engine/voucher/mq/RabbitQueueInspector.java) 对 AMQP `getQueueInfo==null` 与 Management HTTP 200 缺追踪队列/缺计数字段严格 **fail-closed**，拦截恢复补偿与[静默期对账](src/main/java/com/engine/voucher/task/SeckillReconciliationTask.java)。完整 18 类 **77/77** 回归与竞态前后对照见 [reliability/](experiments/capacity-1229/reliability/)。

> **升级前置提醒**：已有 Docker MySQL 数据卷不会重新执行 `init.sql`。部署包含 `active_user_id` 生成列的新版服务前，**必须先执行** [spec/migrations/003_tombstone_active_unique_key.sql](spec/migrations/003_tombstone_active_unique_key.sql)（严禁旧 schema 与新服务混跑）。

## 容量对照与多变量归因

为避免发压端与服务端变量混淆，报告严格区分不同测试口径，并明确列出从基线 B0 到新版的所有变更变量（不将全部收益归于单项）：

| 维度 | 历史 B0 基线（单队列默认，512 lanes） | 新版主链路口径（`c4aa42f`，4 分片，仅关限流） | 全功能限流对照（`c4aa42f`，单 Redis 限流） |
| --- | --- | --- | --- |
| **HTTP 15s** | `18,000 req/s`（注：B0 `24k` 实受理 `23,997.87/s`、`http_p99=16.74ms`，因旧 512 lanes `disp_p99=420ms` 违背发压门禁） | **已测最高 3/3 档 `34,000 req/s`**（累计 6/6；`40k` 2,048 lanes 有效发压下 `http_p99=50.86ms` 首失败） | **已测最高 3/3 档 `10,000 req/s`**（`12k` 2/3、`14k` 1/3、`15k` 0/1） |
| **持续落库 30s** | `18,000 req/s`（`17,925 TPS`；B0 `21k` 发压有效但消费落库失败） | **已测最高 3/3 档 `28,000 req/s`**（均 `27,574.2 TPS`，历史累计 5/6；2,048 lanes `30k`/`34k` 窗口落库未过 98%） | **已测最高 3/3 档 `10,000 req/s`**（均 `9,949.2 TPS`；`12k` 2/3、`14k` 0/3） |
| **纯 MQ 排空** | `28,360 total / 30,688 steady TPS`（N=300k×2） | **`109,651.0 total / 117,759.1 steady TPS`**（N=500k×2，4 核 MQ 接近满载已测最高） | `104,084.55 / 112,050`（`c8`×3）、`100,521 / 125,057`（`c16`×3） |

- **多变量拆解**：① 发压与连接层升级（`512` → `1,024`/`2,048` lanes、紧凑 `int[]` 统计数组、`CLOCK_MONOTONIC`，空靶 2,048 lanes `50k/65k` 均 `disp_p99=0.14ms`，叠加 `server.tomcat.max-keep-alive-requests=-1`）消除了 B0 `24k` 客户端满槽与短连接重建瓶颈；② 服务端受理热路径与发布池优化；③ 4 持久化分片 + `ConsumerConnectionPool` + 多行 JDBC 批写 + MySQL `1G` BP/`1G` Redo（全程双 1）带来真实的持续落库（`18k → 28k`）与纯排空（`28.4k → 109.7k total`）跃升。
- **数据核验边界**：最新 fail-closed 压测脚本（[run_bench.py](experiments/capacity-1229/run_bench.py)，配套 10/10 单测 [test_run_bench_fail_closed.py](experiments/capacity-1229/test_run_bench_fail_closed.py)）每轮落盘终态原始 `/api/queues/%2f` JSON（校验 9/9 追踪队列 `durable=true` 且严格整数 `0`）、排序 HTTP/DB pair TSV、排序 Redis/DB 用户集 TSV 与 Raw MySQL 导出（`WHERE voucher_id=... AND status=0 ORDER BY id ASC`）。历史早期版本（`a5755ed` 17,609 TPS）仍保留于 [report-publish/REPORT.md](experiments/p0-verify-20261211/report-publish/REPORT.md)。

## 项目资料

[复现与三项容量证据](experiments/capacity-1229/REPRODUCE.md) · [接口与状态](spec/PROJECT_SPEC.md) · [分桶实验](spec/STOCK_BUCKET_EXPERIMENT.md) · [监控配置](monitoring/README.md) · [早期压测与失败记录](experiments/p0-verify-20261211/report-publish/REPORT.md)

项目采用人机协作开发。维护者负责需求与实验约束、技术取舍和结果复核，AI 参与代码实现、实验采集与分析。
