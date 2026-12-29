# Voucher Engine 可靠性修复与三项容量寻顶复现指南（VOUCHER-CAPACITY-1229）

## 1. 固定版本与不可妥协的可靠性/持久化红线

- **应用代码固定提交（`src/` 零漂移）**：`11aa7499da6d1991f7497b3296ddc0c0b149df9d`
- **构建产物 JAR SHA-256**：`e078b52c92387492843fef70b8cd6cea40b24aa801a3b153de5846f1ebc531ed`（`target/voucher-engine-1.0.0.jar`）
- **固定宿主与隔离配额**（Intel Core i9-14900KF 32 vCPU / WSL2 Ubuntu 24.04，真实 ext4 Docker 具名卷，严禁 `tmpfs`）：
  - App：`cpuset 0-11`（12 vCPU），`3g` 内存，`-Xms2g -Xmx2g -XX:+UseG1GC -XX:+AlwaysPreTouch`
  - MySQL 8.0：`cpuset 12-17`（6 vCPU），`2g` 内存，`sync_binlog=1`、`innodb_flush_log_at_trx_commit=1`、`log_bin=1`、`REPEATABLE-READ`、`TZ=Asia/Shanghai`
  - RabbitMQ 3.13：`cpuset 18-21`（4 vCPU，`+S 4:4 +A 8`），`1536m` 内存，全下单分片队列 `durable=true` + 持久化投递 + `publisher-confirm-type=correlated` + `mandatory=true` + DB 提交后手动 ACK
  - Redis 7：`cpuset 22-23`（2 vCPU），`1g` 内存 / `768mb`，`appendonly=yes`、`appendfsync=everysec`、`maxmemory-policy=noeviction`
  - OpenLoopLoadGen：`cpuset 24-31`（8 vCPU），`2g` 内存 / `1536m` 堆，严格开环（零 coordinated omission、零失败重发）、`CLOCK_MONOTONIC` 时钟、全单 `(orderId, userId)` 双向对账

## 2. 线上升级前置要求（重要）

本版本修复了 `status=4` 作废墓碑占用 `uk_user_voucher (user_id, voucher_id)` 导致同用户恢复后复购失败/二次失败漏补库存的缺陷，引入了 `STORED` 生成列 `active_user_id`（`status=4` 时为 `NULL`）及 `UNIQUE KEY uk_user_voucher (active_user_id, voucher_id)`：

- 全新环境：`src/main/resources/init.sql` 已包含该定义。
- **已有 MySQL 数据卷升级**：Docker 不会重新执行 `/docker-entrypoint-initdb.d`，上线新版服务前**必须先执行** `spec/migrations/003_tombstone_active_unique_key.sql`（严禁旧 schema 与新服务混跑）。
- 实测迁移与 `SHOW CREATE TABLE` 原始记录见 `reliability/ddl_migration_003_verify.log`。

## 3. 可靠性竞态对照与回归证据

所有原始日志归档于 `experiments/capacity-1229/reliability/`：

| 证据文件 | 对应状态 | 实证结果 |
|---|---|---|
| `before_fix_df87f19_race.log` | 修复前基线 `df87f19` | `LateBrokerCallbackRaceTest` **4/5 失败**：迟到真实 `basic.nack`、迟到真实 `mandatory basic.return+ack`、客户端合成 NACK、同步发送异常均误执行 `seckill_rollback.lua`，出现 `Redis=128 vs DB=127` 超卖且用户去重被删 |
| `before_fix_c56cdd8_tombstone.log` | M1 初版 `c56cdd8` | 墓碑边界测试 **2/2 失败**：永久失败写 `status=4` 墓碑后，同用户恢复复购返回 HTTP 成功但 DB 0 有效单；二次永久失败误走 `alreadyCommittedCleared` 泄漏 1 库存 |
| `ddl_migration_003_verify.log` | 003 迁移核验 | 真实 MySQL 8.0 双 1 实例下新库 `init.sql` 与旧 schema 执行 `003` 迁移后 `SHOW CREATE TABLE` 完整原文 |
| `after_v2_9_race.log` | 最终代码（含 4 分片与退库幂等保护） | `LateBrokerCallbackRaceTest` **9/9 通过**：区分真实 `basic.nack (ack=false, cause=null, returned=null)`、`mandatory basic.return (312 NO_ROUTE) + basic.ack`、客户端合成 NACK (`shutdownCompleted, cause!=null`)、同步发送异常注入、墓碑复购/二次失败、迟到 ACK 删 pending + `seckill:rollback:{orderId}` 重放拦截、非 0 分片队列 fail-closed 巡检 |
| `after_v2_72_full.log` | 固定候选 `11aa749` | 单次连续 `mvn test -DreuseForks=false`（`TZ=Asia/Shanghai`）**17 类 72/72 全通过**，0 失败、0 错误、0 跳过 |

## 4. 三项容量指标对照（B0 基线 vs 最终候选 `11aa749`）

完整原始 JSON 指标（含逐轮 `env_manifest.json`、每单 TSV SHA-256 摘要、对账结果与 `CAPACITY-ROLLUP.json`）归档于 `experiments/capacity-1229/results/`。

### 发压器空服校准（排除发压器瓶颈）
- `OpenLoopLoadGen`（16×64 = 1,024 低 GC `int[]` 连接，1536m 堆）对 `NullHttpServer` 5s 校准：
  - `50,000 req/s`：`written=249,909/250,000`, `acc_qps=49,979.6`, `disp_p99=0.14ms`, `http_p99=0.17ms`, `mono_ok=True`
  - `65,000 req/s`：`written=324,992/325,000`, `acc_qps=64,995.8`, `disp_p99=12.36ms`, `http_p99=0.54ms`, `mono_ok=True`

### 统一在线运行配置（Metric A / B / C 共用）
- App：`--seckill.mq.order-queue-shards=4`、`--seckill.mq-publisher.connections=8`、`channels-per-connection=8`、`callback-threads=8`、`--seckill.order-consumer.concurrency=8`（16 桶 2:1 互斥，0 行锁等待）、`batch-size=500`、`prefetch=150`、`receive-timeout-ms=15`、`hikari=16`、`tomcat.threads.max=400`、`max-keep-alive-requests=-1`
- MySQL 8.0 双 1：`innodb-buffer-pool-size=1G`、`innodb-redo-log-capacity=1073741824`
- Redis 7 AOF：`--io-threads 2 --io-threads-do-reads yes`

### 三项指标总览（均要求 100% 逐单双向对账通过：`missing=0, extra=0, buckets_conserved=True, redis_users==db_users, pending=0, 全队列 ready+unacked=0`）

| 指标（严格分离口径） | B0 基线（单队列默认配置） | 最终候选 `11aa749` 最高可靠通过档（3/3 连续复测） | 提升幅度 | 紧邻首失败档（实证） |
|---|---|---|---|---|
| **A. HTTP 成功受理 QPS**（15s 严格开环，`disp_p99<=20ms`, `http_p99<=50ms`, `>=99.5%` 窗内受理, `recon=True`） | **18,000 req/s**（`17,999.7/s`, `http_p99=7.27ms`；24k 因 Tomcat `max-keep-alive=100` 断连 `disp_p99=420ms` 失败） | **34,000 req/s（3/3 全通）**<br>均值 `33,995.2 req/s`；`disp_p99` `0.24 / 7.12 / 3.97ms`（均 `3.78ms`）；`http_p99` `29.46 / 34.42 / 32.73ms`（均 `32.20ms`）；3 轮共 1,530,000 单 100% 守恒 | **+88.9%（1.89×）** | **36,000 req/s** 边缘（2/3 通过，Run 1 `disp_p99=39.96ms`）；**38,000 req/s** 稳定失败（0/3，`disp_p99=35.8–80.7ms`）；**40,000+** 过载（`http_p99=42–68ms`） |
| **B. 正常开环持续落库 TPS**（30s 持续开环，满足 A 全部门禁且 `db_win>=98% acc`, `catchup<=2.0s`, 无失控积压） | **18,000 req/s**（`db_win=17,925 TPS`, `catchup=0.0s`；21k 首失败 `db_win=19,810 [94.3%]`） | **28,000 req/s（3/3 全通，0 行锁等待）**<br>窗口落库均值 **`27,736.1 TPS`**（中段稳态 **`28,005.9 TPS`**）；`disp_p99` 均 `0.33ms`；`http_p99` 均 `24.71ms`；`catchup` 均 `0.537s`；3 轮共 2,520,000 单 100% 守恒 | **+54.7%（1.55×）** | **30,000 req/s（0/3）**：Run 1/3 `disp_p99=27.02/22.23ms` 超限，Run 2 `db_win=28,931 (96.4% < 98%)`；高档虽观测到 39.7k 落库但前端尾延迟超标，不冒充通过档 |
| **C. 纯 MQ 积压排空 TPS**（0 HTTP 入流，已预热 JVM，N=500,000 真实持久积压，3× 复测） | **28,360 total TPS** / **30,688 steady 10–90% TPS**（N=300k × 2，`c4×b250` 单队列） | **统一 `c8×b500` 配置（3×）**：均值 **`107,510 total TPS`**（`106.7k / 111.9k / 103.9k`）、稳态 10–90% **`118,877 TPS`**<br>**排空扩展 `c16×b1000`（3×）**：均值 **`112,651 total TPS`**（`109.6k / 118.0k / 110.3k`）、稳态 10–90% **`124,904 TPS`** | **3.79×–3.97× total**<br>**3.87×–4.07× steady** | 瓶颈清晰：RabbitMQ 4 vCPU 达 `389%/400%`（97% 满载），MySQL 双 1 仅 `155%/600%`（约 540–650 次 Binlog Group Commit fsync 落完 50 万单） |

## 5. 优化演进与瓶颈定位摘要

1. **B0 → V1（热路径去锁/去反射 + 存储合理配额）**：
   - `TraceIdFilter` 去除 `UUID.randomUUID()` 全局 `SecureRandom` 锁；`VoucherOrderServiceImpl` 去 Hutool 反射序列化；`StripedPublisherConnectionFactory` 以具体类 `LeasedPublisherChannel` 消除逐条 JDK 动态代理；`OrderCreateConsumer` 零 DOM JSON 解析 + 快路径直连多行 JDBC `INSERT IGNORE`（冲突/回退路径仍走 MyBatis 防 L1 缓存污染）；Tomcat `max-keep-alive-requests=-1`。
   - 结果：纯排空由 `28.4k` 提至 `57.1k total / 61.1k steady TPS`，HTTP 峰值提至 `35.5k`，但单经典持久化队列 `order.create.queue` 仅绑定 1 个 Erlang 进程（1 核），在读写并发下仍卡死在 `~20–21k TPS` 并导致 Confirm 延迟 > 3s 触发恢复误重投。
2. **V1 → V2（4 持久化分片队列 + 独立多连接消费池 + 单次 `SADD` Lua）**：
   - 声明 4 条持久化分片队列（分片 0 保留 `order.create.queue` 兼容历史），按 `orderId` 确定性路由，`RabbitQueueInspector` fail-closed 覆盖全部分片；`ConsumerConnectionPool` (`CacheMode.CONNECTION`) 物理隔离消费连接；`seckill.lua` 合并 `SISMEMBER+SADD` 为单次 `SADD == 0`。
   - 暴露并修复 `c12 × 16 桶` 非整除配额导致的 330–683 次全局 `SELECT ... FOR UPDATE` 行锁风暴（改为整除 `16` 的 `c8` 或 `c16` 后持续档行锁归零），以及 `c16 × pf400`（25,600 在途未确认）触发 RabbitMQ 614 MiB 内存水位流控的问题（收敛为 `c8 × b500 × pf150 × rt15`）。
   - 结果：持续落库由 `18k` 跃升至 **`28k`（3/3 稳定，0 行锁）**，HTTP 15s 由 `18k` 跃升至 **`34k`（3/3 稳定）**，纯 MQ 排空由 `28.4k` 跃升至 **`107.5k–112.7k total / 118.9k–124.9k steady TPS`**。

## 6. 复现命令示例

```bash
# 1. 编译发压与纯排空辅助工具
mkdir -p /tmp/ve1229-tools
docker run --rm -v "$PWD:/work:ro" -v /tmp/ve1229-tools:/tools eclipse-temurin:17-jdk \
  javac -d /tools /work/experiments/capacity-1229/tools/OpenLoopLoadGen.java \
  /work/experiments/capacity-1229/tools/NullHttpServer.java
docker run --rm -v "$PWD:/work:ro" -v /tmp/ve1229-tools:/tools eclipse-temurin:17-jdk \
  javac -cp "/work/target/classes:/work/target/test-libs/*" -d /tools \
  /work/experiments/capacity-1229/tools/DrainBenchLauncher.java

# 2. 复现 Metric B（30s 持续落库 28k 3x 复测 + 30k 首失败档）
python3 experiments/capacity-1229/run_bench.py \
  --worktree "$PWD" --mode sustained --rates 28000,28000,28000,30000,30000,30000 --duration 30 \
  --order-queue-shards 4 --buckets 16 --mysql-buffer-pool 1G \
  --mysql-extra="--innodb-redo-log-capacity=1073741824" \
  --redis-extra="--io-threads 2 --io-threads-do-reads yes" \
  --pub-connections 8 --pub-channels 8 --pub-callbacks 8 --hikari-max-pool 16 \
  --consumer-concurrency 8 --consumer-batch-size 500 --consumer-prefetch 150 --consumer-receive-timeout 15 \
  --app-extra="--server.tomcat.threads.max=400 --server.tomcat.threads.min-spare=64 --server.tomcat.accept-count=1000" \
  --loadgen-groups 16 --loadgen-sockets-per-group 64 --warmup-rate 15000 --warmup-sec 6 \
  --out-dir /tmp/repro_sustained

# 3. 复现 Metric A（15s HTTP 受理 34k 3x + 36k/38k 临界档）
python3 experiments/capacity-1229/run_bench.py \
  --worktree "$PWD" --mode http-burst --rates 34000,34000,34000,36000,38000 --duration 15 \
  --order-queue-shards 4 --buckets 16 --mysql-buffer-pool 1G \
  --mysql-extra="--innodb-redo-log-capacity=1073741824" \
  --redis-extra="--io-threads 2 --io-threads-do-reads yes" \
  --pub-connections 8 --pub-channels 8 --pub-callbacks 8 --hikari-max-pool 16 \
  --consumer-concurrency 8 --consumer-batch-size 500 --consumer-prefetch 150 --consumer-receive-timeout 15 \
  --app-extra="--server.tomcat.threads.max=400 --server.tomcat.threads.min-spare=64 --server.tomcat.accept-count=1000" \
  --loadgen-groups 16 --loadgen-sockets-per-group 64 --warmup-rate 15000 --warmup-sec 6 \
  --out-dir /tmp/repro_http

# 4. 复现 Metric C（纯 MQ 排空 N=500,000 x 3，0 HTTP）
python3 experiments/capacity-1229/run_bench.py \
  --worktree "$PWD" --mode pure-drain --drain-backlog 500000 --drain-preload-rate 25000 --drain-repeats 3 \
  --order-queue-shards 4 --buckets 16 --mysql-buffer-pool 1G \
  --mysql-extra="--innodb-redo-log-capacity=1073741824" \
  --redis-extra="--io-threads 2 --io-threads-do-reads yes" \
  --pub-connections 8 --pub-channels 8 --pub-callbacks 8 --hikari-max-pool 24 \
  --consumer-concurrency 16 --consumer-batch-size 1000 --consumer-prefetch 400 --consumer-receive-timeout 20 \
  --out-dir /tmp/repro_drain
```
