# Voucher Engine 可靠性修复与三项容量寻顶复现指南（VOUCHER-CAPACITY-1229）

## 1. 固定版本与不可妥协的持久化红线

- **最终应用代码固定提交（`src/` 与 `pom.xml` 零漂移）**：`c4aa42f426c824122a8086f03cab577bf5d47601`
- **构建产物 JAR SHA-256**：`2c465f92e92f64f7ebc2e129f117416aa56b56221ac5bb260d2f17640059b1a3`（`target/voucher-engine-1.0.0.jar`）
- **固定宿主与隔离配额**（Intel Core i9-14900KF 32 vCPU / WSL2 Ubuntu 24.04，真实 ext4 Docker 具名卷，严禁 `tmpfs`）：
  - App：`cpuset 0-11`（12 vCPU），`3g` 内存，`-Xms2g -Xmx2g -XX:+UseG1GC -XX:+AlwaysPreTouch`
  - MySQL 8.0：`cpuset 12-17`（6 vCPU），`2g` 内存，`sync_binlog=1`、`innodb_flush_log_at_trx_commit=1`、`log_bin=1`、`REPEATABLE-READ`、`TZ=Asia/Shanghai`
  - RabbitMQ 3.13：`cpuset 18-21`（4 vCPU，`+S 4:4 +A 8`），`1536m` 内存，4 分片下单队列全 `durable=true` + 持久化投递 + `publisher-confirm-type=correlated` + `mandatory=true` + DB 提交后手动 ACK
  - Redis 7：`cpuset 22-23`（2 vCPU），`1g` 内存 / `768mb`，`appendonly=yes`、`appendfsync=everysec`、`maxmemory-policy=noeviction`
  - OpenLoopLoadGen：`cpuset 24-31`（8 vCPU），`2g` 内存 / `1536m` 堆，严格开环、`CLOCK_MONOTONIC` 时钟、全单 `(orderId, userId)` 双方有序 TSV + Raw MySQL 导出 TSV + 排序 Redis/DB 用户集 TSV + 终态原始 `/api/queues/%2f` JSON 落盘校验

## 2. 线上升级前置要求（重要）

本版本修复了 `status=4` 作废墓碑占用 `uk_user_voucher (user_id, voucher_id)` 导致同用户恢复复购失败或二次失败泄漏库存的缺陷，引入了 `STORED` 生成列 `active_user_id`（`status=4` 为 `NULL`）及 `UNIQUE KEY uk_user_voucher (active_user_id, voucher_id)`：

- 全新环境：`src/main/resources/init.sql` 已包含该定义。
- **已有 MySQL 数据卷升级**：Docker 不会重新执行 `/docker-entrypoint-initdb.d`，部署新版服务前**必须先执行** `spec/migrations/003_tombstone_active_unique_key.sql`（严禁旧 schema 与新服务混跑）。
- 实测迁移与 `SHOW CREATE TABLE` 原始记录见 `reliability/ddl_migration_003_verify.log`。

## 3. 可靠性竞态对照与回归证据

所有原始日志归档于 `experiments/capacity-1229/reliability/`：

| 证据文件 | 对应状态 | 实证结果 |
|---|---|---|
| `before_fix_df87f19_race.log` | 修复前基线 `df87f19` | `LateBrokerCallbackRaceTest` **4/5 失败**（注：测试 3「客户端合成 NACK」在 `df87f19` 原本已通过；4 项失败分别为：①迟到真实 `basic.nack`、②迟到真实 `mandatory basic.return+ack`、③同步发送异常后半写、④`realFailureWithoutDirectRollbackStillConvergesOnBothTransientAndPermanentPaths` 同步失败直接回滚 Redis，均出现 `expected: <127> but was: <128>`） |
| `before_fix_c56cdd8_tombstone.log` | M1 初版 `c56cdd8` | 墓碑边界测试 **2/2 失败**：永久失败写 `status=4` 墓碑后，同用户恢复复购返回 HTTP 成功但 DB 0 有效单；二次永久失败误走 `alreadyCommittedCleared` 泄漏 1 库存 |
| `ddl_migration_003_verify.log` | `003` 迁移核验 | 真实 MySQL 8.0 双 1 下新库 `init.sql` 与旧表执行 `003` 迁移后的完整 `SHOW CREATE TABLE` 原文 |
| `after_v2_2_failclosed_14.log` | 最终代码 `c4aa42f` | `RabbitQueueInspectorFailClosedTest` **4/4** + `LateBrokerCallbackRaceTest` **10/10** 全通：含 **7 天（604,800s）原子 `orderId` 退库守卫 + HSCAN 批内去重**（不依赖 `HDEL==1`，不称永久幂等）、非 0 分片积压拦截；第 10 项严格区分 **10A（真实 RabbitMQ Broker 缺失队列 `order.create.queue.4`，真实 AMQP `getQueueInfo==null` + 真实 Mgmt HTTP 200 缺队列）** 与 **10B（确定性注入 HTTP 200 缺 `messages_unacknowledged` 计数字段）**，均 fail-closed 拒绝恢复补偿与静默对账 |
| `after_v2_2_77_full.log` | 最终代码 `c4aa42f` | 单次连续 `mvn test -DreuseForks=false`（`TZ=Asia/Shanghai`）**18 类 77/77 全通过**（0 失败、0 错误、0 跳过） |

## 4. 三项容量指标实证（按 Owner 口径分列主链路口径、全功能限流对照与历史基线归因）

- **结构化 JSON 汇总**：`experiments/capacity-1229/results/CAPACITY-ROLLUP.json`
- **本地全量原始归档（不推公开 Git，均含逐文件 `SHA256SUMS`）**：
  1. 有界 2,048-lane 服务端边界补测 83 文件（含 `null_cal_2048` 50k/65k 校准、持续 `30k/32k/34k` 与 HTTP `38k/40k` 原始文件）：`D:/wyl/_archive/voucher-capacity-1229-raw-evidence/v2_2_boundary_probe_fc.tar.gz`（`113,251,740` bytes，SHA-256 `db46f1b11fdfb525a3bbdf5881a075311abf68603d171cd518fbddd40b86b850`）
  2. 主链路口径 fail-closed 临界复测 138 文件（含终态原始 `/api/queues/%2f` JSON、排序 Redis/DB 用户集 TSV、排序 HTTP/DB pair TSV 与 Raw MySQL 导出 TSV）：`D:/wyl/_archive/voucher-capacity-1229-raw-evidence/v2_2_main_pipeline_fc.tar.gz`（`158,857,935` bytes，SHA-256 `ac84d514cc317d5e930f4c92a33f0e3656bc3b85683fce007721b5d1de2521b0`）
  3. 证据层 fail-closed 5 轮补证 120 文件（覆盖全功能限流 3 指标 + 主链路 34k/28k 首轮）：`D:/wyl/_archive/voucher-capacity-1229-raw-evidence/v2_2_fc_confirm.tar.gz`（`69,021,041` bytes，SHA-256 `f9e62e06a8076a63f4f13c3bfdbb1d2246d665f8a74cd1fbb0ab03475dd79ca6`）
  4. V2.2 全功能限流与控制变量梯度 431 文件（含 Raw MySQL 导出 TSV）：`D:/wyl/_archive/voucher-capacity-1229-raw-evidence/v2_2_full_features.tar.gz`（`378,417,387` bytes，SHA-256 `44cfa3e74dedd044c0db0c4e7d6553c61f6be18c04f144b2de6683afbdb7812a`）
  5. 早期主链路隔离与 B0 基线 582 文件（Dot 保全）：`D:/wyl/_archive/voucher-capacity-1229-raw-evidence/ve1229-runs.tar.gz`（`793,996,737` bytes，SHA-256 `034a4b6909ba0ca15d1bfe3c2a7f14d9450471dd43d554cbc0035d0d0871ba57`）
- **证据层 fail-closed 加固与导出口径说明**：当前 `experiments/capacity-1229/run_bench.py`（`parse_mq_queues_payload` + `all_tracked_queues_clean`，配套脚本 `experiments/capacity-1229/test_run_bench_fail_closed.py` 与真实执行日志 `experiments/capacity-1229/reliability/run_bench_fail_closed_parser.log` 10/10 全通过）对缺队列、缺 `messages_ready`/`messages_unacknowledged`、布尔/非整数、负值、畸形 JSON 及 `durable != true` 严格 fail-closed，启动校验全部 9/9 条追踪队列 durable，并落盘终态原始 `/api/queues/%2f` JSON 与排序 Redis/DB 用户集 TSV（`users_sha256_equal=True`）。MySQL 原始导出 SQL 口径为 `WHERE voucher_id=... AND status=0 ORDER BY id ASC`（仅导出 `status=0` 有效订单行，未导出非 0 状态行）。早期 `ve1229-runs.tar.gz` 与 `v2_2_full_features.tar.gz`（18 轮，431/431 文件 SHA 与有效单/用户/分桶库存/TPS 均已通过独立复核）采集时未落盘原始 Management HTTP JSON 及排序 Redis 用户集 TSV，不能对旧 Redis 用户集与 MQ 缺项做离线重算；新增 `v2_2_fc_confirm.tar.gz`（120/120 文件 SHA 与 5/5 轮独立验收已通过关闭）与 `v2_2_main_pipeline_fc.tar.gz` 作为证据层与主链路临界补证，新/旧证据与口径严格分列、绝不混用。

### 4.1 主链路口径（Owner 明确口径：`c4aa42f`，仅关闭限流 `rate-limit=false`，其余全部可靠性功能开启，fail-closed 脚本实测）
配置：`rate-limit=false`（不修改生产默认 `true`）；`timeout-scan=true`、`reconcile=true`、`pending-recovery=true`、`refund-relay=true`、`cache-refresh=true` 全部开启；MySQL 双 1 + `1G` BP/`1G` Redo、Redis AOF + `--io-threads 2`、RabbitMQ 4 持久化分片（9/9 追踪队列 `durable=true`）、`c8×b500×pf150×rt15`、`hikari=16`、`pub 8×8/8cb`、Tomcat `400` + `max-keep-alive-requests=-1`。紧凑结果与全部终态原始 `/api/queues/%2f` JSON 见 `results/v2_2_fc_confirm/`、`results/v2_2_main_pipeline_fc/` 与 `results/v2_2_boundary_probe_fc/`。

| 指标 | 主链路口径实测结果（`c4aa42f`，fail-closed 落盘核验） | 紧邻高档与 2,048-lane 有界边界实证 | 核验与瓶颈说明 |
|---|---|---|---|
| **A. HTTP 成功受理 QPS**（15s 开环） | **已测最高 3/3 档：`34,000 req/s`**<br>新 fail-closed 3/3 全通均值：`acc=33,993.1/s`、`disp_p99=7.89ms`、`http_p99=31.76ms`（`30.95/34.33/30.01ms`）、`db_catchup=1.662s`、`all_quiet=7.004s`（**历史同口径累计 6/6 全通**） | **`36,000`**：单轮通过（`http_p99=35.90ms`，未做 3/3 复测）<br>**`38,000`**：端到端严格门禁未过（0/2，1,024 / 2,048 lanes 均同时超 `disp_p99=106/95.4ms` 与 `http_p99=57.12/71.78ms`，不冒称纯服务端首失败）<br>**`40,000`（2,048 lanes）**：**纯服务端 `http_p99` 首失败**（`lg_valid=True`, `disp_p99=0.43ms`, `http_p99=50.86ms > 50ms`, `acc=39,910.2/s`） | 全轮 `verified=True`、`pairs_sha256_equal=True`、`users_sha256_equal=True`、`9/9 durable & zero`、`pending=0`；即便 38k/40k 超延迟门禁仍零丢单零错账 |
| **B. 正常开环持续落库 TPS**（30s 开环） | **已测最高 3/3 档：`28,000 req/s`**<br>新 fail-closed 3/3 全通均值：`acc=27,989.1/s`、`disp_p99=1.09ms`、`http_p99=27.13ms`（`26.67/22.65/32.07ms`）、窗口落库 **`27,574.2 TPS`**（中段稳态 **`27,992.1 TPS`**）、`db_catchup=0.716s`、`all_quiet=6.588s`（**历史同口径累计 5/6**，注：早期未修脚本 3 轮中 Run 2 曾因 `disp_p99=40.1ms` 未过） | **`30,000`（2,048 lanes）**：**有效发压下纯服务端首失败**（`lg_valid=True`, `disp_p99=0.14ms`, `http_p99=29.48ms`，窗口落库 `29,303.3 TPS = 97.68% < 98%` 门禁，中段 `30,012.7 TPS`, `catchup=0.972s`；注：此前 1,024 lanes 30k 仅因末尾缺 321 槽 `lg_valid=False`，不作服务端失败依据）<br>**`32,000`（2,048 lanes）**：边缘单轮通过（`lg_valid=True`, `http_p99=46.78ms` 紧贴 50ms 线，`db_win=31,885.9 TPS`）<br>**`34,000`（2,048 lanes）**：再次有效发压失败（`lg_valid=True`, `disp_p99=1.03ms`, `http_p99=45.69ms`, `db_win=33,074.1 TPS = 97.28% < 98%`） | 3 轮 28k（252 万单）与 3 轮边界补测（288 万单）全部逐单有序 pair 与 Redis/DB 用户集 SHA-256 一致、16 桶库存守恒、无锁等待 |
| **C. 纯 MQ 积压排空 TPS**（0 HTTP，N=500,000，统一 `c8×b500`） | **本机 4 核 MQ 接近满载下已测最高值**（无严格首失败档）：<br>2 轮 fail-closed 均值 **`109,651.0 total TPS / 117,759.1 steady (10–90%) TPS`**（Run 1 `111,257.0 / 120,648.3`；Run 2 `108,045.0 / 114,869.9`；另全功能 `full_drain_c8` 1 轮 `100,776.0 / 111,621.9`） | 无严格首失败档，4 核 RabbitMQ 达满载（~389%/400%），3/3 fail-closed 均 `verified=True`、`pairs/users_sha256_equal=True` | 真实 HTTP 预装 50 万持久化消息至 4 分片、确认 DB=0 & pending=0 后恢复消费，纯排空验证消费与 MySQL 双 1 批写上限 |

### 4.2 对照口径：全功能开启同实例单 Redis 限流（`c4aa42f`，保留对照，不改生产限流默认）
配置：`rate-limit=true`（**实验阈值**：用户桶 `user-capacity=5 / user-rate=2`，全局桶 `global-capacity=600000 / global-rate=100000`，参数名匹配生产 `@Value`，每请求真实执行 `token_bucket.lua`），其余同 4.1：

| 指标 | 已测最高 3/3 档 / 本机已测最高 | 紧邻边缘 / 首失败档 | fail-closed 补证与归因 |
|---|---|---|---|
| **A. HTTP 15s** | **已测最高 3/3 档：`10,000 req/s`**（均值 `10,000.0/s`, `http_p99=23.47ms`, `db_catchup=0.751s`, `all_quiet=5.920s`） | `12k` 2/3（`38.2–69.7ms`）、`14k` 1/3、`15k` **0/1**（实测 1 轮，`http_p99=82.81ms`） | fail-closed `full_http_10k` PASS（`http_p99=29.37ms`, `pairs/users_sha256_equal=True`） |
| **B. 持续落库 30s** | **已测最高 3/3 档：`10,000 req/s`**（`db_win=9,949.2 TPS`, `db_mid=9,958.0`, `http_p99=25.36ms`, `db_catchup=0.543s`, `all_quiet=7.154s`） | `12k` 2/3（Run 3 `55.59ms`）、`14k` 0/3（`73.3–88.0ms`） | fail-closed `full_sust_10k` PASS（`db_win=9,940.2 TPS`, `http_p99=49.31ms`, `pairs/users_sha256_equal=True`） |
| **C. 纯 MQ 排空**（N=500k × 3） | 统一 `c8×b500` **`104,085 total / 112,050 steady`**；扩展 `c16×b1000` **`100,521 total / 125,057 steady`** | 3/3 `pairs_sha256_equal=True` | fail-closed `full_drain_c8` PASS（`100,776.0 / 111,621.9`） |

- **控制变量定量归因**：对比 4.1（`timeout-scan=true + reconcile=true, rate-limit=false`）与 4.2（`rate-limit=true`）及早期隔离口径（`11aa749` 关闭 `timeout-scan/reconcile/rate-limit`，34k/28k/107.5k–112.7k），可见 `timeout-scan` 与 `reconcile` 在活跃期额外开销很小；`34k/28k → 10k` 的明显落差主要与同实例 2 核 Redis 叠加 `token_bucket.lua`（每请求额外 1 RTT + 9 条 Redis 命令 + 4 次 AOF 写 + 短 TTL 过期，且依赖墙钟 `redis.call('TIME')`）强相关。

### 4.3 基线 B0 对照与多变量归因（严禁将全部收益归于单项）
为避免发压器与连接层改动混淆服务端真实收益，将 B0 原始实证与所有变更变量逐项拆解如下：

1. **旧发压器瓶颈改善实证（非服务端 18k 饱和）**：
   - 原始归档 `results/b0_http_c56cdd8/http-burst_2_r24000_result.json` 实证：B0 在旧发压器 **`512` lanes（`16×32`）**、1024m 堆与大 `long[]` 统计数组、Tomcat 默认 `max-keep-alive-requests=100` 下，`24,000 req/s` 实际已受理 **`23,997.87/s`**（36 万单全成功、`http_p99=16.74ms`），其失败是第 4 秒出现约 400ms 发压/连接重建停顿（`per_sec_written[3]=15,025`, `max_in_flight=512`, **`disp_p99=420.0ms`**）触发 `loadgen_valid=False`，**不能将 B0 `18k → 34k` 全部归因于服务端单点优化**。
   - 发压端升级至 **`1,024` lanes（`16×64`）** 与 **`2,048` lanes（`16×128`）** + 紧凑 `int[]` 微秒统计数组 + `1536m` 堆 + `CLOCK_MONOTONIC` 后，`NullHttpServer` 5s 空靶校准实证：
     - `1,024 lanes`：`50k` `acc_qps=49,979.6`, **`disp_p99=0.14ms`**, `http_p99=0.17ms`；`65k` `acc_qps=64,995.8`, **`disp_p99=12.36ms`**, `http_p99=0.54ms`
     - `2,048 lanes`：`50k` `written=250,000/250,000`, `acc_qps=49,985.6`, **`disp_p99=0.14ms`**, `http_p99=0.18ms`；`65k` `written=325,000/325,000`, `acc_qps=64,999.6`, **`disp_p99=0.14ms`**, `http_p99=0.26ms`（按 Little's Law 消除 30k–40k 下 50ms 瞬时毛刺的发压满槽耦合）
2. **HTTP 连接层与服务端受理/发布热路径变量**（零降可靠性）：
   - `server.tomcat.max-keep-alive-requests=-1`（消除默认每 100 次请求强制断连重建风暴）+ `threads.max=400 / min-spare=64 / accept-count=1000`；
   - `TraceIdFilter` `ThreadLocalRandom`、`VoucherOrderServiceImpl` `StringBuilder` JSON、`seckill.lua` 单次 `SADD==0`、`PendingOrderTracker` 批量 `1000`、`StripedPublisherConnectionFactory` `LeasedPublisherChannel`（8×8/8cb）+ Redis `--io-threads 2`。
3. **消费端与持久化层真实吞吐跃升**（不受旧 512-lane 限制的直接服务端增益）：
   - 原始归档 `results/b0_sustained_565e3c0/sustained_2_r21000_result.json` 实证：B0 持续落库 `21k` 时 `loadgen_valid=True`（`disp_p99=0.11ms, http_p99=3.66ms`），纯因单队列消费与 MySQL 落库滞后导致 `sustained_pass=False`（有效通过档 `18k / 17,925 TPS`）；纯 MQ 排空亦仅 `28,360 total / 30,688 steady TPS`（N=300k×2）。
   - 经 **4 持久化分片队列** + `ConsumerConnectionPool` + `OrderCreateConsumer` 零 DOM JSON 与多行 JDBC `INSERT IGNORE` 批写（`c8×b500×pf150×rt15`）+ `hikari=16` + MySQL `1G` BP/`1G` Redo（全程双 1）协同优化后，主链路持续落库 3/3 提升至 **`28k`（`27,574 TPS` 窗口 / `27,992 TPS` 中段）**，纯 MQ 排空提升至 **`109,651 total / 117,759 steady TPS`**（约 3.8×）。
