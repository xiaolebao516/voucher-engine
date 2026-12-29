# Voucher Engine 可靠性修复与三项容量寻顶复现指南（VOUCHER-CAPACITY-1229）

## 1. 固定版本与不可妥协的持久化红线

- **最终应用代码固定提交（`src/` 与 `pom.xml` 零漂移）**：`c4aa42f426c824122a8086f03cab577bf5d47601`
- **构建产物 JAR SHA-256**：`2c465f92e92f64f7ebc2e129f117416aa56b56221ac5bb260d2f17640059b1a3`（`target/voucher-engine-1.0.0.jar`）
- **固定宿主与隔离配额**（Intel Core i9-14900KF 32 vCPU / WSL2 Ubuntu 24.04，真实 ext4 Docker 具名卷，严禁 `tmpfs`）：
  - App：`cpuset 0-11`（12 vCPU），`3g` 内存，`-Xms2g -Xmx2g -XX:+UseG1GC -XX:+AlwaysPreTouch`
  - MySQL 8.0：`cpuset 12-17`（6 vCPU），`2g` 内存，`sync_binlog=1`、`innodb_flush_log_at_trx_commit=1`、`log_bin=1`、`REPEATABLE-READ`、`TZ=Asia/Shanghai`
  - RabbitMQ 3.13：`cpuset 18-21`（4 vCPU，`+S 4:4 +A 8`），`1536m` 内存，4 分片下单队列全 `durable=true` + 持久化投递 + `publisher-confirm-type=correlated` + `mandatory=true` + DB 提交后手动 ACK
  - Redis 7：`cpuset 22-23`（2 vCPU），`1g` 内存 / `768mb`，`appendonly=yes`、`appendfsync=everysec`、`maxmemory-policy=noeviction`
  - OpenLoopLoadGen：`cpuset 24-31`（8 vCPU），`2g` 内存 / `1536m` 堆，严格开环、`CLOCK_MONOTONIC` 时钟、全单 `(orderId, userId)` 双方有序 TSV + Raw MySQL 导出 SHA-256 校验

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

## 4. 三项容量指标对照（严格区分全功能在线口径、控制变量归因与主链路隔离口径）

- **结构化 JSON 汇总**：`experiments/capacity-1229/results/CAPACITY-ROLLUP.json`
- **本地全量原始归档（含每轮原始 `samples`、`ids`、有序 HTTP/DB 原始导出 TSV 与逐文件 SHA256SUMS，不推公开 Git）**：
  - 主链路隔离全量 582 文件（Dot 保全）：`D:/wyl/_archive/voucher-capacity-1229-raw-evidence/ve1229-runs.tar.gz`（793,996,737 bytes，SHA-256 `034a4b6909ba0ca15d1bfe3c2a7f14d9450471dd43d554cbc0035d0d0871ba57`）
  - V2.2 全功能与控制变量全量 431 文件（含 Raw MySQL 导出 TSV）：`D:/wyl/_archive/voucher-capacity-1229-raw-evidence/v2_2_full_features.tar.gz`（378,417,387 bytes，SHA-256 `44cfa3e74dedd044c0db0c4e7d6553c61f6be18c04f144b2de6683afbdb7812a`）
  - V2.2 证据层 fail-closed 临界复测 120 文件（含终态原始 `/api/queues/%2f` JSON、排序 Redis/DB 用户集 TSV 与 Raw MySQL 导出 TSV）：`D:/wyl/_archive/voucher-capacity-1229-raw-evidence/v2_2_fc_confirm.tar.gz`（69,021,041 bytes，SHA-256 `f9e62e06a8076a63f4f13c3bfdbb1d2246d665f8a74cd1fbb0ab03475dd79ca6`）
  - **历史证据边界说明**：早期归档 `ve1229-runs.tar.gz` 与 `v2_2_full_features.tar.gz` 采集时，`run_bench.py` 的 `mq_queues_snapshot` 尚存在缺失 `messages_ready`/`messages_unacknowledged` 字段默认置 0 的隐患且未落盘原始 Management HTTP JSON 及排序 Redis 用户集 TSV（Redis 用户集仅在内存比较）。后续已修复脚本并新增第 4.4 节最小必要临界复测补证，新/旧证据与口径严格分列、不混合。

### 发压器空服校准（排除发压器瓶颈）
- `OpenLoopLoadGen`（16×64 = 1,024 低 GC `int[]` 连接，1536m 堆，`CLOCK_MONOTONIC`）对 `NullHttpServer` 5s 校准：
  - `50,000 req/s`：`written=249,909/250,000`, `acc_qps=49,979.6`, `disp_p99=0.14ms`, `http_p99=0.17ms`, `mono_ok=True`
  - `65,000 req/s`：`written=324,992/325,000`, `acc_qps=64,995.8`, `disp_p99=12.36ms`, `http_p99=0.54ms`, `mono_ok=True`

### 4.1 口径 1：全功能在线口径（`c4aa42f`，全部保护与后台任务 100% 开启）
配置：`rate-limit=true`（**实验阈值**：用户桶 `user-capacity=5 / user-rate=2`，全局桶 `global-capacity=600000 / global-rate=100000`，参数名与生产 `@Value` 完全一致，每请求真实执行 `token_bucket.lua`）、`timeout-scan=true`、`reconcile=true`、`pending-recovery=true`、`refund-relay=true`、`cache-refresh=true`；4 持久化分片、`c8×b500×pf150×rt15`、`hikari=16`、`pub 8×8/8cb`、Tomcat `400`、MySQL `1G` BP + `1G` Redo、Redis `--io-threads 2`。所有轮次均完成双方有序 `(orderId, userId)` Raw DB 导出 SHA-256 一致性核验（`sha_eq=True, recon=True`），并区分 `db_catchup`（MySQL 追齐）与 `all_quiet`（含 pending=0 与 RabbitMQ Management API 5s 统计归零）。

| 指标 | 已测最高 3/3 档 / 本机已测最高 | 紧邻首失败 / 边缘档 | 瓶颈与说明 |
|---|---|---|---|
| **A. HTTP 成功受理 QPS**（15s 开环） | **已测最高 3/3 档：`10,000 req/s`**<br>均值 `10,000.0/s`、`disp_p99` 均 `0.10ms`、`http_p99` 均 `23.47ms`（`30.49/17.20/22.72ms`）、`db_catchup` 均 `0.751s`、`all_quiet` 均 `5.920s`、`sha_eq=True` | **`12,000`** 边缘 2/3（`http_p99=43.83/69.68/38.17ms`）；**`14,000`** 1/3；**`15,000`** 0/3（`http_p99=82.81ms`） | 单实例 2 核 Redis 叠加 `token_bucket.lua`（每请求额外 1 RTT + 9 条 Redis 命令 + 4 次 AOF 写入 + 高频短 TTL 过期），在 `12k–15k` 即把 Redis 主命令线程顶满（21k 达 `196–205%`） |
| **B. 正常开环持续落库 TPS**（30s 开环） | **已测最高 3/3 档：`10,000 req/s`**<br>窗口落库均值 **`9,949.2 TPS`**（中段 **`9,958.0 TPS`**）、`disp_p99` 均 `0.10ms`、`http_p99` 均 `25.36ms`、`db_catchup` 均 `0.543s`、`all_quiet` 均 `7.154s`、`sha_eq=True` | **`12,000`** 边缘 2/3（Run 3 `http_p99=55.59ms`）；**`14,000`** 首稳定失败 0/3（`http_p99=73.3–88.0ms`） | 同上，单 Redis 限流脚本成为第一瓶颈；MySQL 仅 ~25–30%/600% CPU |
| **C. 纯 MQ 积压排空 TPS**（0 HTTP，N=500,000 × 3） | **本机 4 核 MQ 接近满载下已测最高值**（无严格首失败档）：<br>统一 `c8×b500`：均值 **`104,085 total / 112,050 steady TPS`**（`103.6k/103.6k/105.0k`）<br>扩展 `c16×b1000`：均值 **`100,521 total / 125,057 steady TPS`**（`104.0k/99.0k/98.6k`） | 3/3 均 `sha_eq=True, recon=True`（150 万单逐单有序 DB 导出哈希一致） | 消费排空不经过 HTTP 限流，全后台任务开启下仍维持 > 10 万 total / 11.2–12.5 万 steady TPS，硬上限仍在 4 核 MQ |

### 4.2 口径 2：控制变量归因（`c4aa42f`，全可靠性后台任务开启，仅关闭同实例 `rate-limit`）
目的：定量拆分「超时扫表 + 静默对账」与「同实例 Redis 限流脚本」各自开销（模拟真实高并发生产中限流下沉至网关层或独立限流 Redis 集群的部署形态）：

- **`timeout-scan=true` + `reconcile=true` + `pending-recovery=true` + `refund-relay=true` + `cache-refresh=true`，`rate-limit=false`**：
  - **Metric A（15s HTTP @ `34,000 req/s` × 3）**：**3/3 全通**（均值 `33,988.5/s`, `disp_p99` 均 `9.13ms`, `http_p99` 均 `30.12ms`, `db_catchup` 均 `1.225s`, `all_quiet` 均 `6.330s`, `sha_eq=True, recon=True`）。
  - **Metric B（30s 持续 @ `28,000 req/s` × 3）**：**2/3 通过**（`db_win` 均 `27,739.0 TPS`, `db_catchup` 均 `0.479s`, `all_quiet` 均 `6.849s`, Run 2 `disp_p99=40.1ms` 抖动，3/3 `sha_eq=True, recon=True`）。
- **结论**：`timeout-scan` 与 `reconcile` 在活跃流量期对吞吐影响近乎为零（必须始终开启，不可因压测关闭）；`34k/28k → 10k` 的落差 100% 来自同实例 2 核 Redis 承载 `token_bucket.lua`（且注意 `token_bucket.lua` 使用墙钟 `redis.call('TIME')`，在宿主机墙钟回跳 14s 时会冻结补充直至追平，线上高并发场景应独立部署限流层或改用单调时钟方案）。

### 4.3 口径 3：主链路隔离口径对照（基线 B0 vs `11aa749`，明确仅关闭限流/超时扫表/定时对账，不冒充全功能口径）

| 指标 | 基线 B0（单队列默认，关闭限流/超时扫表/对账） | `11aa749` 主链路隔离（4 分片 `c8×b500`，关闭限流/超时扫表/对账） | 备注（准确口径） |
|---|---|---|---|
| **A. HTTP 15s** | `18,000 req/s`（24k `disp_p99=420ms` 失败） | **已测最高 3/3 档 `34,000 req/s`**（均值 `33,995.2/s`, `http_p99` 均 `32.20ms`） | `32k` 首轮冷起曾 2/3、`36k` 2/3、`38k` 0/3 |
| **B. 持续落库 30s** | `18,000 req/s`（`17,925 TPS`；21k 失败） | **已测最高 3/3 档 `28,000 req/s`**（均值 `27,736.1 TPS`, `catchup=0.537s`） | `30k` 0/3 首失败档 |
| **C. 纯 MQ 排空** | `28,360 total / 30,688 steady TPS`（N=300k×2） | 本机 4 核 MQ 接近满载已测最高：`c8` **`107,510 total / 118,877 steady`**、`c16` **`112,651 total / 124,904 steady`**（N=500k×3） | 无严格首失败档，4 核 MQ 达 `389%/400%` |

### 4.4 证据层 fail-closed 压测脚本修复与最小必要临界复测补证（固定生产代码 `c4aa42f`）
针对独审续回发现的证据层隐患，已加固 `experiments/capacity-1229/run_bench.py`（`src/` 与 `pom.xml` 相对 `c4aa42f` 零改动）：
- `parse_mq_queues_payload` + `all_tracked_queues_clean` 严格 fail-closed：缺队列、缺 `messages_ready`/`messages_unacknowledged`、布尔或非整数类型、负值、或 `durable != true` 一律判定无效（6/6 解析器单测通过）；启动校验全部 9 条追踪队列齐全且 `durable=true`；
- `wait_drain_and_reconcile` 落盘终态原始 `/api/queues/%2f` 响应（`*_mq_queues_final_raw.json` + SHA-256，已随紧凑结果提交至 `results/v2_2_fc_confirm/`）、排序 Redis 用户集（`*_redis_users_sorted.tsv`）与排序 DB 用户集（`*_db_users_sorted.tsv`），并将 `users_sha256_equal` 与 `all_tracked_queues_zero` 纳入 `verified` 强门禁（终态队列快照带 12s 轮询以消化 RabbitMQ Management API 5s 统计延迟，仍严格 fail-closed）。

在完全相同的硬件隔离配置下，对各口径关键档位执行最小必要复测 **5/5 全部通过**（完整原始文件归档于 `v2_2_fc_confirm.tar.gz`）：

| 复测项（`c4aa42f`） | 口径开关 | 关键实测结果 | 强门禁校验（原始落盘 SHA-256） |
|---|---|---|---|
| `full_http_10k`（15s @ 10k） | 全功能开启（限流实验阈值 `600k/100k`） | `acc=10,000.0/s`, `disp_p99=0.10ms`, `http_p99=29.37ms`, `db_catchup=0.239s`, `all_quiet=7.862s` | `verified=True`, `pairs_sha256_equal=True`, `users_sha256_equal=True`, `9/9 durable & zero`, `pending=0` |
| `full_sust_10k`（30s @ 10k） | 全功能开启（限流实验阈值 `600k/100k`） | `acc=9,995.77/s`, `db_win=9,940.15 TPS`, `db_mid=9,965.12`, `http_p99=49.31ms`, `db_catchup=0.311s`, `all_quiet=7.832s` | `verified=True`, `pairs_sha256_equal=True`, `users_sha256_equal=True`, `9/9 durable & zero`, `pending=0` |
| `full_drain_c8`（N=500k, `c8×b500`） | 全功能开启（限流实验阈值 `600k/100k`） | `total_s=4.9615s`, `total_tps=100,775.98`, `steady_10_90_tps=111,621.89`, `all_quiet=4.83s` | `verified=True`, `pairs_sha256_equal=True`, `users_sha256_equal=True`, `9/9 durable & zero`, `pending=0` |
| `tasks_on_norl_http_34k`（15s @ 34k） | `timeout-scan=true` + `reconcile=true`，`rate-limit=false` | `acc=33,995.93/s`, `disp_p99=11.54ms`, `http_p99=30.95ms`, `db_win=32,813.17`, `db_mid=34,010.66`, `db_catchup=2.215s`, `all_quiet=7.937s` | `verified=True`, `pairs_sha256_equal=True`, `users_sha256_equal=True`, `9/9 durable & zero`, `pending=0` |
| `tasks_on_norl_sust_28k`（30s @ 28k） | `timeout-scan=true` + `reconcile=true`，`rate-limit=false` | `acc=27,999.77/s`, `disp_p99=0.16ms`, `http_p99=26.67ms`, `db_win=27,477.97 TPS`, `db_mid=28,022.04`, `db_catchup=0.545s`, `all_quiet=8.201s` | `verified=True`, `pairs_sha256_equal=True`, `users_sha256_equal=True`, `9/9 durable & zero`, `pending=0` |
