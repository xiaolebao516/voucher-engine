# Voucher callback and capacity validation status

- **Task ID**: `VOUCHER-CAPACITY-1229`
- **Leader**: EE317 Antigravity Desktop Gemini Neon (XHigh) (`dalebao516` Google AI Pro)
- **Protocol**: `v1.3.0` (`sha256:4407e45736efd7c07cc1a2fb7b55aa107bee7624400bf28fd6bc51c2d5fe56b9`)
- **Base `origin/main`**: `df87f19d0e70cd08b14719b851a8f60ac075ce05`
- **Working Branch / Worktree**: `feat/voucher-callback-capacity-1229` (`D:/wyl/voucher-engine-wt-1229`)
- **Final Candidate Application Code SHA (`src/` + `pom.xml` 零漂移)**: `11aa7499da6d1991f7497b3296ddc0c0b149df9d`
- **Final Candidate Branch Head SHA（含压测脚本与全量 JSON 证据归档）**: `c5741540a62cab2c40d62d3a9ff1ba5a8c55bd75`（`git diff 11aa749..c574154 -- src/ pom.xml` 为空）
- **Built Artifact JAR SHA-256**: `e078b52c92387492843fef70b8cd6cea40b24aa801a3b153de5846f1ebc531ed`（`target/voucher-engine-1.0.0.jar`）
- **Status**: **最终候选已就绪，待 Dot 独立审查与验收（尚未合入 `main`）**。已完成全部可靠性修复（含 Dot M1 墓碑复购缺陷 & Dot M1.1 退库幂等/HSCAN 重放风险闭环 + `003` DDL 实测迁移日志 + 连续 17 类 **72/72** 无跳过自测）及不降双 1/AOF/可靠确认下的三项独立容量寻顶、首失败档实证与临界档连续 3× 复测，所有原始日志与结构化 JSON 证据已推送至 `origin/feat/voucher-callback-capacity-1229`。

---

## Milestone 1 + 1.1｜迟到 Broker 回调、同步异常与 `status=4` 墓碑复购缺陷闭环（已获 Dot M1.1 定点复核）

- **历史固定提交**: `c56cdd8b6321dea2a7ab01edff1c6f00dea2d03a`（M1）→ `565e3c0c7b087f0e36ae6740d1854ec061c37390`（M1.1）
- **已归档修复前/后原始对照日志**:
  - `experiments/capacity-1229/reliability/before_fix_df87f19_race.log`（修复前 `df87f19` 4/5 失败：迟到 `basic.nack`、`mandatory basic.return+ack`、客户端合成 NACK、同步发送异常均误回滚 Redis 至 128 而 DB 为 127）
  - `experiments/capacity-1229/reliability/before_fix_c56cdd8_tombstone.log`（M1 初版 `c56cdd8` 2/2 失败：验证路径 A 返回成功却无有效订单、路径 B 误判 `alreadyCommittedCleared` 泄漏库存）
  - `experiments/capacity-1229/reliability/after_fix_7_race.log`（`565e3c0` 修复后 7/7 通过）
  - `experiments/capacity-1229/reliability/ddl_migration_003_verify.log`（真实 MySQL 8.0 双 1 实例下新库 `init.sql` 与旧 schema 执行 `spec/migrations/003_tombstone_active_unique_key.sql` 后的完整 `SHOW CREATE TABLE` 原文）
- **线上升级强制前置声明**：已有 Docker MySQL 卷不会重跑 `/docker-entrypoint-initdb.d`，正式集成/上线新版服务前**必须先执行** `spec/migrations/003_tombstone_active_unique_key.sql`，严禁旧 schema 与新服务混跑。

---

## Milestone 1.2｜关闭 Dot M1.1 静态边界审查 + 分片队列 fail-closed 巡检 + 全量 72/72 连续回归

- **固定提交**: `409c846` → `d409a62` → **`11aa7499da6d1991f7497b3296ddc0c0b149df9d`**（已推送）
- **针对 Dot M1.1 审查意见的定点修复与验证**:
  1. **`seckill_rollback.lua` + `HSCAN` 重复重放保护（不机械依赖 `HDEL==1`）**:
     - `src/main/resources/lua/seckill_rollback.lua`：新增可选 `KEYS[5] = seckill:rollback:{orderId}`（`SET EX 604800`）按 `orderId` 幂等保护；首次执行即便迟到 ACK 的 `PendingOrderTracker` 已提前 `HDEL` 删除 `pending`，仍执行退库（防止库存泄漏）；同 `orderId` 重复重放则直接返回 `3` 且零改动库存与用户集合，绝不误退同用户新单 `O2`。
     - `SeckillPendingRecoveryTask.java`：`HSCAN` 单轮按 `Set<String> seenFields` 去重并传入 `KEYS[5]` 与 `604800`。
     - `LateBrokerCallbackRaceTest` 第 8 项（`rollbackIdempotencyGuardProtectsNewOrderEvenOnDuplicateReplayAndLateAckHdel`）：实测模拟迟到 ACK 先删 `O1` pending 后首退成功（`rb1=1, stock=128`）→ 同用户新单 `O2` 正常落库（`stock=127`）→ 重放旧 `O1` 回滚脚本命中幂等返回 `3`，`O2` 库存与用户去重纹丝不动。
  2. **4 分片持久化下单队列全链路 fail-closed 验证**:
     - `RabbitMqConfig.java`：声明 4 条持久化分片队列（`order.create.queue` 保持原名兼容历史与重试队列 + `order.create.queue.1..3`，均 `durable=true` + DLX 绑定）；独立 `ConsumerConnectionPool`（`CacheMode.CONNECTION` + `DisposableBean`，不覆盖 Spring Boot 主 `ConnectionFactory`）。
     - `RabbitQueueInspector.java`：动态巡检全部下单分片队列 + 5 条辅助队列（共 9 条队列）的 `ready + unacked`。
     - `LateBrokerCallbackRaceTest` 第 9 项（`shardedOrderQueuesAreAuditedFailClosedAndConsumedEndToEnd`）：实测向非 0 分片 `order.create.queue.2` 注入在途消息时，恢复任务延后补偿（`deferred=1, compensated=0`）、对账任务因 `mq_backlog_non_empty` 拦截执行；恢复消费后正常落库并零漂移收敛。
  3. **附带根因修复（回归期间暴露的真实缺陷）**:
     - `OrderTimeoutScanTask.java` & `LocalMessageService.java`：`next_retry_time` 改为 `LocalDateTime.now().truncatedTo(ChronoUnit.SECONDS)`，消除 `.500–.999s` 被 MySQL `DATETIME(0)` 向上舍入至下一秒导致即时 `relayOneBatch()` 漏拉取的 50% 偶发缺陷。
     - 集成测试等待辅助方法统一改为单调时钟 `System.nanoTime()`，免疫 WSL2 宿主机墙钟跳变。
- **最终候选全量可靠性自测（`11aa749`）**:
  - 真实双 1 MySQL 8.0 (`sync_binlog=1, innodb_flush_log_at_trx_commit=1, REPEATABLE-READ, +08:00`) + Redis 7 AOF (`everysec/noeviction`) + RabbitMQ 3.13.7 + `-DreuseForks=false`
  - 单次连续无中断通过：**17 个测试类，72/72 PASS（Failures=0, Errors=0, Skipped=0）**
  - 原始完整日志已归档：
    - `experiments/capacity-1229/reliability/after_v2_9_race.log`（`LateBrokerCallbackRaceTest` **9/9 PASS**）
    - `experiments/capacity-1229/reliability/after_v2_72_full.log`（完整 **72/72 PASS**）
    - `experiments/capacity-1229/reliability/ddl_migration_003_verify.log`（`init.sql` + 旧表 `003` 迁移 `SHOW CREATE TABLE`）

---

## Milestone 2｜三项独立容量寻顶、优化演进与 3× 临界复测（基于最终固定 SHA `11aa749` / JAR `e078b52c...`）

### 固定硬件、持久化红线与发压校准（全部零妥协）
- **硬件切分（固定，全程实核 WSL 空闲 15 GiB，未触动无关容器 `comfy-wan22-i2v-comfyui-1`）**：App `0-11`（12c, 3g/2g G1GC）、MySQL `12-17`（6c, 2g）、RabbitMQ `18-21`（4c `+S 4:4 +A 8`, 1536m）、Redis `22-23`（2c, 1g/768m）、LoadGen `24-31`（8c, 2g/1536m）；全部使用真实 ext4 Docker 具名卷（严禁 `tmpfs`）。
- **持久化门禁（`run_bench.py` 启动 fail-closed 实核写入 `env_manifest.json`）**：MySQL `sync_binlog=1, innodb_flush_log_at_trx_commit=1, log_bin=1, REPEATABLE-READ`；Redis `appendonly=yes, appendfsync=everysec, maxmemory-policy=noeviction`；RabbitMQ 4 分片队列全 `durable=true` + 持久化投递 + `correlated` confirms + `mandatory=true` + DB 提交后手动 ACK。
- **时钟与发压器校准（排除发压器瓶颈与时钟漂移）**：
  - 全链路窗口边界与插值统一改用跨 WSL/Docker 共享内核 `CLOCK_MONOTONIC`（`mono_ok=True`），彻底免疫 WSL2 墙钟跳变；`OpenLoopLoadGen` 直方图压缩为 `int[]`（1024 车道低 GC，`1536m` 堆）。
  - 空服校准（`experiments/capacity-1229/results/null_cal_1024/`）：`50k × 5s` 达 `acc_qps=49,979.6, disp_p99=0.14ms, http_p99=0.17ms`；`65k × 5s` 达 `acc_qps=64,995.8, disp_p99=12.36ms, http_p99=0.54ms`（0 错）。
- **全量双向对账门禁**：每一轮梯度与复测均在停流排空后逐单导出 MySQL `tb_voucher_order` 与发压端收据 `*_ids.tsv`，校核 `(orderId, userId)` 集合完全相等（`missing=0, extra=0`）、无重复、16 桶逐桶守恒、Redis 库存 == MySQL 总库存、Redis 用户集 == MySQL 活跃用户集、`pending=0`、全 9 条 MQ 队列 `ready=0 & unacked=0`，并把 `ids_tsv_sha256` 写入结果 JSON。

### 关键优化演进（均有实证数据归档于 `experiments/capacity-1229/results/`）
1. **热路径零锁/零反射（V1 `409c846`）**：`TraceIdFilter` `ThreadLocalRandom` 替换 `UUID.randomUUID()` 锁；`VoucherOrderServiceImpl` 去 Hutool 反射；`StripedPublisherConnectionFactory` 具体类 `LeasedPublisherChannel` 去 JDK 动态代理；`OrderCreateConsumer` 零 DOM JSON 解析 + 快路径直连多行 JDBC `INSERT IGNORE`（冲突/回退仍走 MyBatis 防 L1 缓存错读）；Tomcat `max-keep-alive-requests=-1`；MySQL `1G` BP + `1G` Redo；Redis `--io-threads 2 --io-threads-do-reads yes`。
   - 效果：纯排空由 `28.4k` 提至 `57.1k total / 61.1k steady`，但单队列 Erlang Actor 读写并发仍卡死在 `~20–21k TPS` 且拉高 Confirm 延迟触发恢复误重投。
2. **4 持久化分片队列 + 多连接消费池 + 单次 `SADD` Lua + 零行锁配额调优（V2/V2.1 `11aa749`）**：
   - 引入 4 分片持久化队列 + `CacheMode.CONNECTION` 多连接消费池 + 单次 `SADD==0` Lua。
   - 实证发现 `c12 × 16 桶` 非整除导致 8 个单桶消费者提前耗尽并引发 330–683 次 `SELECT ... FOR UPDATE` 行锁风暴；`c16 × pf400`（25,600 未确认）顶穿 RabbitMQ 614 MiB 水位流控；`512` 发压车道在 40k 下受 Little's Law (`32/2500=12.8ms`) 限制。
   - 收敛统一在线配置：**`c8 × 16 桶`（整除，2 桶/消费者，持续档 0 行锁）+ `b500 × pf150 × rt15` + `hikari=16` + `pub 8×8/8cb` + Tomcat `400` + `1024` 发压车道**。

### 三项严格分离指标最终结果（总表，来源 `experiments/capacity-1229/results/CAPACITY-ROLLUP.json`）

| 指标 | 基线 B0（单队列默认配置） | 最终候选 `11aa749` 最高可靠通过档（连续 3/3 全通） | 对比 B0 提升 | 紧邻首失败档（实证复测，不隐瞒） | 瓶颈定位 |
|---|---|---|---|---|---|
| **A. HTTP 成功受理 QPS**（15s 开环，`disp_p99<=20ms`, `http_p99<=50ms`, `>=99.5%` 窗内受理, `recon=True`） | **18,000 req/s**<br>(`17,999.7/s`, `http_p99=7.27ms`; 24k `disp_p99=420ms` 失败) | **34,000 req/s（3/3 全通，0 行锁）**<br>3× 均值 **`33,995.2 req/s`**；`disp_p99` `0.24 / 7.12 / 3.97ms`（均 `3.78ms`）；`http_p99` `29.46 / 34.42 / 32.73ms`（均 `32.20ms`）；3 轮共 **1,530,000 单** `recon=True` | **+88.9%（1.89×）** | **36,000 req/s** 边缘（2/3 通过，Run 1 `disp_p99=39.96ms`）；**38,000 req/s** 稳定失败（0/3，`disp_p99=35.8–80.7ms`）；**40,000+** 过载（`http_p99=42.2–68.1ms`，尽管最高观测受理 43.99k 且 100% 守恒，不计为通过档） | Redis 2c（180–200%）+ MQ 4c（360–399%）+ App 12c（960–1080%）三端同步触及物理 CPU 上限 |
| **B. 正常开环持续落库 TPS**（30s 持续开环，满足 A 全部门禁且 `db_win>=98% acc`, `catchup<=2.0s`, 无失控积压, `recon=True`） | **18,000 req/s**<br>(`db_win=17,925 TPS`, `catchup=0.0s`; 21k 首失败 `19,810 TPS [94.3%]`) | **28,000 req/s（3/3 全通 + 梯度首跑通过，0 行锁）**<br>3× 均值 `acc=27,997.4/s`、窗口落库 **`27,736.1 TPS`**（99.1%）、中段稳态 **`28,005.9 TPS`**；`disp_p99` `0.27 / 0.54 / 0.18ms`（均 `0.33ms`）；`http_p99` `23.79 / 22.77 / 27.57ms`（均 `24.71ms`）；`catchup` `0.715 / 0.347 / 0.549s`（均 `0.537s`）；`mq_peak=0`；3 轮共 **2,520,000 单** `recon=True` | **+54.7%（1.55×）** | **30,000 req/s（0/3）**：Run 1/3 `disp_p99=27.02 / 22.23ms` 超 20ms，Run 2 `db_win=28,931 (96.4% < 98%)`；**32,000 req/s（0/3）** 进一步恶化（`disp_p99` 最高 70ms，`http_p99` 最高 50.2ms）。高档虽实测 MySQL 可落至 39.7k TPS 但尾延迟不达标，不计为通过档 | 持续 30s 下前端（App+MQ+Redis AOF rewrite 抖动）先于 MySQL 触及尾延迟门禁；MySQL 在 28k 时 CPU 仅 ~60%/600% |
| **C. 纯 MQ 积压排空 TPS**（0 HTTP 入流，已预热 JVM，N=500,000 持久积压，3× 复测） | **28,360 total TPS** / **30,688 steady 10–90% TPS**<br>(N=300k × 2, `c4×b250` 单队列) | **统一 `c8×b500`（3/3 `recon=True`）**：<br>单轮 `106,689 / 111,934 / 103,905 total TPS`（均值 **`107,510 total TPS`**）、稳态 10–90% `120,518 / 119,624 / 116,489 TPS`（均值 **`118,877 TPS`**）<br>**消费扩展 `c16×b1000`（3/3 `recon=True`）**：<br>单轮 `109,575 / 118,036 / 110,341 total TPS`（均值 **`112,651 total TPS`**）、稳态 10–90% `125,909 / 124,346 / 124,455 TPS`（均值 **`124,904 TPS`**） | **3.79×–3.97× total**<br>**3.87×–4.07× steady** | 500k 积压在 4 分片均匀分布（约 131k / 127k / 123k / 119k），3× 共 150 万单 100% 双向对账守恒 | RabbitMQ 4 vCPU 达 **`389%/400%`（97% 满载）** 成为硬上限；MySQL 双 1 仅 `155%/600%`（542–659 次 Binlog Group Commit fsync 落完 50 万单） |

### 归档证据路径（均已推送至 `origin/feat/voucher-callback-capacity-1229` @ `c574154`）
- 复现指南与命令：`experiments/capacity-1229/REPRODUCE.md`
- 压测与校准工具：`experiments/capacity-1229/run_bench.py`、`experiments/capacity-1229/tools/{OpenLoopLoadGen,NullHttpServer,DrainBenchLauncher}.java`
- 可靠性原始日志：`experiments/capacity-1229/reliability/{before_fix_df87f19_race,before_fix_c56cdd8_tombstone,after_fix_7_race,after_opt_8_race,after_v2_9_race,after_v2_72_full,ddl_migration_003_verify}.log`
- 容量原始指标与汇总：`experiments/capacity-1229/results/CAPACITY-ROLLUP.json` 及 159 个原始 `env_manifest.json` / `*_result.json` / `null_cal_1024/*.json`

---

## 尚未验证 / 待独立审查与结项事项
- [ ] **待 Dot 独立审查与验收**（本报告全部为 Leader 自测与实证证据，**绝不冒充独立验收**）：
  - 重点复核：最终代码 `11aa749`（含 `seckill_rollback.lua` 幂等键、4 分片队列与 `RabbitQueueInspector` fail-closed、`OrderTimeoutScanTask`/`LocalMessageService` 秒级截断）、`003` DDL 迁移日志、72/72 连续回归日志，以及三项指标 3× 复测原始 JSON (`CAPACITY-ROLLUP.json`) 与首失败档判定。
- [ ] **待独验关闭后正式集成**：
  - 将审核通过分支正式合入主仓库 `main`（先对齐 `origin/main` `df87f19`，不合并 PR #5）；
  - 仅在独验确认真实有效后决定是否更新 `README.md`（并写明旧卷须先执行 `003` 迁移）；
  - 同步 Notion 状态（如具备授权/可用入口）并安全清理任务工作树 `D:/wyl/voucher-engine-wt-1229`、分支 `feat/voucher-callback-capacity-1229` 与 `/tmp/ve1229-*` 临时文件。
