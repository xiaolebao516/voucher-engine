# Voucher callback and capacity validation status

- **Task ID**: `VOUCHER-CAPACITY-1229`
- **Leader**: EE317 Antigravity Desktop Gemini Neon (XHigh) (`dalebao516` Google AI Pro)
- **Protocol**: `v1.3.0` (`sha256:4407e45736efd7c07cc1a2fb7b55aa107bee7624400bf28fd6bc51c2d5fe56b9`)
- **Base `origin/main`**: `df87f19d0e70cd08b14719b851a8f60ac075ce05`
- **Working Branch / Worktree**: `feat/voucher-callback-capacity-1229` (`D:/wyl/voucher-engine-wt-1229`)
- **Final Candidate Application Code SHA (`src/` + `pom.xml` 零漂移)**: `c4aa42f426c824122a8086f03cab577bf5d47601`
- **Final Candidate Branch Head SHA（含全功能复测 JSON 证据与纠偏文档）**: `3e98deb7ee45d5a58f4126bf760cca757b89bb12`（`git diff c4aa42f..HEAD -- src/ pom.xml` 为空）
- **Built Artifact JAR SHA-256**: `2c465f92e92f64f7ebc2e129f117416aa56b56221ac5bb260d2f17640059b1a3`（`target/voucher-engine-1.0.0.jar`）
- **Status**: **针对 Dot M2 独审三项意见已全部定点关闭，待 Dot 终审确认后再行正式集成 `main`**。未合入、未改 `README.md`、未清工作树。

---

## 对 Dot M2 独立审查三项意见的逐条定点闭环（固定 SHA `c4aa42f`）

### 闭环 1｜`RabbitQueueInspector` 缺队列 / 缺字段严格 fail-closed（已修并实证通过）
- **原问题**：`RabbitQueueInspector.java:129,169–181,191–195` 在 AMQP `getQueueInfo(q)==null` 时记 `0` 且保留 `amqpOk=true`；Management HTTP 200 响应缺少任意被追踪队列或缺 `messages_ready` / `messages_unacknowledged` 数值字段时仍默认 `0` 并置 `mgmtOk=true`。
- **修复（`c4aa42f`）**：
  - AMQP 巡检中 `info == null` 强制置 `amqpOk = false`、`errorReason = "amqp_queue_missing:" + q` 并保守记非 0 (`1`)；
  - Management HTTP 200 解析强制要求 `messages_ready` 与 `messages_unacknowledged` 均存在且为 `Number` 类型（否则置 `mgmtOk = false`, `mgmt_fields_missing:<q>`），并校验全部被追踪队列（4 分片 + 5 辅助 = 9 条）齐全（缺任意队列则置 `mgmtOk = false`, `mgmt_queue_missing:<q>`）。
- **实证与回归**：
  - 新增单元测试 `src/test/java/com/engine/voucher/service/RabbitQueueInspectorFailClosedTest.java`（4/4）：覆盖 AMQP `null`、HTTP 200 缺分片队列、HTTP 200 缺 `messages_unacknowledged` 与 `messages_ready=null`、以及全 9 队列正常归零。
  - 新增真实 Broker 集成测试 `LateBrokerCallbackRaceTest` 第 10 项（`missingTrackedQueueOrCounterFieldMustBlockCompensationAndReconciliation`）：①将追踪分片扩至 5 让真实 RabbitMQ 缺失 `order.create.queue.4`（真实 AMQP `null` + 真实 Mgmt HTTP 200 缺队列），②注入 HTTP 200 缺 `messages_unacknowledged` 字段，均实证 `SeckillPendingRecoveryTask` 拒绝补偿退库（`compensated=0, deferred=1`）且 `SeckillReconciliationTask` 拒绝静默对账（`executed=false`, `mq_amqp_unverifiable` / `mq_unacked_unverifiable`）。
  - 原始日志：`experiments/capacity-1229/reliability/after_v2_2_failclosed_14.log`（14/14 PASS）及单次连续 `-DreuseForks=false` 全量回归 `experiments/capacity-1229/reliability/after_v2_2_77_full.log`（**18 类 77/77 PASS，Failures=0, Errors=0, Skipped=0**）。

### 闭环 2｜全功能在线口径实测（`rate-limit=true`、`timeout-scan=true`、`reconcile=true` 全开）+ 控制变量归因
- **宿主机资源复核**：每轮重型实验前现查 Windows 可用内存 `9.29 GiB / 31.79 GiB`、WSL 可用内存 `15 GiB / 23 GiB`，无关容器 `comfy-wan22-i2v-comfyui-1` 全程空闲 `0.08–0.12%` 未触动。
- **压测脚本升级（`run_bench.py` @ `c4aa42f`）**：
  - 默认全部开启：`rate-limit=true`（用户桶 `5/2`，全局桶参数化放开执行完整 Redis Lua）、`timeout-scan=true`、`reconcile=true`、`pending-recovery=true`、`refund-relay=true`、`cache-refresh=true`，全量开关写入 `env_manifest.json`；
  - 落盘双方有序 `(orderId, userId)` TSV（`*_http_pairs_sorted.tsv`）与原始 MySQL 导出（`*_db_rows_raw.tsv` / `*_db_pairs_sorted.tsv` / `*_db_buckets_raw.tsv`），并在 `reconciliation` 显式校验 `http_pairs_sorted_sha256 == db_pairs_sorted_sha256`（`pairs_sha256_equal=True`）；
  - 显式分离 `post_window_db_catchup_sec`（MySQL 落库追齐耗时）与 `post_window_all_quiet_sec`（含 pending=0 与 RabbitMQ Management API 5s 统计归零的全尾收敛耗时）。
- **三口径严格分离实证汇总（固定硬件 32 vCPU，全双 1 + AOF + 4 持久化分片，来源 `experiments/capacity-1229/results/CAPACITY-ROLLUP.json`）**：

| 口径与配置 | A. HTTP 成功受理 QPS（15s 开环） | B. 正常开环持续落库 TPS（30s 开环） | C. 纯 MQ 积压排空 TPS（0 HTTP，N=500,000 × 3） | 原始 DB 导出 SHA-256 核验 |
|---|---|---|---|---|
| **口径 1：全功能在线口径（`c4aa42f`）**<br>`rate-limit=true (600k/100k, user 5/2)` + `timeout-scan=true` + `reconcile=true` + 全后台任务开启 | **已测最高 3/3 档：`10,000 req/s`**（均值 `10,000.0/s`, `disp_p99=0.10ms`, `http_p99=23.47ms`, `db_catchup=0.751s`, `all_quiet=5.920s`）；**`12k` 边缘 2/3**（`http_p99` 38.2–69.7ms）；**`14k` 1/3**；**`15k` 0/3**（`82.8ms`） | **已测最高 3/3 档：`10,000 req/s`**（`db_win` 均 **`9,949.2 TPS`**, `db_mid=9,958.0`, `http_p99=25.36ms`, `db_catchup=0.543s`, `all_quiet=7.154s`）；**`12k` 边缘 2/3**（Run 3 `http_p99=55.59ms`）；**`14k` 首稳定失败 0/3**（`73.3–88.0ms`） | **本机 4 核 MQ 接近满载下已测最高值**（无严格首失败档）：<br>统一 `c8×b500`：**`104,085 total / 112,050 steady TPS`**（3×）<br>扩展 `c16×b1000`：**`100,521 total / 125,057 steady TPS`**（3×） | **全部轮次 `pairs_sha256_equal=True, recon=True`** |
| **口径 2：控制变量归因（`c4aa42f`）**<br>`timeout-scan=true` + `reconcile=true` + 全后台任务开启，仅关闭同实例 `rate-limit=false`（模拟网关/独立限流 Redis） | **`34,000 req/s` 3/3 全通**（均值 `33,988.5/s`, `disp_p99=9.13ms`, `http_p99=30.12ms`, `db_catchup=1.225s`, `all_quiet=6.330s`） | **`28,000 req/s` 2/3 通过**（`db_win` 均 `27,739.0 TPS`, `db_catchup=0.479s`, `all_quiet=6.849s`, Run 2 `disp_p99=40.1ms`） | 与口径 1 相同（纯排空不走限流） | **全部轮次 `pairs_sha256_equal=True, recon=True`** |
| **口径 3：主链路隔离口径（原 `11aa749` 实测）**<br>关闭限流/超时扫表/定时对账（保留双 1/AOF/可靠确认/Pending/外置逐单对账；不冒充全功能口径） | 已测最高 3/3 档 **`34,000 req/s`**（均值 `33,995.2/s`, `http_p99=32.20ms`；注：`32k` 首轮冷起曾 2/3、`36k` 2/3、`38k` 0/3） | 已测最高 3/3 档 **`28,000 req/s`**（均值 `27,736.1 TPS`, `db_catchup=0.537s`；`30k` 0/3 首失败） | 本机 4 核 MQ 接近满载已测最高：`c8` **`107,510 total / 118,877 steady`**、`c16` **`112,651 total / 124,904 steady`**（3×） | 原始 582 文件已由 Dot 归档核验（`ve1229-runs.tar.gz`） |

- **控制变量定量结论**：
  1. `timeout-scan=true` 与 `reconcile=true` 在活跃期几乎零额外开销，**必须始终开启**，不应在压测中隐藏关闭；
  2. `34k/28k → 10k` 的落差 100% 源自同实例 2 核 Redis 叠加 `token_bucket.lua`（每请求额外 1 RTT + 9 条 Redis 命令 + 4 次 AOF 写入 + 高频短 TTL 过期扫描，在 15k 即打满 Redis 单线程）；此外在 40s 纯排空预装中实测发现 `token_bucket.lua` 依赖墙钟 `redis.call('TIME')`，遇 WSL2 墙钟 14s 回跳时 `math.max(now, lastTime)` 会冻结全局桶补充（已如实记录，线上高并发应采用网关/独立限流层与单调时钟）。

### 闭环 3｜报告措辞纠偏与原始大包本地归档（不推公开 Git）
1. **已纠正 `before_fix_df87f19_race.log` 4/5 失败描述**：客户端合成 NACK 在 `df87f19` 原本已通过（已保留 `SECKILL_MQ_AMBIGUOUS`）；4 项失败实为迟到 `basic.nack`、迟到 `mandatory basic.return+ack`、同步发送半写异常、以及 `realFailureWithoutDirectRollbackStillConvergesOnBothTransientAndPermanentPaths`（同步失败直接回滚 Redis）。
2. **已严格限定 `seckill:rollback:{orderId}` 措辞**：准确表述为 **7 天（604,800s）原子 `orderId` 退库守卫 + HSCAN 批内去重**，绝不称永久幂等。
3. **已严格限定各容量档措辞**：34k/28k（主链路隔离）与 10k（全功能单 Redis）均称「已测最高 3/3 档」并完整列出边缘 2/3 与首失败 0/3 档；纯排空明确称「本机 4 核 MQ 接近满载（389%/400%）下已测最高值」，不宣称存在严格首失败档。
4. **本地原始数据保全（不推公开 Git）**：
   - Dot 已保全原 V2.1 隔离口径 582 文件：`D:/wyl/_archive/voucher-capacity-1229-raw-evidence/ve1229-runs.tar.gz`（793,996,737 bytes，SHA-256 `034a4b6909ba0ca15d1bfe3c2a7f14d9450471dd43d554cbc0035d0d0871ba57`）
   - 本轮新增 V2.2 全功能与控制变量 431 文件（含全部 Raw MySQL 导出 TSV 与双方有序 pair TSV）：`D:/wyl/_archive/voucher-capacity-1229-raw-evidence/v2_2_full_features.tar.gz`（378,417,387 bytes，SHA-256 `44cfa3e74dedd044c0db0c4e7d6553c61f6be18c04f144b2de6683afbdb7812a`），逐文件清单 `v2_2_full_features.SHA256SUMS`。
5. **线上升级前置**：已有 Docker MySQL 卷正式上线新版前必须先执行 `spec/migrations/003_tombstone_active_unique_key.sql`（严禁旧 schema/新服务混跑）。

---

## 尚未验证 / 待 Dot 终审与收尾
- [ ] **待 Dot 独立终审关闭以上三项**：核验 `c4aa42f`（`RabbitQueueInspector` fail-closed + 77/77 全量日志）、新原始归档 `v2_2_full_features.tar.gz`（含 Raw DB 导出与 `pairs_sha256_equal=True`）及三口径并列结论（自测不冒充独立验收）。
- [ ] **待 Dot 确认关闭后执行正式收尾**：合并至主仓库 `main`（先对齐 `origin/main` `df87f19`，不合并 PR #5）、按需更新 `README.md`（严格三口径与 `003` 升级说明）、同步 Notion（若可用/授权）并安全清理任务工作树 `D:/wyl/voucher-engine-wt-1229`、分支 `feat/voucher-callback-capacity-1229` 与 `/tmp/ve1229-*`。
