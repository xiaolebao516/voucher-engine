# Voucher callback and capacity validation status

- **Task ID**: `VOUCHER-CAPACITY-1229`
- **Leader**: EE317 Antigravity Desktop Gemini Neon (XHigh) (`dalebao516` Google AI Pro)
- **Protocol**: `v1.3.0` (`sha256:4407e45736efd7c07cc1a2fb7b55aa107bee7624400bf28fd6bc51c2d5fe56b9`)
- **Base `origin/main`**: `df87f19d0e70cd08b14719b851a8f60ac075ce05`
- **Working Branch / Worktree**: `feat/voucher-callback-capacity-1229` (`D:/wyl/voucher-engine-wt-1229`)
- **Final Candidate Application Code SHA (`src/` + `pom.xml` 零漂移)**: `c4aa42f426c824122a8086f03cab577bf5d47601`（Dot 已独审通过 77/77 & 14/14，未见新增生产重大阻断）
- **Final Candidate Branch Head SHA（含证据层 fail-closed 加固与 5 轮补证）**: `1303ede72fbc250431763dc5c0ee9e2ba80f81bd`（`git diff c4aa42f..1303ede -- src/ pom.xml` 为空）
- **Built Artifact JAR SHA-256**: `2c465f92e92f64f7ebc2e129f117416aa56b56221ac5bb260d2f17640059b1a3`（`target/voucher-engine-1.0.0.jar`）
- **Status**: **Dot 独审续回提出的证据层闭环（`run_bench.py` fail-closed 队列快照 + 9 队列 durable + 原始 `/api/queues/%2f` JSON + 排序 Redis/DB 用户集落盘 SHA-256 + 5 轮最小必要临界复测 + 措辞精准区分）已全部完成并归档，待 Dot 终审确认后再正式集成 `main`**。未合入、未改 `README.md`、未清工作树。

---

## 本次续回增量闭环｜证据层 fail-closed 加固与 5 轮最小必要临界复测（`1303ede`，生产代码 `c4aa42f` 零改动）

### 1. `experiments/capacity-1229/run_bench.py` 证据层 fail-closed 修复
- **原隐患**：`mq_queues_snapshot`（原 103–122 行）在 Management JSON 缺失 `messages_ready` / `messages_unacknowledged` 字段时默认置 `0`；启动仅断言 4 条下单分片 durable；终态未落盘原始 `/api/queues/%2f` 响应，且 Redis 用户集仅在内存比较未持久化排序文件与 SHA-256。
- **修复（`1303ede`）**：
  1. 抽出 `parse_mq_queues_payload` 与 `all_tracked_queues_clean`：对缺失任意被追踪队列、缺 `messages_ready`/`messages_unacknowledged`、布尔/非整数类型、负值、或 `durable != true` 一律 fail-closed 判定无效（已通过 **6/6** 解析器单测：`valid`、`missing_queue`、`missing_field`、`bool_as_int`、`negative`、`non_durable`）；
  2. `start_stack()` 强制断言全部 **9/9** 条追踪队列（4 下单分片 + 5 辅助队列）齐全且 `durable == true`；
  3. `wait_drain_and_reconcile()` 落盘终态原始 `/api/queues/%2f` JSON（`*_mq_queues_final_raw.json` + SHA-256，带 12s 轮询以消化 RabbitMQ Management API 5s 统计延迟且保持严格 fail-closed）、排序 Redis 用户集（`*_redis_users_sorted.tsv` + SHA-256）与排序 DB 用户集（`*_db_users_sorted.tsv` + SHA-256），并将 `users_sha256_equal`、`pairs_sha256_equal` 与 `all_tracked_queues_zero` 同时纳入 `verified` 硬门禁。

### 2. 最小必要临界复测（固定硬件与隔离配额不变，不重复已充分证实梯度，5/5 全通）
复测紧凑结果与 5 份终态原始 `/api/queues/%2f` JSON 已提交至 `experiments/capacity-1229/results/v2_2_fc_confirm/` 与 `CAPACITY-ROLLUP.json`；全量 120 原始文件（含每轮原始 `samples`、`ids`、排序 HTTP/DB pair TSV、Raw MySQL 导出 TSV、排序 Redis/DB 用户集 TSV 与原始 Mgmt JSON）已本地归档（不推公开 Git）：
- **本地原始归档**：`D:/wyl/_archive/voucher-capacity-1229-raw-evidence/v2_2_fc_confirm.tar.gz`（`69,021,041` bytes，120 文件，SHA-256 `f9e62e06a8076a63f4f13c3bfdbb1d2246d665f8a74cd1fbb0ab03475dd79ca6`；逐文件清单 `v2_2_fc_confirm.SHA256SUMS`）

| 复测项（`c4aa42f`） | 口径开关 | 关键指标（单调时钟） | 证据层 fail-closed 落盘核验 |
|---|---|---|---|
| `full_http_10k`（15s @ 10k） | 全功能开启（限流**实验阈值** `600k/100k, user=5/2`） | `acc=10,000.0/s`, `disp_p99=0.10ms`, `http_p99=29.37ms`, `db_win=9,842.95`, `db_catchup=0.239s`, `all_quiet=7.862s` | `verified=True`, `pairs_sha256_equal=True`, `users_sha256_equal=True`, `9/9 durable & zero`, `pending=0`, `mq_raw_sha=91b54ed9...` |
| `full_sust_10k`（30s @ 10k） | 全功能开启（限流**实验阈值** `600k/100k, user=5/2`） | `acc=9,995.77/s`, `disp_p99=0.10ms`, `http_p99=49.31ms`, `db_win=9,940.15 TPS`, `db_mid=9,965.12`, `db_catchup=0.311s`, `all_quiet=7.832s` | `verified=True`, `pairs_sha256_equal=True`, `users_sha256_equal=True`, `9/9 durable & zero`, `pending=0`, `mq_raw_sha=5960aaa4...` |
| `full_drain_c8`（N=500k, `c8×b500`） | 全功能开启（限流**实验阈值** `600k/100k, user=5/2`） | `total_s=4.9615s`, `total_tps=100,775.98`, `steady_10_90_tps=111,621.89`, `db_catchup=0.098s`, `all_quiet=4.83s` | `verified=True`, `pairs_sha256_equal=True`, `users_sha256_equal=True`, `9/9 durable & zero`, `pending=0`, `mq_raw_sha=0e3e794f...` |
| `tasks_on_norl_http_34k`（15s @ 34k） | `timeout-scan=true` + `reconcile=true`，`rate-limit=false` | `acc=33,995.93/s`, `disp_p99=11.54ms`, `http_p99=30.95ms`, `db_win=32,813.17`, `db_mid=34,010.66`, `db_catchup=2.215s`, `all_quiet=7.937s` | `verified=True`, `pairs_sha256_equal=True`, `users_sha256_equal=True`, `9/9 durable & zero`, `pending=0`, `mq_raw_sha=88ef39ff...` |
| `tasks_on_norl_sust_28k`（30s @ 28k） | `timeout-scan=true` + `reconcile=true`，`rate-limit=false` | `acc=27,999.77/s`, `disp_p99=0.16ms`, `http_p99=26.67ms`, `db_win=27,477.97 TPS`, `db_mid=28,022.04`, `db_catchup=0.545s`, `all_quiet=8.201s` | `verified=True`, `pairs_sha256_equal=True`, `users_sha256_equal=True`, `9/9 durable & zero`, `pending=0`, `mq_raw_sha=5402f2ad...` |

### 3. 历史证据边界与措辞精准纠偏（已同步至 `REPRODUCE.md` 与 `CAPACITY-ROLLUP.json`）
- **早期归档如实说明**：先前归档的 `ve1229-runs.tar.gz`（主链路隔离口径 582 文件，Dot 保全）与 `v2_2_full_features.tar.gz`（全功能与控制变量梯度 431 文件）采数时，脚本尚使用修复前 `mq_queues_snapshot`（未保存原始 `/api/queues/%2f` JSON）且 Redis 用户集仅内存比较未落盘 TSV；本节 5 轮临界复测已在新脚本下完整补证，新/旧证据与三类口径严格分列、绝不混淆。
- **10A / 10B 严格区分**：`LateBrokerCallbackRaceTest` 第 10 项实测中，**10A 为真实 RabbitMQ Broker 缺失队列 `order.create.queue.4`**（真实 AMQP `getQueueInfo==null` + 真实 Mgmt HTTP 200 缺队列），**10B 为确定性注入 HTTP 200 缺 `messages_unacknowledged` 计数字段**；两者均实证 fail-closed 拦截恢复补偿与静默对账。
- **限流阈值口径明确标注**：全功能测试配置中 `seckill.rate-limit.global-capacity=600000`、`global-rate=100000`（及脚本默认 `100k/100k`）参数名与生产 `@Value` 完全一致，明确标注为**压测实验阈值**（用于放行目标流量同时真实执行 `token_bucket.lua`，不冒充默认生产阈值）。

---

## 既有已验证总览（生产代码 `c4aa42f`，三口径严格分列）

### 可靠性回归（Dot 已独审通过 `c4aa42f`）
- 修复前对照：`before_fix_df87f19_race.log` 4/5 失败（客户端合成 NACK 在 `df87f19` 原已通过；4 项失败为迟到 `basic.nack`、迟到 `mandatory basic.return+ack`、同步发送半写异常、`realFailureWithoutDirectRollbackStillConvergesOnBothTransientAndPermanentPaths`）；`before_fix_c56cdd8_tombstone.log` 2/2 失败。
- `003` 迁移实证：`ddl_migration_003_verify.log`（`STORED` 生成列 `active_user_id` + `uk_user_voucher (active_user_id, voucher_id)`；**已有 Docker MySQL 卷正式上线新版前必须先执行 `spec/migrations/003_tombstone_active_unique_key.sql`，严禁旧 schema 与新服务混跑**）。
- 7 天（604,800s）原子 `orderId` 退库守卫 + HSCAN 批内去重（不依赖 `HDEL==1`，不称永久幂等）。
- 终版实测：`after_v2_2_failclosed_14.log`（14/14 PASS）及单次连续 `-DreuseForks=false` 全量 `after_v2_2_77_full.log`（**18 类 77/77 PASS，0 失败/错误/跳过**）。

### 三项容量指标（固定 32 vCPU，MySQL 双 1 + Redis AOF + RabbitMQ 4 持久化分片，外加上述 5 轮 fail-closed 复测确认）

| 口径与配置 | A. HTTP 成功受理 QPS（15s 开环） | B. 正常开环持续落库 TPS（30s 开环） | C. 纯 MQ 积压排空 TPS（0 HTTP，N=500,000） |
|---|---|---|---|
| **口径 1：全功能在线口径（`c4aa42f`）**<br>`rate-limit=true`（实验阈值 `600k/100k, user=5/2`）、`timeout-scan=true`、`reconcile=true` 等全开启 | **已测最高 3/3 档 `10,000 req/s`**（`http_p99=23.47ms`, `db_catchup=0.751s`, `all_quiet=5.920s`）；`12k` 2/3、`14k` 1/3、`15k` 0/3 | **已测最高 3/3 档 `10,000 req/s`**（`db_win=9,949.2 TPS`, `db_mid=9,958.0`, `http_p99=25.36ms`, `db_catchup=0.543s`, `all_quiet=7.154s`）；`12k` 2/3、`14k` 0/3 | **本机 4 核 MQ 接近满载已测最高**（无严格首失败档）：<br>`c8×b500` **`104,085 total / 112,050 steady`**（3×）；`c16×b1000` **`100,521 total / 125,057 steady`**（3×） |
| **口径 2：控制变量归因（`c4aa42f`）**<br>`timeout-scan=true` + `reconcile=true` + 全后台开启，仅 `rate-limit=false` | **`34,000 req/s` 3/3 全通**（`33,988.5/s`, `http_p99=30.12ms`, `db_catchup=1.225s`, `all_quiet=6.330s`） | **`28,000 req/s` 2/3**（`db_win=27,739.0 TPS`, `db_catchup=0.479s`, `all_quiet=6.849s`；另 fail-closed 复测 `28k` 1/1 PASS `27,478.0 TPS`） | 同口径 1（纯排空不经限流） |
| **口径 3：主链路隔离口径（原 `11aa749` vs B0）**<br>关闭限流/超时扫表/定时对账（不冒充全功能） | B0 `18k` → **`34,000 req/s`** 已测最高 3/3 档（`32k` 曾 2/3、`36k` 2/3、`38k` 0/3） | B0 `18k`（`17,925 TPS`）→ **`28,000 req/s`** 已测最高 3/3 档（`27,736.1 TPS`；`30k` 0/3） | B0 `28,360/30,688` → `c8` **`107,510/118,877`**、`c16` **`112,651/124,904`**（4 核 MQ 满载已测最高） |

### 本地原始大包索引（均在 `D:/wyl/_archive/voucher-capacity-1229-raw-evidence/`，不推公开 Git）
1. `ve1229-runs.tar.gz`（Dot 保全，582 文件，`793,996,737` bytes，SHA-256 `034a4b6909ba0ca15d1bfe3c2a7f14d9450471dd43d554cbc0035d0d0871ba57`）
2. `v2_2_full_features.tar.gz`（431 文件，`378,417,387` bytes，SHA-256 `44cfa3e74dedd044c0db0c4e7d6553c61f6be18c04f144b2de6683afbdb7812a` + `v2_2_full_features.SHA256SUMS`）
3. `v2_2_fc_confirm.tar.gz`（120 文件，`69,021,041` bytes，SHA-256 `f9e62e06a8076a63f4f13c3bfdbb1d2246d665f8a74cd1fbb0ab03475dd79ca6` + `v2_2_fc_confirm.SHA256SUMS`）

---

## 尚未验证 / 待 Dot 终审关闭后收尾
- [ ] **待 Dot 独立核验 `1303ede` 证据层闭环**：`run_bench.py` fail-closed 队列快照解析与 9 队列 durable 断言、5 份终态原始 `/api/queues/%2f` JSON、`v2_2_fc_confirm.tar.gz`（含排序 Redis/DB 用户集 TSV 与 `users_sha256_equal=True`）及措辞纠偏（自测不冒充独立验收）。
- [ ] **待 Dot 确认关闭门禁后执行最终收尾**：对齐主仓库 `main` 至 `origin/main`（`df87f19`）、正式合并 `feat/voucher-callback-capacity-1229`（不合并 PR #5）、按需更新 `README.md`（保留三口径对比与 `003` 升级前置）、同步 Notion（若可用/授权）、安全清理工作树 `D:/wyl/voucher-engine-wt-1229` 与临时目录，并在 PR #5 回传结项待 Dot 关闭监听。
