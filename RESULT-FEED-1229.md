# Voucher callback and capacity validation status

- **Task ID**: `VOUCHER-CAPACITY-1229`
- **Leader**: EE317 Antigravity Desktop Gemini Neon (XHigh) (`dalebao516` Google AI Pro)
- **Protocol**: `v1.3.0` (`sha256:4407e45736efd7c07cc1a2fb7b55aa107bee7624400bf28fd6bc51c2d5fe56b9`)
- **Base `origin/main`**: `df87f19d0e70cd08b14719b851a8f60ac075ce05`
- **Working Branch / Worktree**: `feat/voucher-callback-capacity-1229` (`D:/wyl/voucher-engine-wt-1229`)
- **Final Candidate Application Code SHA (`src/` + `pom.xml` 零漂移)**: `c4aa42f426c824122a8086f03cab577bf5d47601`（Dot 已独审通过 77/77 & 14/14，未见新增生产重大阻断；**未改动生产限流默认配置**）
- **Final Candidate Branch Head SHA（含证据层 fail-closed 加固、独立解析器单测脚本与实跑日志、Owner 主链路口径 3/3 临界复测、B0 多变量归因与独审措辞纠偏）**: `4f2e13700703b505763d47ca58f033e0837d7250`（`git diff c4aa42f..4f2e13700703b505763d47ca58f033e0837d7250 -- src/ pom.xml` 为空）
- **Built Artifact JAR SHA-256**: `2c465f92e92f64f7ebc2e129f117416aa56b56221ac5bb260d2f17640059b1a3`（`target/voucher-engine-1.0.0.jar`）
- **Status**: **已按 Owner 22:59 口径澄清完成主链路口径（仅关限流，其余可靠性全开）fail-closed 临界复测、B0 多变量归因补充与全量本地归档，待 Dot 终审确认关闭后再正式集成 `main`**。未合入、未改 `README.md`、未清工作树。

---

## 一、主链路口径实证（Owner 22:59 明确口径：`c4aa42f`，仅关闭限流 `rate-limit=false`，其余全部可靠性功能开启）

- **配置与红线**：`rate-limit=false`（仅测试口径，不改生产默认 `true`）；`timeout-scan=true`、`reconcile=true`、`pending-recovery=true`、`refund-relay=true`、`cache-refresh=true` 全部开启；固定 32 vCPU（App 12c / MySQL 6c 双 1 / MQ 4c 4 持久化分片 / Redis 2c AOF / LoadGen 8c 1024 lanes），真实 ext4 Docker 卷；使用已加固 fail-closed `run_bench.py`（配套单测脚本 `experiments/capacity-1229/test_run_bench_fail_closed.py` 与实跑日志 `experiments/capacity-1229/reliability/run_bench_fail_closed_parser.log` 10/10 全通，9/9 追踪队列 `durable=true`，每轮落盘终态原始 `/api/queues/%2f` JSON + 排序 HTTP/DB pair TSV + 排序 Redis/DB user TSV + Raw MySQL 导出 TSV）。
- **紧凑结果与原始 `/api/queues/%2f` JSON 入库路径**：`experiments/capacity-1229/results/v2_2_fc_confirm/`、`experiments/capacity-1229/results/v2_2_main_pipeline_fc/` 与 `CAPACITY-ROLLUP.json`。

| 指标 | 主链路口径实测结果（`c4aa42f`，fail-closed 落盘核验） | 紧邻高档 / 首失败档 | 全轮可靠性强门禁 |
|---|---|---|---|
| **A. HTTP 成功受理 QPS**（15s 开环） | **已测最高 3/3 档：`34,000 req/s`**<br>3 轮 fail-closed 全通均值：`acc=33,993.1/s`、`disp_p99=7.89ms`、`http_p99=31.76ms`（`30.95 / 34.33 / 30.01ms`）、`db_catchup=1.662s`、`all_quiet=7.004s`（叠加上一轮同配置 3/3 合计 6/6 全通） | **`36,000`**：单轮边缘通过（`acc=35,985.5/s`, `disp_p99=6.73ms`, `http_p99=35.90ms`，未做 3/3 复测）<br>**`38,000` 首失败档（0/1）**：`http_p99=57.12ms > 50ms` 且 `disp_p99=106.0ms > 20ms` | 全轮 `verified=True`、`pairs_sha256_equal=True`、`users_sha256_equal=True`、`9/9 durable & zero`、`pending=0`（38k 超载仍零丢单零错账） |
| **B. 正常开环持续落库 TPS**（30s 开环） | **已测最高 3/3 档：`28,000 req/s`**<br>3 轮 fail-closed 全通均值：`acc=27,989.1/s`、`disp_p99=1.09ms`、`http_p99=27.13ms`（`26.67 / 22.65 / 32.07ms`）、窗口落库 **`27,574.2 TPS`**（中段稳态 **`27,992.1 TPS`**）、`db_catchup=0.716s`、`all_quiet=6.588s` | **`30,000` 未通过严格门禁（0/1）**：`written_total=899,679 / 900,000`（尾部缺 321 槽致 `lg_valid=False`，虽 `disp_p99=0.50ms`, `http_p99=24.61ms`, `db_win=29,867.6 TPS`, `recon=True`；另早期隔离口径 `30k` 0/3 失败） | 3 轮 28k 合计 252 万单逐单有序 pair 与 Redis/DB 用户集 SHA-256 一致、库存守恒、无锁等待 |
| **C. 纯 MQ 积压排空 TPS**（0 HTTP，N=500,000，统一 `c8×b500`） | **本机 4 核 MQ 接近满载已测最高值**（无严格首失败档）：<br>2 轮 fail-closed 均值 **`109,651.0 total TPS / 117,759.1 steady (10–90%) TPS`**（Run 1 `111,257.0 / 120,648.3`；Run 2 `108,045.0 / 114,869.9`；叠加全功能 `full_drain_c8` 1 轮 `100,776.0 / 111,621.9` 共 3 轮均 >10 万 total / >11.1 万 steady） | 无严格首失败档，4 核 RabbitMQ 达满载（~389%/400%） | 全轮 `verified=True`、`pairs_sha256_equal=True`、`users_sha256_equal=True`、`9/9 durable & zero` |

---

## 二、对照口径：全功能开启同实例单 Redis 限流（`c4aa42f`，保留对照，不再额外寻顶）
- 配置：`rate-limit=true`（**实验阈值**：`user-capacity=5/user-rate=2`、`global-capacity=600000/global-rate=100000`，参数名匹配生产 `@Value`，每请求真实执行 `token_bucket.lua`），其余同主链路口径：
  - **HTTP 15s**：已测最高 3/3 档 **`10,000 req/s`**（均值 `http_p99=23.47ms`；`12k` 2/3、`14k` 1/3、`15k` **0/1**（实测 1 轮，`http_p99=82.81ms`）；fail-closed `full_http_10k` PASS `29.37ms`）。
  - **持续落库 30s**：已测最高 3/3 档 **`10,000 req/s`**（`db_win=9,949.2 TPS`、`http_p99=25.36ms`；`12k` 2/3、`14k` 0/3；fail-closed `full_sust_10k` PASS `9,940.2 TPS`）。
  - **纯 MQ 排空（N=500k × 3）**：统一 `c8×b500` **`104,084.55 total / 112,050 steady`**（fail-closed `full_drain_c8` `100,776.0 / 111,621.9`），扩展 `c16×b1000` **`100,521 total / 125,057 steady`**。
- **控制变量对比结论**：对比主链路口径与全功能限流对照可见，`timeout-scan=true` 与 `reconcile=true` 在活跃期额外开销很小；`34k/28k → 10k` 的明显落差主要与单实例 2 核 Redis 叠加 `token_bucket.lua`（每请求额外 1 RTT + 9 条命令 + 4 次 AOF 写，且依赖墙钟 `redis.call('TIME')`）强相关（不作 100% 绝对因果宣称）。

---

## 三、B0 基线对照与多变量归因（明确发压瓶颈改善证据，严禁将全部收益归于单项）
1. **旧发压器瓶颈改善实证（非服务端 18k 饱和）**：
   - `results/b0_http_c56cdd8/http-burst_2_r24000_result.json` 实证：B0 在旧发压器 **512 lanes（`16×32`）** / `1024m` 堆 / 大 `long[]` 数组 + Tomcat 默认 `max-keep-alive-requests=100` 下，`24k` 实际已受理 **`23,997.87/s`**（36 万全成功、`http_p99=16.74ms`），仅因第 4s 停顿（`per_sec_written[3]=15,025`, `max_in_flight=512`, **`disp_p99=420.0ms`**）触发 `loadgen_valid=False`，故 **B0 `18k → 34k` 的 HTTP 提升不可全部归因于服务端单点改动**。
   - 新版发压器升级至 **1,024 lanes（`16×64`）** + 紧凑 `int[]` 微秒统计数组 + `1536m` 堆 + `CLOCK_MONOTONIC`，`NullHttpServer` 5s 空靶校准实证：`50k` **`disp_p99=0.14ms`**（`http_p99=0.17ms`）、`65k` `acc=64,995.8/s` / **`disp_p99=12.36ms`**（`http_p99=0.54ms`）。
2. **HTTP 连接层与服务端热路径变量**：`server.tomcat.max-keep-alive-requests=-1` + `threads.max=400/min-spare=64/accept-count=1000`；`TraceIdFilter` `ThreadLocalRandom`、`VoucherOrderServiceImpl` `StringBuilder` JSON、`seckill.lua` 单次 `SADD==0`、`PendingOrderTracker` 批量 `1000`、`StripedPublisherConnectionFactory` `LeasedPublisherChannel`（8×8/8cb）+ Redis `--io-threads 2`。
3. **消费端与持久化层真实服务端收益（不受旧 512-lane 限制）**：
   - `results/b0_sustained_565e3c0/sustained_2_r21000_result.json` 实证：B0 持续落库 `21k` 时 `loadgen_valid=True`（`disp_p99=0.11ms, http_p99=3.66ms`），纯因单队列消费与 MySQL 落库滞后致 `sustained_pass=False`（有效通过档 `18k / 17,925 TPS`）；纯 MQ 排空 `28,360 total / 30,688 steady TPS`（N=300k×2）。
   - 经 **4 持久化分片队列** + `ConsumerConnectionPool` + `OrderCreateConsumer` 零 DOM JSON 与多行 JDBC `INSERT IGNORE` 批写（`c8×b500×pf150×rt15`）+ `hikari=16` + MySQL `1G` BP/`1G` Redo（全程双 1）协同优化后，主链路持续落库 3/3 跃升至 **`28k`（`27,574 TPS` 窗口 / `27,992 TPS` 中段）**，纯 MQ 排空跃升至 **`109,651 total / 117,759 steady TPS`**（约 3.8×）。

---

## 四、可靠性与证据层闭环总览（`c4aa42f` + `4f2e13700703b505763d47ca58f033e0837d7250`）
- **可靠性回归与独立复核进展**：
  - Dot 已独审通过 `c4aa42f`：`after_v2_2_77_full.log`（18 类 **77/77 PASS**）、`after_v2_2_failclosed_14.log`（**14/14 PASS**，严格区分 **10A 真实 Broker 缺失队列 `order.create.queue.4`** 与 **10B 确定性注入 HTTP 200 缺 `messages_unacknowledged` 字段**）、`ddl_migration_003_verify.log`（已有 Docker MySQL 卷上线前必须先执行 `spec/migrations/003_tombstone_active_unique_key.sql`）、7 天（604,800s）原子 `orderId` 退库守卫 + HSCAN 批内去重（不称永久幂等）。
  - Dot 已独立完成 `v2_2_full_features.tar.gz` 复核：431/431 文件 SHA 匹配，18 轮有效订单集合/唯一用户/逐桶库存/TPS 独算一致（误差 ≤ 0.01）。
  - Dot 已独立完成 `1303ede` 证据层验收并关闭：`v2_2_fc_confirm.tar.gz` 120/120 文件 SHA、5/5 原始 HTTP/DB pair、Redis/DB 用户集、每桶库存、采样 TPS 与真实 MQ 终态 9/9 durable 及严格整数 0 均独立一致；本提交已补齐独立单测脚本 `experiments/capacity-1229/test_run_bench_fail_closed.py` 及真实运行日志 `experiments/capacity-1229/reliability/run_bench_fail_closed_parser.log`（10/10 PASS，不重跑业务实验）。
- **导出口径与历史证据边界如实说明**：
  - `run_bench.py` MySQL 原始导出 SQL 为 `WHERE voucher_id=... AND status=0 ORDER BY id ASC`（仅导出 `status=0` 有效订单行，未导出非 0 状态行）。
  - 早期 `ve1229-runs.tar.gz` 与 `v2_2_full_features.tar.gz`（旧 18 轮，不重跑）未落盘原始 `/api/queues/%2f` JSON 与排序 Redis 用户集 TSV，旧 Redis 用户集与 MQ 缺项不能离线重算；新增 `v2_2_fc_confirm.tar.gz` 与 `v2_2_main_pipeline_fc.tar.gz` 在已加固 fail-closed 脚本下完整补证，新/旧证据与口径严格分列。
- **本地全量原始归档索引（`D:/wyl/_archive/voucher-capacity-1229-raw-evidence/`，不推公开 Git，均带 `SHA256SUMS`）**：
  1. `v2_2_main_pipeline_fc.tar.gz`（138 文件，`158,857,935` bytes，SHA-256 `ac84d514cc317d5e930f4c92a33f0e3656bc3b85683fce007721b5d1de2521b0`）
  2. `v2_2_fc_confirm.tar.gz`（120 文件，`69,021,041` bytes，SHA-256 `f9e62e06a8076a63f4f13c3bfdbb1d2246d665f8a74cd1fbb0ab03475dd79ca6`）
  3. `v2_2_full_features.tar.gz`（431 文件，`378,417,387` bytes，SHA-256 `44cfa3e74dedd044c0db0c4e7d6553c61f6be18c04f144b2de6683afbdb7812a`）
  4. `ve1229-runs.tar.gz`（Dot 保全，582 文件，`793,996,737` bytes，SHA-256 `034a4b6909ba0ca15d1bfe3c2a7f14d9450471dd43d554cbc0035d0d0871ba57`）

---

## 尚未验证 / 待 Dot 终审关闭后收尾
- [ ] **待 Dot 独立核验 `4f2e13700703b505763d47ca58f033e0837d7250` 与 `v2_2_main_pipeline_fc.tar.gz`**（`test_run_bench_fail_closed.py` + `run_bench_fail_closed_parser.log` 10/10 日志、主链路口径 3/3 临界复测与首失败档、B0 多变量归因及措辞纠偏；自测不冒充独立验收）。
- [ ] **待 Dot 确认关闭门禁后执行正式收尾**：对齐主仓库 `main` 至 `origin/main`（`df87f19`）、正式集成 `feat/voucher-callback-capacity-1229`（不合并 PR #5）、按需更新 `README.md`（主链路口径 + 全功能对照 + B0 多变量归因 + `003` 迁移前置）、同步 Notion（若可用/授权）、安全清理工作树 `D:/wyl/voucher-engine-wt-1229` 与临时目录，并在 PR #5 通知 Dot 关闭监听。
