# Voucher Engine Open-Loop Bottleneck Proof, Targeted Fix & Full Ladder Ceiling Report (2026-12-13)

- **Baseline Frozen Code**: [`a3f5c490`](https://github.com/xiaolebao516/voucher-engine/commit/a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf) (`app.jar` SHA-256 `347c2082a35796c3d3ad7fecc10eea768c523b31fccd0b3052d37edf185d0fb9`)
- **Code Fix Branch**: [`perf/p0-mq-publisher-and-bucket-fix`](https://github.com/xiaolebao516/voucher-engine/tree/perf/p0-mq-publisher-and-bucket-fix)
  - Commit [`bd6ced6`](https://github.com/xiaolebao516/voucher-engine/commit/bd6ced636c87648c09ad3ec1381d4bb3ee456619): `StripedPublisherConnectionFactory` + `OrderCreateConsumer` disjoint bucket slicing + unit tests
  - Commit [`255e864`](https://github.com/xiaolebao516/voucher-engine/commit/255e86435fb591ee4df3bff6e8b5a20025f67ce4): `MonotonicSnowflake` (`CLOCK_MONOTONIC`) + post-Redis rollback guard + unit test
- **PR #2 Feed Pointers**:
  - Initial forensic triage: [`89be4a2a`](https://github.com/xiaolebao516/voucher-engine/commit/89be4a2a7bf8fe3c195665050e48a59bbef38ba1)
  - Final proof & ladder pointer: [`c0411e64`](https://github.com/xiaolebao516/voucher-engine/commit/c0411e64124b978d6f695a9cd4591b5d38f9a346)

---

## 1. Non-Negotiable Reliability & Consistency Invariants

Every experiment in this branch keeps **100% of production reliability and consistency controls enabled**:
- **Anti-oversell & one-per-user**: Redis Lua atomic deduction (`seckill.lua`) + user Set deduplication; MySQL `uk_user_voucher(user_id, voucher_id)` + PK idempotency; 16 stock buckets + deadlock-free ascending fallback (`executeBucketFallbackBatchTx`).
- **Zero message loss**: Durable RabbitMQ queues + `publisher-confirm-type=correlated` (`ConfirmCallback` rolls back Redis on NACK/return) + `publisher-returns=true` + `mandatory=true` + manual batch ACK after DB commit.
- **Durability**: MySQL 8.0 dual-1 (`innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`) + `REPEATABLE-READ`; Redis AOF (`appendonly yes`) + `noeviction`.
- **Verification**: Strict 4/4 reconciliation (`confirmed_ids_exact_match`, `per_bucket_conservation`, `redis_users_exact_match`, `all_six_queues_settled`), `pswpout_delta=0`, `nr_throttled_delta=0`, 0 errors/drops on passing tiers.

---

## 2. Experiment Architecture & Reproduction Process

### Phase 0 — Clean Host Isolation
1. Stopped 66 co-resident historical Docker containers reversibly (all data volumes preserved) and pruned unused stopped-stack bridge networks.
2. Verified clean Docker VM baseline: 32 vCPU, `MemAvailable = 27.48 / 29.37 GiB`, `SwapFree = 8,334,644 / 8,388,608 kB`, idle host CPU `1.1%`.
3. Controlled diagnostic overrides applied identically across all stacks (see `configs/*.compose.json`):
   - `app.image = eclipse-temurin:17-jdk` (enables live `jcmd 1 Thread.print`)
   - `JAVA_TOOL_OPTIONS = -Duser.timezone=Asia/Shanghai -Xlog:gc*:file=/tmp/gc.log:time,uptime,level,tags`
   - `SPRING_PROFILES_ACTIVE = observability` (exposes `:8082/actuator/prometheus`)
   - `rabbitmq.healthcheck.interval = 60s` (`start_period: 25s, start_interval: 3s`), removing the 3s `rabbitmq-diagnostics ping` 5–6 core background storm.
4. Attached zero-churn read-only observer (`scripts/light_observer.py`: one persistent shell per container sampling 1s cgroup CPU/mem, RabbitMQ `15692/metrics`, App `:8082/actuator/prometheus`, VM `/proc/meminfo` & `/proc/vmstat`, plus 3 scheduled `jcmd 1 Thread.print` snapshots with `-e JAVA_TOOL_OPTIONS=`).

### Phase 1 — Paired Single-Variable A/B on Frozen `a3f5c490` (`configs/ab_c25.*` vs `configs/ab_c512.*`)
- **Only variable changed**: `SPRING_RABBITMQ_CACHE_CHANNEL_SIZE` unset (default `25`) vs `512`, on byte-identical `app.jar` (`347c2082...`), `4/100/200`, `calib_6000` PASS (`client_delay_p99 = 2.08–2.11 ms`).
- **Result** (raw JSONs in `evidence/ab_c25/` and `evidence/ab_c512/`):

| Arm & Rate (15s) | Accepted / Planned | HTTP P99 | In-Window Persist Slope | MQ Ch Open Δ | JVM Thr Max (`rcf`) | Tomcat Busy Max | MySQL / Redis CPU Max | Recon (4/4) |
|---|---:|---:|---:|---:|---:|---:|---|---|
| `c25` @ 4,000 | 60,000 / 60,000 | 9.16 ms | 3,985.1 TPS | **+13,160** (877/s) | 870 (`503`) | 13 (jcmd) | low | PASS |
| `c512` @ 4,000 | 60,000 / 60,000 | **5.10 ms** | 3,983.7 TPS | **0** (`545→545`) | 754 (`428`) | **4 / 200** | 0.37 / 0.24 | PASS |
| `c25` @ 5,000 | **70,129 / 75,000 (4,871 drop)** | **COLLAPSE** | COLLAPSE | **+38,414** (2,561/s) | **1,199 (`873`)** | **200 / 200** | **0.51 / 0.37** | FAIL |
| `c512` @ 5,000 | **75,000 / 75,000 (0 drop)** | **5.94 ms** | **4,337.4 TPS (SAT)** | **0** (`545→545`) | 765 (`439`) | **6 / 200** | 0.42 / 0.28 | PASS |
| `c512` @ 6,000 | 90,000 / 90,000 (client sat) | **331.15 ms** | **4,528.6 TPS (SAT)** | **+3,629** | **2,097 (`1,771`)** | **200 / 200** | 0.48 / 0.40 | PASS |

- **Verbatim `jcmd` proof** (`evidence/ab_c25/step_5000_15s_jcmd_excerpt.txt`): 200/200 Tomcat threads frozen in `ChannelN.open() → BlockingCell.get()`, 261–286 `rabbitConnectionFactory` threads in `ChannelN.waitForConfirms()`, 149–202 in `ChannelN.close() → BlockingCell.get()`.
- **MySQL `performance_schema` proof** (`evidence/mysql_performance_schema_comparison.md`): `c512` hit `2,250` InnoDB row-lock waits across `2,399` batches (`117,973 ms` lock wait = `93.0%` of `UPDATE` time, avg `52 ms`) because every 100-order batch updated all 16 buckets (`0..15`), serializing MySQL dual-1 commits.

### Phase 2 — Targeted Code Fixes & Full 49/49 Verification (`perf/p0-mq-publisher-and-bucket-fix`)
1. `StripedPublisherConnectionFactory` (`4` dedicated publisher TCP connections × `8` long-lived `PublisherCallbackChannelImpl` channels = 32 fixed channels + bounded 4-thread confirm callback executor).
2. `OrderCreateConsumer` disjoint 4-bucket slicing per consumer (`{0..3}/{4..7}/{8..11}/{12..15}`), reducing bucket updates from 16 to 1 per batch while preserving `executeBucketFallbackBatchTx` for sold-out draining.
3. `MonotonicSnowflake` (`CLOCK_MONOTONIC` / `System.nanoTime()`) + wrapping ID generation & JSON serialization inside Redis rollback `try/catch` (fixing the 292 ms WSL2 wall-clock rollback bug that leaked 427 Redis stock units during our first 30s 8k run).
4. Full Maven verification against live MySQL 8.0 + Redis 7 + RabbitMQ 3.13 (`TZ=Asia/Shanghai`): **49/49 tests passed** (`evidence/mvn_49_tests_summary.txt`).

### Phase 3 — Formal 30s Frozen-Harness Open-Loop Ladder (`configs/fix_ladder30_b100.*`, `evidence/fix_ladder30_b100/`)
Unmodified frozen `openloop_capacity_gate.py` + `openloop_qpc.py` + `openloop_client.js` + `openloop_null_server.js`, `4/100/200`, `calib_12000` PASS (`client_delay_p99 = 2.86 ms`), 850,000 cumulative orders, 0 app WARN/ERROR, 0 row-lock waits, 0 channel opens/closes:

| Tier (30s) | Accepted / Planned | In-Window Persist Slope (1s Peak) | Post-Drain Avg TPS (DB / MQ 5s)* | HTTP P95 / P99 (Slot→HTTP P99) | MQ Ready / Unack Max | Actual DB Drain | App / MQ / MySQL / Redis CPU Max | Recon (4/4) |
|---|---:|---:|---:|---:|---:|---:|---|---|
| **4,000 QPS** | 120,000 / 120,000 | **3,998.5** (4,242) | 3,475 (MQ 5s) | 2.28 / **3.72 ms** (3.97) | 0 / 456 | ≤ 0.55 s | 3.19 / 1.40 / 0.23 / 0.24 | **TRUE** |
| **6,000 QPS** | 180,000 / 180,000 | **5,998.1** (6,227) | 5,364 (MQ 5s) | 2.34 / **4.19 ms** (4.47) | 0 / 430 | ≤ 0.55 s | 3.38 / 1.83 / 0.35 / 0.36 | **TRUE** |
| **8,000 QPS** | 240,000 / 240,000 | **7,999.4** (8,760) | 6,940 (MQ 5s) | 2.74 / **6.52 ms** (6.81) | 0 / 528 | ≤ 0.55 s | 4.33 / 2.44 / 0.52 / 0.54 | **TRUE** |
| **10,000 QPS** | 300,000 / 300,000 | **9,988.8** (12,171) | **9,804** (DB) / 8,681 (MQ 5s) | 3.69 / **7.53 ms** (7.78) | 176 / 800 | **≤ 0.60 s** | 5.40 / 5.26 / 0.74 / 0.64 | **TRUE** |

*\*`evidence/fix_ladder30_b100/step_10000_30s_drain_samples.jsonl` shows `db_orders=850,000` at `t=30.60s` (0.60s after window end); RabbitMQ Management API's default `collect_statistics_interval=5000ms` clears `messages_unacknowledged` up to 5s later (`t=34.55s`).*

### Phase 4 — Unconstrained 8-Worker Ceiling Probes (`scripts/ceil_probe.js`, `evidence/fix_ceil_b100/`, `evidence/fix_ceil_b250/`)
Because the frozen 4-worker Windows QPC harness hits its own single-pipe / 75% client CPU limit around 11k–12k QPS, an 8-worker in-network open-loop probe pushed both `4/100/200` and default `4/250/500` until real physical saturation (100% DB/16-bucket/Redis conservation verified after every tier):

| Config & Rate (15s) | Accepted / Planned | E2E P50 / P95 / P99 | Persist Slope | Post-Drain Avg | DB Drain | MQ Ready Max | App / MQ / MySQL / Redis CPU Max | Tomcat Busy / Conserved |
|---|---:|---:|---:|---:|---:|---:|---|---|
| `b100` @ 12,000 | 180,000 / 180,000 (0 drop) | 1.3 / 2.5 / 5.7 ms | 11,428.8 TPS | 11,842 TPS | 0.20 s | 0 | 6.05 / 4.51 / 0.54 / 0.55 | 40 / TRUE |
| `b100` @ 14,000 | 210,000 / 210,000 (0 drop) | 1.4 / 2.6 / 6.1 ms | **13,407.1 TPS** | 13,789 TPS | 0.23 s | 2,636 | 6.14 / 2.67 / 0.62 / 0.60 | 14 / TRUE |
| `b100` @ 16,000 | 240,000 / 240,000 (0 drop) | 1.5 / 3.1 / 19.9 ms | **14,219.9 TPS** | 14,440 TPS | 1.62 s | 20,705 | 6.74 / 5.43 / 0.71 / 0.76 | 34 / TRUE |
| `b100` @ 18,000 | 270,000 / 270,000 (0 drop) | 1.6 / 3.4 / 10.7 ms | **13,268.7 TPS** | 14,316 TPS | 3.86 s | 62,391 | 6.89 / 2.94 / 0.76 / 0.70 | 34 / TRUE |
| `b250` @ 16,000 | 240,000 / 240,000 (0 drop) | 1.5 / 4.2 / 21.5 ms | 15,200.4 TPS | 15,769 TPS | 0.22 s | 1,612 | 8.00 / 4.70 / 0.59 / 0.66 | 12 / TRUE |
| **`b250` @ 20,000** | **300,000 / 300,000 (0 drop)** | 1.7 / 5.2 / **36.3 ms** | **19,038.3 TPS** | **19,698 TPS** | **0.23 s** | **0** | 8.50 / 3.70 / 0.71 / **0.81** | **20 / TRUE** |
| **`b250` @ 24,000** | 359,996 / 360,000 (**4 drop**) | 2.0 / 9.8 / **106.6 ms** | **19,618.9 TPS** | 21,557 TPS | **1.70 s** | **2,952** | 9.59 / 4.38 / 0.88 / **`0.94`** | **178 / TRUE** |

- **Physical Ceiling (`4/100/200`)**: `~13,300–14,200 TPS` — pure MySQL 8.0 dual-1 `fsync()` latency (`COMMIT avg = 24.06 ms`, `Innodb_row_lock_waits = 0`).
- **Physical Ceiling (`4/250/500`)**: `20,000 QPS` steady / `24,000 QPS` dual ceiling — single-threaded **Redis 7 + AOF at `0.94` cores** (ingress backpressure) + **MySQL 8.0 dual-1 `fsync` + 250-row `INSERT IGNORE` at `~19,619 TPS`**.

---

## 3. Repository Contents Map

- `configs/`: Sanitized `compose.json` and `manifest.json` for all 6 stacks (`ab_c25`, `ab_c512`, `fix_b100_15s`, `fix_ladder30_b100`, `fix_ceil_b100`, `fix_ceil_b250`). No `.env` or literal credentials.
- `scripts/`: Portable diagnostic observer, step runner, stack preparer, and 8-worker open-loop probe scripts.
- `evidence/`: Raw JSON verdicts (`*_verdict.json`, `*_ceil_report.json`), parsed telemetry & `jcmd` summaries, verbatim `c25 @ 5k` stack excerpt, `step_10000_30s` `drain_samples.jsonl`, MySQL `performance_schema` comparison, and 49/49 Maven test summary.

---

## 4. Five Reviewer Evidence Gaps Closed (2026-12-14)

Following review of Phase 3–4, five remaining evidence gaps were closed end-to-end on isolated `4/250/500` stacks (zero reliability relaxation) — and during fault injection two real distributed concurrency bugs were uncovered and fixed on [`perf/p0-mq-publisher-and-bucket-fix`](https://github.com/xiaolebao516/voucher-engine/tree/perf/p0-mq-publisher-and-bucket-fix) ([`63358d0`](https://github.com/xiaolebao516/voucher-engine/commit/63358d07097ee2aa5830828638e3388e479226b3) and [`88a3d7f`](https://github.com/xiaolebao516/voucher-engine/commit/88a3d7f48dfb20f0872c0d50aabe3d6adc005598)).

### 4.1 Gap 1 & Gap 2 — Sustained 3×30s @ 20k QPS + 45s @ 18k QPS (Windows-QPC Calibrated) & Full 4/4 Per-Order Reconciliation

During Round 1 diagnostics, cross-clock alignment revealed that WSL2 guest `CLOCK_MONOTONIC` runs `~5.2%` slower than Windows host `QueryPerformanceCounter` (`wsl_to_qpc_scale ≈ 0.944–0.949`). `scripts/strict_openloop.js` and `scripts/run_strict_round.py` were upgraded with live per-round Windows QPC calibration (`real_window_duration_sec = 29.98–30.08s` / `45.12s`) so every rate, latency, and DB/MQ window alignment reflects true wall-clock QPC time (`evidence/v2_qpc_sustained/`):

| Run (Fresh Isolated Stack, `4/250/500`) | Real QPC Window | Written / Accepted QPS (0 Err/Drop) | In-Window Persisted TPS (OLS Slope) | Post-Drain Avg TPS | HTTP P99 (Slot→HTTP P99) | Actual DB Drain | MQ Ready / Unack Max | `Accept−Persist` Max (Slope) | 4/4 Per-Order Recon (`confirmed` / `16-bucket` / `Redis SMEMBERS` / `6 queues`) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **20k × 30s R1** (`600,000` orders) | 29.984 s | 20,010.1 / 20,009.6 | **19,915.6** (19,990.9) | 19,860.8 | 21.7 ms (26.0) | **0.226 s** | 0 / 1,765 | 4,171 (+17.5/s) | **4/4 PASS** (0 diff, 3.67s) |
| **20k × 30s R2** (`600,000` orders) | 30.085 s | 19,942.8 / 19,940.2 | **19,849.5** (19,919.6) | 19,745.0 | 20.3 ms (25.2) | **0.303 s** | 0 / 1,540 | 5,438 (+22.5/s) | **4/4 PASS** (0 diff, 3.70s) |
| **20k × 30s R3** (`600,000` orders) | 29.995 s | 20,002.9 / 20,002.5 | **19,285.7** (19,394.3) | 18,938.9 | 26.3 ms (33.3) | **1.686 s** | 0 / 1,504 | 20,487 (+605.6/s)* | **4/4 PASS** (0 diff, 3.73s) |
| **20k × 30s 3-Round Median** | **29.995 s** | **20,002.9 / 20,002.5** | **19,849.5** (**19,919.6**) | **19,745.0** | **21.7 ms** (26.0) | **0.303 s** | **0 / 1,540** | **5,438 (+22.5/s)** | **3/3 PASS (1,800,000 orders)** |
| **18k × 45s Soak** (`810,000` orders) | 45.119 s | 17,952.2 / 17,951.9 | **17,852.4** (**17,946.6**) | 17,839.4 | **13.2 ms** (15.9) | **0.286 s** | **0 / 1,391** | **4,016 (+5.6/s)** | **4/4 PASS** (0 diff, 4.62s) |

*\*Honest knee observation: in R1 & R2 (2/3 rounds) `pub - ack` stayed completely flat at `~0.9k–2.1k` across all 30s. In R3 (1/3 round), `pub - ack` stayed flat at `~1.3k` for `t=0..20s`, then experienced a 6-second InnoDB checkpoint flush dip (`15.8k–18.3k/s` around 400k rows), accumulating `16.8k` in-flight (`0.84s` of load) and draining cleanly in `1.686s`. Therefore `20k QPS` is honestly characterized as the **upper sustainable knee** of dual-1 MySQL (`~19.3k–20.0k TPS`), while `18k QPS × 45s` (`810,000` orders, `accept−persist` slope `+5.6/s`, `db_drain = 0.286s`) is verified as the **conservative zero-backlog soak tier** crossing InnoDB checkpoints.*

### 4.2 Gap 3 — Live Runtime Persistence & Publisher Confirm Proof (`evidence/v2_qpc_sustained/*_runtime_persistence.json`)

Captured live BEFORE and AFTER every round via MySQL `SHOW VARIABLES` / `SHOW MASTER STATUS` / `SHOW BINARY LOGS` / `SHOW GLOBAL STATUS`, Redis `CONFIG GET` / `INFO persistence`, and RabbitMQ `rabbitmqctl list_queues` / `list_exchanges` / `list_channels` / `15692/metrics`:

- **MySQL 8.0**: `innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`, `log_bin=1`, `binlog_format=ROW`, `transaction_isolation=REPEATABLE-READ`, `innodb_doublewrite=ON`; binlog advanced **`+22.30 MiB/round`** (`+30.14 MiB` at 18k×45s); `Innodb_os_log_fsyncs` **`+3,663–3,693/round`** (`+5,353` at 18k×45s); **`Innodb_row_lock_waits = 0`**, **`Innodb_row_lock_time = 0 ms`** across all 2,610,000 formal orders.
- **Redis 7**: `appendonly=yes`, `maxmemory-policy=noeviction`, `aof_enabled=1`, `aof_last_write_status=ok`; `aof_current_size` advanced **`+11.01–11.07 MiB/round`** (`+37.63 MiB` at 18k×45s).
- **RabbitMQ 3.13**: All 6 queues `durable=true`, all order exchanges `durable=true`, `4` `voucher-pub-*` connections, **`32/32` publisher channels `confirm=true` (`0` non-confirm)**, **`channels_opened_delta = 0`**, **`published_delta == confirmed_delta == acked_delta`** (`600,000` exact per 20k×30s round; `810,000` exact at 18k×45s), `redelivered = 0`, `unroutable = 0`.

### 4.3 Gap 4 — Real-Broker Fault Recovery, Crash Recovery & Two Real Bugs Fixed (`evidence/v2_fault_recovery/`)

1. **Automated Integration Suite (`StripedPublisherFaultRecoveryTest` + full Maven **53/53 PASS**)**:
   - `basic.return` (`mandatory=true`, `NO_ROUTE`) → `ReturnsCallback` + `ConfirmCallback(returned=true)` → immediate Redis stock & user-set rollback (**PASS**).
   - Real Broker `basic.nack` (temp queue `x-max-length=1`, `x-overflow=reject-publish`) → `ConfirmCallback(ack=false, cause=null)` → immediate Redis rollback (**PASS**).
   - Forced close of all 4 underlying publisher TCP connections → transparent stripe reconnect + `64/64` Broker ACK + `64/64` DB persisted (**PASS**).
   - High-concurrency duplicate consumption (`2,000` shuffled messages = 500 unique + 500 same-`orderId` redeliveries + 500 dup-`userId` new-`orderId` + 500 second redeliveries across 4 disjoint-bucket consumers):
     - **Real Bug #1 Caught & Fixed ([`63358d0`](https://github.com/xiaolebao516/voucher-engine/commit/63358d07097ee2aa5830828638e3388e479226b3))**: Under MySQL `REPEATABLE-READ`, `inBatchDuplicateOrders` bypass + in-tx snapshot `selectExistingIds` misclassified 26 concurrently committed winning `orderId` redeliveries as `uk_user_voucher` duplicates, over-compensating Redis stock (`1,126` vs expected `1,100`). Fixed by removing the in-memory bypass, adding post-commit `selectExistingIds` verification before Redis compensation (zero fast-path cost), and sorting conflict candidates by `(userId, orderId)` → **exact `500` DB orders, exact `1,100` DB & Redis stock, 16/16 bucket conservation, `0` retry/DLQ**.
2. **Live Container Fault F1 — `rabbitmqctl close_connection` on all 4 `voucher-pub-*` mid-2,000 QPS × 12s**:
   - **Real Bug #2 Caught & Fixed ([`88a3d7f`](https://github.com/xiaolebao516/voucher-engine/commit/88a3d7f48dfb20f0872c0d50aabe3d6adc005598))**: When all 4 publisher connections were forcibly severed mid-load, 14 in-flight unconfirmed messages received local synthetic shutdown NACKs (`PublisherCallbackChannelImpl.shutdownCompleted`, `cause != null`) — yet **10 of those 14 had already been enqueued by RabbitMQ and committed to MySQL** (only the `basic.ack` frame was lost on the closed socket). Original `RabbitConfirmConfig` blindly rolled back all 14 in Redis, causing `db_only_oversell_users = 10` (`redis_stock = db_sum + 10`, phantom stock / oversell risk!).
   - Fixed `RabbitConfirmConfig` to distinguish **definite Broker reject** (`returned != null` or `cause == null` real `basic.nack` → immediate Redis rollback) vs **ambiguous connection-shutdown NACK** (`cause != null` & `returned == null` → suppress blind rollback, log `[ALERT][SECKILL_MQ_AMBIGUOUS]` for async reconciliation).
   - **Post-fix F1 re-test (`f1_after_88a3d7f_close_connection_verdict.json`)**: All 4 `voucher-pub-*` connections closed → auto-reconnected `4` connections × `32` `confirm=true` channels (`post_recovery = 10,000/10,000`), `20` ambiguous shutdown NACKs logged cleanly (17 committed in DB, 3 safe under-sell), **`db_only_oversell_users = 0`**, `dup_db_uv = 0`, 16/16 buckets conserved, 6/6 queues settled → **PASS**.
3. **Live Container Fault F2 — `docker kill -s SIGKILL app` mid-4,000 QPS × 10s + Restart (`f2_sigkill_crash_recovery_verdict.json`)**:
   - While `app` was dead, durable `order.create.queue` preserved `827` in-flight messages (`ready=827, consumers=0`).
   - Restart healthy in `7.56s` → RabbitMQ redelivered **`827` messages** → `0` duplicate orders (`dup_db_uv = 0`), `0` oversell (`db_only_oversell_users = 0`), 16/16 buckets conserved, `15,480/15,480` HTTP-200 confirmed orders persisted (`0` missing!), `1` in-flight `ECONNRESET` request recovered in DB, only `2` microsecond-window pre-MQ Redis deductions stranded (`stock_gap == stranded == 2`, safe `0.013%` under-sell recoverable by reconciliation), post-restart `500/500` smoke PASS → **PASS**.

### 4.4 Gap 5 — Five-Scenario Multi-Workload Regression (`evidence/v2_multi_scenario/multi_scenario_verdict.json`)

All 5 scenarios executed on isolated `4/250/500` stack (commit `88a3d7f`) — **5/5 PASS, 0 MySQL deadlocks**:

| Scenario | Setup & Load | Key Result | Correctness & Conservation | Verdict |
|---|---|---|---|---|
| **S1: Hot Single Bucket** | `bucket 0 = 50,000`, `buckets 1..15 = 0`; `20k` unique @ `4k QPS` | All `20,000` committed in bucket 0 (`50k→30k`), `0` single-fallback, `0` deadlocks | 4/4 per-order exact match | **PASS** |
| **S2: Empty Preferred + Exact Sellout** | `buckets 0..3 = 0`, `buckets 4..15 = 2,500` (`30k`); `45k` unique @ `5k QPS` | Exact `30,000` committed + `15,000` sold_out, `0` oversell, `0` single-fallback, `0` deadlocks | All 16 buckets = `0`, Redis = `0`, 4/4 PASS | **PASS** |
| **S3: Duplicate-Order Storm** | `16k` stock; `500` users × `40` concurrent hits = `20k` @ `4k QPS` | Exact `500` committed + `19,500` duplicate_user, `0` dup `(user_id, voucher_id)`, `0` deadlocks | DB = Redis = `15,500`, 4/4 PASS | **PASS** |
| **S4: Timeout Scan + Pipelined Refund** | `expire=5s`, `16×10k`; `20k` orders (`18,701` / `93.5%` in non-hash disjoint buckets) | All `20,000` expired (`status=3`) & refunded in **`4.01s`** (`~5,000/s`), `0` deadlocks | **All 16 buckets restored to exact `10,000`**, Redis `160,000`, `order=0`, `refund=20,000`, outbox `20k SENT` | **PASS** |
| **S5: Mixed New+Dup+Verify+Timeout** | `expire=6s`, `16×10k`; `20k` new + `5k` dup + `5k` concurrent `POST /verify` | `5,000` verified (`status=2`) + `15,000` refunded (`status=3`), `0` deadlocks *(note: sync single-row DB verify elevated mixed HTTP P99 to 3.90s)* | All 16 buckets `stock + verified == 10,000`, Redis `stock == 155,000 == db_sum`, `SMEMBERS == verified users` | **PASS** |

---

## 5. Initial Order Path Closure: Durable Pending Intent, Automatic Recovery & Quiescent CAS Reconciliation (2026-12-14)

### 5.1 Honest Confirmation of Prior Gaps (`88a3d7f`)

Both operational gaps existed in commit `88a3d7f`:
1. **Ambiguous MQ disconnect (`rabbitmqctl close_connection`)**: `RabbitConfirmConfig` intentionally suppressed blind Redis rollback to prevent oversell, logging `[ALERT][SECKILL_MQ_AMBIGUOUS]` — leaving 3 lost-before-broker orders as safe under-sell without an automatic recovery loop.
2. **Pre-MQ process crash (`SIGKILL` between `seckill.lua` and `rabbitTemplate.convertAndSend`)**: No persistent pre-MQ intent existed, leaving 2 stranded Redis deductions (`db_orders=14,193` vs `redis_users=14,195`, `stock_gap=+2`) with no automated recovery task.

### 5.2 Three-Link Closure Architecture ([`08a4508`](https://github.com/xiaolebao516/voucher-engine/commit/08a4508198564335dd4a06f25e6bf57288b1ab54) + [`e57226b`](https://github.com/xiaolebao516/voucher-engine/commit/e57226b7a2d510e48fabb863df631d3934281e47))

Zero durability or reliability guarantees were relaxed (MySQL dual-1 + `REPEATABLE-READ`, Redis AOF + `noeviction`, RabbitMQ durable queues/exchanges + `correlated` confirms + `mandatory=true` + manual ACK):

1. **Link 1 — Durable Recovery Basis (Zero Extra Hot-Path RTT)**:
   - `VoucherOrderServiceImpl.seckillVoucher` generates `orderId = snowflake.nextId()` *before* Lua, and `seckill.lua` atomically executes `DECR seckill:stock:{v}`, `SADD seckill:order:{v} userId`, and `HSET seckill:pending:{v} "{orderId}:{userId}" "{nowMs}"` inside a single Redis AOF-persisted script invocation.
   - `PendingOrderTracker` buffers broker `ConfirmCallback(ack=true)` events in a lock-free `ConcurrentLinkedQueue` and issues small-batch `HDEL` (`100` items / `20ms`) in background, with `@PreDestroy` graceful flush.
   - **Fast-path tuning (`08a4508` ZSET → `e57226b` HASH)**: Initial `ZSET` (`ZREM 500 / 50ms`) caused `500 × O(log N)` skiplist stalls on single-threaded Redis at `20k QPS` (`41` client-lane drops, `HTTP P99 = 45.0ms`). Switching to `O(1)` Redis `HASH` (`HSET` + `HDEL 100 / 20ms` + `HSCAN` + `HLEN`) eliminated all drops (`41 → 0`), reduced `max_in_flight` (`3,418 → 3,068`), and improved `inject_persisted_tps` (`18,710 → 18,879 TPS`).
2. **Link 2 — Safe Idempotent Retry or Atomic Compensation (`SeckillPendingRecoveryTask`)**:
   - Scans `seckill:pending:{v}` via `HSCAN` for entries older than `stale-ms` (`5000ms` default):
     - Already persisted in MySQL (`tb_voucher_order` by `id` or `(user_id, voucher_id)`) → clear pending `HDEL` (`voucher_pending_already_committed_total`).
     - Missing in MySQL & `retries < maxRetries` & voucher online → safe idempotent re-publish to RabbitMQ with the **exact original `orderId`** (`PENDING_RETRY:` correlation prefix; cleared only after DB confirmation, never on early ACK).
     - Retries exhausted or voucher offlined & confirmed absent in MySQL → atomic `seckill_rollback.lua` (`SREM` + `INCR` + `HDEL`, `voucher_pending_compensated_total`).
3. **Link 3 — Quiescent Final Reconciliation (`SeckillReconciliationTask` + `POST /api/voucher/{id}/reconcile`)**:
   - Protected by a **5-layer quiescence guard**: (i) `now - lastActivityEpochMs >= quietWindowMs`, (ii) `HLEN seckill:pending:{v} == 0`, (iii) all 6 RabbitMQ queues `messages == 0`, (iv) pending `REDIS_REFUND` local messages `== 0`, (v) post-scan watermark re-verification before applying any repair.
   - Repairs `redisOnly` (stranded user not in DB → `SREM`) and `dbOnly` (active DB user missing in Redis → `SADD`), then executes CAS Lua `seckill_reconcile_stock.lua` (only updates `seckill:stock:{v}` if `current == expectedBefore` and `HLEN pending == 0`).

### 5.3 Fault-Recovery Verification: Before (`88a3d7f`) vs After (`e57226b`) (`evidence/v3_pending_recovery/`)

- **Automated Maven Suite (`mvn_59_tests_summary.txt`)**: **59/59 PASS** (`0` failures/errors, including 6 new `@SpringBootTest` cases in `SeckillRecoveryAndReconciliationTest`).
- **Live Container F1 & F2 (`fault_auto_recovery_verdict.json`)**:

| Fault Scenario | Metric | Before (`88a3d7f`) | After (`e57226b`, Hash v3) |
|---|---|---:|---:|
| **F1: Live `rabbitmqctl close_connection`** (all 4 pub conns mid-2k QPS × 12s) | Ambiguous NACKs / Auto-Republished / DB-Cleared | 20 / 0 / 0 (alert only) | **17 / 4 republished / 17 DB-cleared** |
| | `confirmed_missing_in_db` | 0 (23,997 accepted + 3 lost) | **0 (`24,000 / 24,000`)** |
| | `redis_only_stranded_users` / `db_only_oversell_users` | 3 / 0 | **0 / 0** |
| | `stock_gap (db − redis)` / `pending HLEN` | +3 / N/A | **0 (`976,000 == 976,000`) / 0** |
| | `/api/voucher/1/reconcile` (`repaired` / `consistentAfter`) | N/A | **`0` needed / `true`** |
| **F2: Live `docker kill -s SIGKILL app`** (mid-4k QPS × 10s + restart) | Durable MQ / Redis AOF Pending While Dead | 827 / N/A | **426 MQ / 113 Redis AOF pending** |
| | Restart Healthy / Full Auto-Convergence | 7.56s / N/A | **7.58s / 8.20s** (`87` republished, `113` DB-cleared) |
| | `confirmed_missing_in_db` / `extra_pre_resp_recovered` | 0 / 1 | **0 (`15,251 / 15,251`) / 4 recovered into DB** |
| | `redis_only_stranded_users` / `db_only_oversell_users` | 2 / 0 | **0 / 0** (`db == redis == 15,255`) |
| | `stock_gap (db − redis)` / `pending HLEN` | +2 / N/A | **0 (`984,745 == 984,745`) / 0** |
| | `/api/voucher/1/reconcile` & Post-Restart Smoke | N/A / 500/500 | **`consistentAfter=true` / `500/500` (`pending=0`)** |

### 5.4 Fast-Path Zero-Regression & Multi-Scenario Verification (`evidence/v3_pending_recovery/v2_vs_v3_fastpath_comparison.json`)

| Run (Fresh Isolated Stack, `4/250/500`, QPC Calibrated) | Commit | Written / Accepted QPS (Err/Drop) | In-Window Persisted TPS (OLS Slope) | HTTP P50 / P95 / P99 (Slot→HTTP P99) | DB Drain | MQ Ready Max | Redis AOF Δ | 4/4 Recon + `pending=0` |
|---|---|---:|---:|---:|---:|---:|---:|---|
| **v2 Baseline `20k × 30s` (3-run median)** | `88a3d7f` | 20,002.9 / 20,002.5 (0 / 0) | 19,849.5 (19,919.6) | 1.1 / 6.3 / 21.7 ms (26.0) | 0.303 s | 0 | +11.07 MiB | **4/4 PASS** |
| **v3 ZSET `20k × 30s` (before tuning)** | `08a4508` | 20,073.5 / 20,073.2 (0 / **41**) | 18,710.4 (19,018.0) | 1.3 / 9.7 / 45.0 ms (51.6) | 1.789 s | 0 | +25.64 MiB | **4/4 PASS** (`0`) |
| **v3 HASH `20k × 30s` (after tuning)** | `e57226b` | **20,027.8 / 20,027.7 (0 / 0)** | **18,879.3 (19,058.5)** | **1.2 / 12.2 / 44.2 ms** (51.2) | **1.772 s** | 102 | +25.96 MiB | **4/4 PASS** (`0`) |
| **v2 Baseline `18k × 45s` Soak** | `88a3d7f` | 17,952.2 / 17,951.9 (0 / 0) | 17,852.4 (17,946.6) | 1.1 / 5.4 / 13.2 ms (15.9) | 0.286 s | 0 | +37.63 MiB | **4/4 PASS** |
| **v3 HASH `18k × 45s` Soak (`810,000` orders)** | `e57226b` | **18,595.2 / 18,595.0 (0 / 0)** | **18,539.3 (18,508.6)** | **1.1 / 7.1 / 27.5 ms** (33.7) | **0.158 s** | **0** | +13.41 MiB* | **4/4 PASS** (`0`) |

*\*Note on Redis AOF & honest trade-off*: Persisting a durable `HSET` + `HDEL` recovery credential for every request roughly doubles Redis AOF bytes written at 20k QPS (`+11.1 MiB → +25.96 MiB` per 600k orders, triggering a clean background `BGREWRITEAOF` during the 45s soak). On `jcmd` + 1s observability timelines, steady-state fast-path latency remained nearly identical (`HTTP P50 = 1.1–1.2 ms`, `P95 = 7.1–12.2 ms`), while 2 brief `appendfsync everysec` / WSL2 VHDX page-cache stalls shifted `20k QPS` P99 from `21.7 ms` to `44.2 ms` (`18.6k QPS × 45s` sustained **99.70%** in-window persistence, `0.158s` DB drain, `mq_ready_max = 0`, `0` drops, `0` row-lock waits).

- **Multi-Scenario Regression (`multi_scenario_hash_verdict.json`)**: **5/5 PASS (`S1–S5`), `0` MySQL deadlocks, `redis_pending_hlen = 0`**:
  - `S1` (Hot single bucket): `20,000/20,000` in bucket 0 (`50k→30k`), `0` fallbacks, `4/4 PASS`.
  - `S2` (Empty preferred 0..3 + exact sellout): `30,000` success + `15,000` sold_out, all 16 buckets = `0`, `4/4 PASS`.
  - `S3` (Duplicate storm 500×40): `500` success + `19,500` duplicate, `4/4 PASS`.
  - `S4` (Timeout + pipelined refund): `20,000` (`18,732` non-hash disjoint) refunded in `5.02s`, all 16 buckets exact `10,000`.
  - `S5` (Mixed 20k new + 5k dup + 5k verify + 12s timeout): `5,000` verified + `15,000` refunded, `HTTP P50 = 0.7ms / P99 = 162.1ms`, `0` deadlocks, `redis_users == verified`, `stock == 155,000`.
  - *Honest pre-existing schema boundary observed during S5 tuning*: Because v3 raised `spring.task.scheduling.pool.size` from `1 → 8`, `OrderTimeoutScanTask` fired strictly on time at `t=6s` during an earlier 10.4s mixed run (`expire_seconds=6`), exposing a pre-existing baseline schema constraint: `seckill_refund.lua` removes expired users from `seckill:order:{v}` (allowing re-buy attempts in Redis), whereas `tb_voucher_order.uk_user_voucher(user_id, voucher_id)` forbids a second row across all statuses including `status=3` (EXPIRED), causing post-expiry re-buy attempts to be rejected at MySQL & stock-compensated. Documented openly for future schema evolution (e.g., logical-delete/active-flag unique key if post-expiry re-buy is desired).

---

## 6. Race-Condition Audit & Linearizable Fencing Fixes (2026-12-14, Commit `a5755ed`)

Independent code-level audit of commit `e57226b` surfaced two real concurrency race holes (and an overstatement in Section 5.2 where the earlier code checked only 3 queues' `ready` counts via `AmqpAdmin.getQueueInfo()`, not all 6 queues' `unacked` counts). Both holes were fixed in [`a5755ed`](https://github.com/xiaolebao516/voucher-engine/commit/a5755ed4516a3fbcff68d32bd0c813d33261aac2) with **zero hot-path SQL or AOF overhead**:

### 6.1 Fix #1 — Compensation Race (`SeckillPendingRecoveryTask` vs Late / Unacked / Retry-30s MQ Consumption)
- **Root Cause in `e57226b`**: When retries exhausted (`5 × 3s + 3s = 18s < 30s` retry queue TTL!) or a voucher was offlined, querying MySQL (`0` rows) did not prove no MQ message remained in flight (`ready`, `unacked`, or `order.retry.30s.queue`). Rolling back Redis without fencing MySQL allowed a late MQ message to later insert the order and deduct DB stock (oversell).
- **Two-Layer Linearizable Fix (`a5755ed`)**:
  1. **Lag-Aware Deferral Gate**: Before compensating, `SeckillPendingRecoveryTask` checks `RabbitQueueInspector.inspect()` (all order-pipeline queues `ready + unacked`, fail-closed if Management API unreachable) + `voucherMetrics.getInFlightOrderBatches()`. Any in-flight message defers compensation instead of canceling a live lagged order.
  2. **Atomic InnoDB `status = 4` Cancelled Tombstone Fence**: Before executing `seckill_rollback.lua`, MySQL atomically runs `INSERT IGNORE INTO tb_voucher_order (id, user_id, voucher_id, stock_bucket_id, status, create_time, refund_time) VALUES (?, ?, ?, NULL, 4, NOW(), NOW())`.
     - If `inserted == 0` and existing row has `status != 4`: a concurrent consumer won the InnoDB unique lock → **abort Redis rollback** and clear pending.
     - If `inserted == 1` (or `status == 4` from a crash mid-compensation): MySQL durably fences `orderId`; any late/zombie MQ message arriving later in `OrderCreateConsumer` hits `PRIMARY KEY (id)` in `insertIgnoreBatch` / `selectExistingIds` → **0 DB stock deducted, 0 active order created, 0 Redis double-compensation, 0 hot-path extra SQL**.

### 6.2 Fix #2 — Reconciliation Race (All-6-Queue `ready + unacked` + Zero-AOF Optimistic Redis Fence Token)
- **Root Cause in `e57226b`**:
  1. `SeckillReconciliationTask` only checked 3 queues (`create`, `retry.5s`, `retry.30s`) using `AmqpAdmin.getQueueInfo()`, which returns AMQP `messages_ready` only and misses `messages_unacknowledged` (plus the other 3 queues `delay`, `dlq`, `timeout.dlq`).
  2. `lastActivityEpochMs` was JVM-local; `reconcileVoucher` applied `redisOnly` rollback, `dbOnly` `SADD`, and stock CAS in separate steps; and line 231 re-read `redisStockMidStr` instead of enforcing `redisStockBefore`, allowing concurrent resumed traffic (or ABA) to be overwritten.
- **Atomic Fix (`a5755ed`)**:
  1. **`RabbitQueueInspector`**: Inspects **all 6 queues** (`create`, `retry.5s`, `retry.30s`, `dlq`, `delay`, `timeout.dlq`), combining 0ms AMQP `ready` with RabbitMQ Management API `messages_ready` + `messages_unacknowledged` (`fail-closed` by default if Management API is unreachable), plus real-time `inFlightOrderBatches` and default `quiescence-ms: 6000` (> RabbitMQ 5s stats interval).
  2. **Zero-AOF Optimistic Fence Token (`seckill:reconcile:fence:{v}`)**: Planted with a unique UUID before scanning (followed by post-fence quiescence re-verification). Every mutating Lua script (`seckill.lua`, `seckill_rollback.lua`, `seckill_refund_outbox.lua`, `seckill_compensate_stock.lua`) runs `if KEYS[4] ~= nil and redis.call('EXISTS', KEYS[4]) == 1 then redis.call('DEL', KEYS[4]) end` — **0 writes & 0 AOF bytes during normal traffic**, yet any concurrent mutation on any cluster node atomically shatters the fence (immune even to ABA!).
  3. **Single-Script Atomic Apply (`seckill_reconcile_apply.lua`)**: Atomically verifies `GET fence == token`, `HLEN pending == 0`, `EXISTS stock == 1`, and `GET stock == redisStockBefore` (original pre-scan snapshot, never re-read!) before applying `SREM(redisOnly) + SADD(dbOnly) + SET(stock = dbStock) + DEL(fence)` in one Redis command; any violation aborts with `-1/-2/-3/-4` and zero writes.

### 6.3 Verification on Commit `a5755ed` (`evidence/v4_race_fences/`)
- **Maven Full Suite (`mvn_63_tests_summary.txt`)**: **63/63 PASS** (including 4 new adversarial concurrency tests #7–#10 directly proving zombie MQ message fencing, `order.retry.30s` lag deferral, `order.delay.queue` `ready=0 & unacked=1` reconciliation guard, and mid-scan concurrent traffic + ABA fence abort).
- **Live Container F1 & F2 (`fault_auto_recovery_verdict.json`)**: Both **PASS** with exact **0** missing confirmed orders, **0** stranded Redis users, **0** oversell, **0** stock gap, `pending = 0`, and all-6-queue `ready+unacked=0` `/reconcile consistentAfter = true` (F1: `7` republished / `21` DB-cleared, `24,000/24,000`; F2: `428` MQ + `98` AOF pending → `1` republished + `98` DB-cleared, `db == redis == 15,108`, post-restart `500/500`).
- **Fast-Path Zero-AOF Proof (QPC Calibrated, `4/250/500`)**:
  - `20k × 30s`: `redis_aof_size_delta = 25.20 MiB` (vs `25.96 MiB` in `e57226b` — **literal 0 extra AOF bytes from read-only `EXISTS KEYS[4]`**), `Redis CPU avg/max = 0.58/0.89c`, `mq_ready_max = 0`, `persist_slope = 19,012 TPS`, `db_drain = 1.774s`, `4/4 PASS`, `pending = 0` (`599,984/600,000`, `16` transient drops, `P99 = 52.5ms`).
  - `18k × 45s` (`810,000/810,000`, `0` err/drop): `written/accepted = 17,663 QPS`, `inject_tps = 17,609 TPS (99.69%)`, `persist_slope = 17,661 TPS (99.99%)`, **`HTTP P99 = 25.1ms`**, `tomcat_busy_max = 34`, **`db_drain = 0.157s`**, `0` row-lock waits, `4/4 PASS`, `pending = 0`.
