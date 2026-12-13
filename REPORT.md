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
