# Voucher Open-Loop Bottleneck Proof, Targeted Fix & Full Ladder Ceiling Report (2026-12-13)

> Follow-up to `pointers/2026-12-13-independent-openloop-bottleneck-triage.md` (`89be4a2a`).
> Scope: Controlled A/B causal proof on frozen `a3f5c490` (`app.jar` `347c2082...`), targeted fixes preserving **100% of reliability & consistency invariants** (`publisher-confirm-type=correlated`, `publisher-returns=true`, `mandatory=true`, manual batch ACK, MySQL 8.0 dual-1 `innodb_flush_log_at_trx_commit=1` + `sync_binlog=1`, `REPEATABLE-READ`, 16-bucket stock conservation, full 4/4 reconciliation), formal 30s open-loop Windows QPC ladder, and unconstrained ceiling probes up to physical saturation.
> Sanitized summary only: no credentials, local host paths, raw logs, or order/user IDs.

---

## 1. Executive Conclusion

1. **Four distinct bottlenecks/defects were causally isolated and proved with live `jcmd`, Prometheus (`15692/metrics`, `:8082/actuator/prometheus`), and MySQL `performance_schema` evidence:**
   - **Bottleneck #1 (Historical 3.5k/4k/5k collapse, primary cause):** Under `publisher-confirm-type=correlated` and default `channelCacheSize=25` (`c25`), Spring AMQP `CachingConnectionFactory` refuses to return a channel to its cache whenever `pendingConfirms > 0`, withholding it in `channelsAwaitingAcks` and submitting `waitForConfirms(5000)` to an unbounded `Executors.newCachedThreadPool` (`rabbitConnectionFactory<N>`). On a clean isolated host (60s RabbitMQ healthcheck, 0 swap, 0 CPU throttling), frozen `a3f5c490` (`c25`) collapsed at **`5,000 QPS / 15s`** with **`+38,414` channel opens/closes (`2,561/s`)**, **`873` `rabbitConnectionFactory` threads**, **`200/200` Tomcat threads frozen in `ChannelN.open() → BlockingCell.get()`**, and **4,871 dropped client slots** — while MySQL used only `0.51` cores and Redis `0.37` cores.
   - **Bottleneck #2 (Consumer persistence ceiling at `~4,337–4,529 TPS` under `c512`):** Raising `SPRING_RABBITMQ_CACHE_CHANNEL_SIZE=512` on byte-identical `a3f5c490` eliminated channel churn at 4k/5k (`ch_opened_delta = 0`, HTTP P99 `5.94ms`, `6/200` Tomcat busy), immediately exposing a **second wall**: `OrderCreateConsumer` hashed users across all 16 stock buckets in every 100-order batch, causing all 4 consumers to lock all 16 rows (`0..15`) in ascending order. MySQL `performance_schema` proved **`2,250` InnoDB row-lock waits across `2,399` batches (`93.8%` collision rate, `117,973 ms` lock wait = `93.0%` of `UPDATE` time, avg `52 ms`)**, serializing MySQL dual-1 commits (`15.3 ms` each) to 1-at-a-time and capping persistence at **`~4,337–4,529 TPS`** at just `0.42–0.48` MySQL CPU cores.
   - **Bottleneck #3 (`c512` 6k overflow & unbounded thread explosion):** Even at `channelCacheSize=512`, once `mq_ready` reached `7,681` at `6,000 QPS` and confirm RTT briefly crossed `~85 ms`, `c512` overflowed (`+3,629` channel opens, **`1,771` `rabbitConnectionFactory` threads**, `2,097` JVM live threads, `200/200` Tomcat busy, HTTP P99 `331.15 ms`).
   - **Defect #4 (Latent backwards-clock Redis stock leak caught by 4/4 reconciliation):** During a 30s 8k run, a `292 ms` VM wall-clock step caused Hutool `IdUtil.getSnowflakeNextId()` (called *after* `seckill.lua` Redis deduction and *outside* the rollback `try/catch`) to throw `IllegalStateException: Clock moved backwards`, permanently leaking 427 units of Redis stock.

2. **All four issues are fixed cleanly on a dedicated local branch (`perf/p0-mq-publisher-and-bucket-fix`, commits `bd6ced6` + `255e864` atop `a3f5c490`) with 49/49 unit + Spring Boot integration tests passing (0 failures, 0 errors):**
   - `StripedPublisherConnectionFactory`: 4 dedicated publisher TCP connections × 8 long-lived `PublisherCallbackChannelImpl` channels (32 total, fixed forever) + bounded 4-thread confirm callback executor. Preserves 100% of `correlated` confirms, `ConfirmCallback` (including Redis rollback & `local_message` updates), `ReturnsCallback`, `mandatory=true`, and strict per-channel `deliveryTag` ordering. Result: **`0` channel opens/closes under steady load, `0` `rabbitConnectionFactory` threads, JVM live threads flat at `338`**.
   - Consumer-disjoint bucket slicing in `OrderCreateConsumer`: each of the 4 consumers rotates across its disjoint 4-bucket slice (`{0..3}`, `{4..7}`, `{8..11}`, `{12..15}`), updating **1 bucket row per batch** while keeping `executeBucketFallbackBatchTx` (`bucket_id ASC` locking) intact for sold-out draining. Result: **`Innodb_row_lock_waits = 0`, `Innodb_row_lock_time = 0 ms` across > 27,000 batches, `UPDATE` latency `158×` faster (`53.0 ms → 0.30 ms/batch`), full MySQL 8.0 Binlog Group Commit restored**.
   - `MonotonicSnowflake` (`CLOCK_MONOTONIC` / `System.nanoTime()` anchored at startup) + wrapping order ID generation & JSON assembly inside the Redis rollback `try/catch` guard.

3. **Measured System Capacity & True Physical Bottlenecks After Fix (100% reliability invariants & conservation intact):**
   - **Formal 30s Frozen-Harness Open-Loop Ladder (`4/100/200`, unmodified Windows QPC harness, `calib_12000` PASS):**
     - **`4,000 → 6,000 → 8,000 → 10,000 QPS` (30s each, 850,000 cumulative orders):** **0 errors, 0 drops, 0 app WARN/ERROR, 0 InnoDB row-lock waits, 0 MQ channel opens/closes, `http_p99 = 3.72–7.53 ms`, `persist_slope = 3,998.5 → 9,988.8 TPS`, actual DB drain ≤ `0.60 s`, 4/4 exact reconciliation on every tier.**
     - Note on `drain_sec`: RabbitMQ Management API's default `collect_statistics_interval = 5000 ms` caches `messages_unacknowledged` for up to 5s after MySQL has already persisted 100% of orders (verified in `drain_samples.jsonl`: `db=850,000` at `t=30.60s`, while `/api/queues` cleared `unacked` from `470 → 0` at `t=34.55s`).
     - Frozen 4-worker Windows QPC harness hits its own host QPC pipe / `75%` client CPU boundary near `11,000–12,000 QPS` (not a server ceiling).
   - **True Physical Ceiling #1 — `4/100/200` (8-worker unconstrained open-loop probe, `12k → 14k → 16k → 18k QPS`):**
     - **Sustained persistence ceiling: `~13,300–14,200 TPS`** (knee at `14,000 QPS`, `q_ready` grows `0 → 2,636 → 20,705 → 62,391`, `q_unack = 800/800`).
     - **Causal bottleneck:** Pure **MySQL 8.0 dual-1 disk `fsync()` latency** (`COMMIT avg = 24.06 ms`, `wait/io/file/innodb/innodb_log_file = 62.4s`, `innodb_data_file = 47.4s`, `sql/binlog = 43.8s`, `innodb_dblwr_file = 36.8s`, `Innodb_row_lock_waits = 0`). Ingress (`App + Redis + MQ`) remained unsaturated through `18,000 QPS` (`p99 = 10.7 ms`, `0` drops, `920,000/920,000` conserved).
   - **True Physical Ceiling #2 — `4/250/500` (app default batch size, 8-worker probe `16k → 20k → 24k QPS`):**
     - **`20,000 QPS` sustained cleanly:** `300,000/300,000` accepted (`0` errors, `0` drops), `e2e_p99 = 36.3 ms`, **`in_window_persist_slope = 19,038.3 TPS`**, `mq_ready_max = 0`, `db_drain = 0.23 s`, `100%` conserved.
     - **Dual physical ceiling hit at `24,000 QPS`:**
       1. **Ingress ceiling — single-threaded Redis 7 + AOF:** `red.cpu_cores_max = 0.94` cores (94% of 1 core), pushing Tomcat busy threads `20 → 178/200`, `e2e_p99` `36.3 ms → 106.6 ms`, and first 4 lane drops (`359,996/360,000`, `max_in_flight = 3,574/4,096`).
       2. **Persistence ceiling — MySQL 8.0 dual-1 `fsync` + 250-row `INSERT IGNORE`:** `COMMIT avg = 23.71 ms` + `INSERT IGNORE avg = 4.92 ms` (`Innodb_row_lock_waits = 0`), plateauing at **`~19,619 TPS`** (`q_ready_max = 2,952`, `db_drain = 1.70 s`, `919,996/919,996` conserved).

---

## 2. Paired A/B Proof on Frozen `a3f5c490` (`app.jar` `347c2082...`, `4/100/200`, Clean Host)

All runs below used identical isolated stacks (clean idle VM `MemAvailable ≥ 25 GiB`, `pswpout = 0`, `nr_throttled = 0`, RabbitMQ healthcheck `60s`, JDK17 + GC log + `:8082/actuator/prometheus`, `calib_6000` PASS).

| Arm & Rate (15s) | Accepted / Planned | HTTP P99 | In-Window Persist Slope | MQ Ready Max | MQ Ch Open Δ | JVM Thr Max (`rcf`) | Tomcat Busy Max | App / MQ / MySQL / Redis CPU Max | Recon (4/4) |
|---|---|---:|---:|---:|---:|---:|---:|---|---|
| `c25` @ 4,000 | 60,000 / 60,000 | 9.16 ms | 3,985.1 TPS | 0 | **+13,160** (877/s) | 870 (`503`) | 13 (jcmd) | clean | PASS |
| `c512` @ 4,000 | 60,000 / 60,000 | **5.10 ms** | 3,983.7 TPS | 0 | **0** (`545→545`) | 754 (`428`) | **4 / 200** | 4.13 / 2.96 / 0.37 / 0.24 | PASS |
| `c25` @ 5,000 | **70,129 / 75,000 (4,871 drop)** | **COLLAPSE** | COLLAPSE | 2,302 | **+38,414** (2,561/s) | **1,199 (`873`)** | **200 / 200** | 5.23 / 4.69 / 0.51 / 0.37 | FAIL |
| `c512` @ 5,000 | **75,000 / 75,000 (0 drop)** | **5.94 ms** | **4,337.4 TPS** (SAT) | 6,369 | **0** (`545→545`) | 765 (`439`) | **6 / 200** | 3.46 / 1.83 / 0.42 / 0.28 | PASS |
| `c512` @ 6,000 | 90,000 / 90,000 (client sat) | **331.15 ms** | **4,528.6 TPS** (SAT) | 18,402 | **+3,629** | **2,097 (`1,771`)** | **200 / 200** | 6.28 / 3.91 / 0.48 / 0.40 | PASS |

**Verbatim `jcmd` causal stack signatures on `c25` @ `5,000 QPS`:**
- **200/200 `http-nio-8081-exec` threads:** `TIMED_WAITING` in `BlockingCell.get(L73) → AMQChannel$BlockingRpcContinuation.getReply(L552) → ChannelN.open(L136) → ChannelManager.createChannel(L189) → CachingConnectionFactory.getCachedChannelProxy(L645) → RabbitTemplate.convertAndSend → VoucherOrderServiceImpl.seckillByRedis(L143)`.
- **261–286 `rabbitConnectionFactory<N>` threads:** `ChannelN.waitForConfirms(L230) → CachingConnectionFactory$CachedChannelInvocationHandler.lambda$returnToCache$1(L1322)`.
- **149–202 `rabbitConnectionFactory<N>` threads:** `BlockingCell.get(L73) → ChannelN.close(L635) → CachingConnectionFactory$CachedChannelInvocationHandler.lambda$asyncClose$2(L1459)`.

**MySQL `performance_schema` proof (before vs after disjoint bucket slicing):**
- **`c512` (`a3f5c490`, all 16 buckets per batch):** `Innodb_row_lock_waits = 2,250` / `2,399` batches, `Innodb_row_lock_time = 117,973 ms` (avg `52 ms`), `UPDATE tb_voucher_stock_bucket` `38,321` calls (`126,915 ms` total, `3.312 ms × 16 = 53.0 ms/batch`), `COMMIT` `2,413` calls (`15.31 ms` avg, serialized).
- **Fixed (`255e864`, disjoint 4-bucket consumer slices):** `Innodb_row_lock_waits = 0`, `Innodb_row_lock_time = 0 ms`, `UPDATE tb_voucher_stock_bucket` `1` call/batch (`0.29–0.37 ms/batch`, `158×` faster), `sql_per_order` dropped `0.382 → 0.082` (`-78%`), 4 parallel consumers coalescing via Binlog Group Commit.

---

## 3. Formal 30s Open-Loop Ladder After Fix (`255e864`, `4/100/200`, Unmodified Frozen Windows QPC Harness)

Stack: fresh isolated `4/100/200`, `calib_12000` PASS (`client_delay_p99 = 2.86 ms`), warm baseline `10k`, 0 app WARN/ERROR across all 850,000 orders, `pswpout = 0`, `nr_throttled = 0`.

| Tier (30s) | Accepted / Planned | In-Window Persist Slope | HTTP P95 / P99 | Slot→HTTP P99 | MQ Ready / Unacked Max | Actual DB Drain | App / MQ / MySQL / Redis CPU Max | Ch Open Δ / JVM Thr | Recon (4/4) |
|---|---:|---:|---:|---:|---:|---:|---|---|---|
| **4,000 QPS** | 120,000 / 120,000 | **3,998.53 TPS** | 2.28 / **3.72 ms** | 3.97 ms | 0 / 456 | ≤ 0.55 s | 3.19 / 1.40 / 0.23 / 0.24 | **0** / 338 | **4/4 TRUE** |
| **6,000 QPS** | 180,000 / 180,000 | **5,998.13 TPS** | 2.34 / **4.19 ms** | 4.47 ms | 0 / 430 | ≤ 0.55 s | 3.38 / 1.83 / 0.35 / 0.36 | **0** / 338 | **4/4 TRUE** |
| **8,000 QPS** | 240,000 / 240,000 | **7,999.44 TPS** | 2.74 / **6.52 ms** | 6.81 ms | 0 / 528 | ≤ 0.55 s | 4.33 / 2.44 / 0.52 / 0.54 | **0** / 338 | **4/4 TRUE** |
| **10,000 QPS** | 300,000 / 300,000 | **9,988.75 TPS** | 3.69 / **7.53 ms** | 7.78 ms | 176 / 800 | **≤ 0.60 s** | 5.40 / 5.26 / 0.74 / 0.64 | **0** / 338 | **4/4 TRUE** |

*(15s pre-ladder probe on the same fix also passed `7,000 QPS` with strict verdict `SAFE` [`reasons=[]`, `drain_sec=1.94s`, `http_p99=5.01ms`, `persist_slope=6,990.7 TPS`] and `9,000 / 10,000 QPS` with 0 errors/drops and 4/4 reconciliation.)*

---

## 4. Unconstrained 8-Worker Open-Loop Ceiling Probes (`255e864`, 15s Steps)

To separate client-harness pipe limits from true service physical limits, an 8-worker in-network open-loop probe drove load until server saturation (zero retries, full DB/16-bucket/Redis conservation verified after every step):

### Arm A: `4/100/200` (MySQL dual-1 `fsync` ceiling at `~13.3k–14.2k TPS`)

| Rate (15s) | Accepted / Planned | E2E P50 / P95 / P99 | Persist Slope | DB Drain | MQ Ready / Unack Max | App / MQ / MySQL / Redis CPU Max | Tomcat Busy | Ch Open Δ | Conserved |
|---|---:|---:|---:|---:|---:|---|---:|---:|---|
| 12,000 | 180,000 / 180,000 (0 drop) | 1.30 / 2.50 / 5.70 ms | 11,428.8 TPS | 0.20 s | 0 / 691 | 6.05 / 4.51 / 0.54 / 0.55 | 40 / 200 | 0 | TRUE |
| 14,000 | 210,000 / 210,000 (0 drop) | 1.40 / 2.60 / 6.10 ms | **13,407.1 TPS** | 0.23 s | **2,636** / 800 | 6.14 / 2.67 / 0.62 / 0.60 | 14 / 200 | 0 | TRUE |
| 16,000 | 240,000 / 240,000 (0 drop) | 1.50 / 3.10 / 19.90 ms | **14,219.9 TPS** | 1.62 s | **20,705** / 800 | 6.74 / 5.43 / 0.71 / 0.76 | 34 / 200 | 0 | TRUE |
| 18,000 | 270,000 / 270,000 (0 drop) | 1.60 / 3.40 / 10.70 ms | **13,268.7 TPS** | 3.86 s | **62,391** / 800 | 6.89 / 2.94 / 0.76 / 0.70 | 34 / 200 | 0 | TRUE |

### Arm B: `4/250/500` (Dual physical ceiling at `~19.0k–19.6k TPS` persistence / `~20k–24k QPS` ingress)

| Rate (15s) | Accepted / Planned | E2E P50 / P95 / P99 | Persist Slope | DB Drain | MQ Ready / Unack Max | App / MQ / MySQL / Redis CPU Max | Tomcat Busy | Ch Open Δ | Conserved |
|---|---:|---:|---:|---:|---:|---|---:|---:|---|
| 16,000 | 240,000 / 240,000 (0 drop) | 1.50 / 4.20 / 21.50 ms | 15,200.4 TPS | 0.22 s | 1,612 / 2,000 | 8.00 / 4.70 / 0.59 / 0.66 | 12 / 200 | 0 | TRUE |
| **20,000** | **300,000 / 300,000 (0 drop)** | 1.70 / 5.20 / **36.30 ms** | **19,038.3 TPS** | **0.23 s** | **0** / 1,487 | 8.50 / 3.70 / 0.71 / **0.81** | 20 / 200 | 0 | **TRUE** |
| **24,000** | 359,996 / 360,000 (**4 drop**) | 2.00 / 9.80 / **106.60 ms** | **19,618.9 TPS** | **1.70 s** | **2,952** / 1,650 | 9.59 / 4.38 / 0.88 / **`0.94`** | **178 / 200** | 0 | **TRUE** |

---

## 5. Verification & Code Status

- **Test suite:** `mvn test` against live isolated MySQL 8.0 + Redis 7 + RabbitMQ 3.13 (`TZ=Asia/Shanghai`): **49/49 tests passed (0 failures, 0 errors, 0 skipped)** across all 14 unit and `@SpringBootTest` integration test classes (including `BatchOrderAndTimeoutTest`, `StockBucketTest`, `MixedPathSeckillTest`, `SeckillConcurrencyTest`, `RedisRefundOutboxTest`, `StripedPublisherConnectionFactoryTest`, `MonotonicSnowflakeTest`).
- **Branch & Evidence Artifacts on GitHub:**
  - `main` and frozen `a3f5c490` were not modified.
  - **Code Fix Branch:** [`perf/p0-mq-publisher-and-bucket-fix`](https://github.com/xiaolebao516/voucher-engine/tree/perf/p0-mq-publisher-and-bucket-fix) (commits [`bd6ced6`](https://github.com/xiaolebao516/voucher-engine/commit/bd6ced636c87648c09ad3ec1381d4bb3ee456619) + [`255e864`](https://github.com/xiaolebao516/voucher-engine/commit/255e86435fb591ee4df3bff6e8b5a20025f67ce4) atop `a3f5c490`).
  - **Sanitized Configs, Scripts & Raw Evidence Branch:** [`report/p0-openloop-fix-ladder-20261213`](https://github.com/xiaolebao516/voucher-engine/tree/report/p0-openloop-fix-ladder-20261213) (commit [`006e41c`](https://github.com/xiaolebao516/voucher-engine/commit/006e41c2610929ecbd4a4fcba85f8ea28803a403), 68 sanitized files: `REPORT.md`, `configs/`, `scripts/`, `evidence/`).
  - All temporary diagnostic stacks were cleanly torn down (`down -v`).
