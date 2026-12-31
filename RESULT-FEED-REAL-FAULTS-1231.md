# Voucher Real Middleware Failure Recovery Report (`VOUCHER-REAL-FAULTS-1231`)

> **Channel Status**: Dedicated report-only Draft PR #9 (`report/voucher-real-faults-1231`). **DO NOT MERGE.**  
> **Verification Status**: **Leader self-test & self-audit complete; pending independent review by Dot.**  
> **Baseline Code**: `main = origin/main = 3220c94f09a457b2cf1ff0ee77531f047879f514` (`target/voucher-engine-1.0.0.jar`, SHA256 `ecceed1168237096aca6b2e0037e7b20a09e4366b6c55847c29794dfbdaa54b8`).  
> **Integrity Pledge**: Zero business code changes, zero reliability config weakening, zero `main` or resume edits, zero `docker compose down -v` (all 6 data volumes preserved intact for audit).

---

## 1. Executive Summary

| Experiment | Target Fault | Verdict (Strict Gate) | Business Data & Primary Queue Conservation | Key Recovery Timing (Monotonic) | Key Finding |
| :--- | :--- | :---: | :---: | :--- | :--- |
| **Exp A: Redis SIGKILL** | `docker kill -s SIGKILL` Redis mid-2k QPS (`8.031s` dead, same container & AOF volume restarted) | **`PASS`** | **100% PASS** (`89,600/89,600` accepted committed + `400/400` HTTP 503 clean absent; `0` uncertain/dup/oversell/DLQ; Redis/DB exact parity) | First HTTP 200 **`+1.506s`** post-start (`0.318s` AOF replay); `26` pending auto-cleared **`+1.18s`** post-ready; full drain **`+6.09s`** post-traffic | Clean Fail-Closed HTTP 503 (`400` threads × ~5s Redisson retry), automatic reconnect & pending clearance. **Honest AOF caveat**: container `SIGKILL` keeps Linux kernel page cache, so `0` loss here does **not** prove zero loss under physical host power-off (`appendfsync=everysec` ≤1s window). |
| **Exp B: RabbitMQ Stop** | `docker kill -s SIGKILL` RabbitMQ mid-2k QPS (`8.034s` dead, same container & Mnesia volume restarted) | **`FAIL`** *(auxiliary retry-counter key only)* | **100% PASS** (`62,128` accepted + `27,872` pending = **`90,000/90,000`** committed `status=0`; `2,328` durable redeliveries; `0` uncertain/dup/oversell/tombstone/DLQ; `seckill:pending=0`; `9/9` durable queues `0`; Redis/DB exact parity) | First HTTP 200 `"抢券成功"` **`+5.847s`** post-start (`5.724s` broker boot); DB `90k` complete **`+21.00s`** post-traffic (`t=66.513s`); primary `pending=0` & `9/9` queues `0` **`+27.42s`** post-traffic (`t=72.936s`) | Zero HTTP 5xx/timeouts (`27,872` cleanly degraded to HTTP 200 pending + `69` in-flight NACKs held without blind rollback). Strict gate failed **solely** due to `seckill:pending:retry:9300201 = 21` residual auxiliary counters (all 21 verified committed `status=0`, 7-day TTL) caused by `PendingOrderTracker.java:132` not `HDEL`-ing `retryKey` + WSL2 `-15.541s` wall-clock step. |
| **Historical App SIGKILL** | Review only (`214af5d` / `63358d0` F2 vs `3220c94`) | **Not Re-Run (By Scope)** | Historical `63358d0`: `15,480/15,480` confirmed persisted + `1` `ECONNRESET` persisted, `827` MQ redelivered, **`2` pre-MQ Redis deductions stranded** | Historical restart healthy `7.56s` | `3220c94` adds `seckill:pending`, `SeckillPendingRecoveryTask`, `SeckillReconciliationTask`, 4 shards & P1/P2/P3, but **live App SIGKILL on `3220c94` remains unverified** (explicitly excluded from this round). |

---

## 2. Fixed Test Setup & Reliability Configuration

- **Scope Boundary**: Strictly Experiment A (Redis SIGKILL) and Experiment B (RabbitMQ sudden stop) + historical App SIGKILL comparison. No MySQL outage, no network partition, no mixed faults, no peak-TPS chase.
- **Isolation**: Dedicated isolated stacks (`ve-fault1231-a-*`, `ve-fault1231-b-*`) and unique named volumes (`ve-fault1231-a-191421-{mysql,redis,mq}-vol`, `ve-fault1231-b-191642-{mysql,redis,mq}-vol`), all preserved intact without `down -v`.
- **Persistence & Durability (Verified via `env_manifest.json`)**:
  - **MySQL 8.0**: `sync_binlog=1`, `innodb_flush_log_at_trx_commit=1`, `log_bin=1`, `REPEATABLE-READ`, `innodb_buffer_pool_size=1GiB`.
  - **Redis 7 (`redis:7-alpine`)**: `appendonly=yes`, `appendfsync=everysec`, `maxmemory-policy=noeviction`.
  - **RabbitMQ 3.13 (`rabbitmq:3.13-management-alpine`)**: 9 durable classic queues (`order.create.queue`, `.1`, `.2`, `.3`, `order.retry.5s.queue`, `order.retry.30s.queue`, `order.dlq.queue`, `order.delay.queue`, `order.timeout.dlq`), publisher confirms + mandatory returns + manual ACK + 4 shards × 8 consumers (`32` total) + independent `ConsumerConnectionPool`.
  - **Application (`3220c94`)**: All reliability tasks **enabled** (`timeout-scan=true`, `reconcile=true`, `reconcile.auto-repair=true`, `pending-recovery=true`, `refund-relay=true`, `cache-refresh=true`, `rate-limit.enabled=true` with experimental global cap `10000/10000` so steady 2k QPS passes while Redis outage exercises the real Fail-Closed rate-limiter path; per-user default `5/2` preserved).
- **Load Generator & Timing**:
  - `FaultOpenLoopLoadGen.java` (derived from `OpenLoopLoadGen.java` with zero-GC per-request event logging + monotonic `System.nanoTime()` clock).
  - Pre-fault warmup: `2,000 QPS × 5s` (`10,000/10,000` HTTP 200 verified cleanly in both runs).
  - Fault run: `2,000 QPS × 45s` (`90,000` planned slots, unique `userId` per request, initial stock `200,000` across `16` buckets). Fault injected at `t = 10.0s`, `8.0s` downtime, same container restarted (`docker start`) at `t ≈ 18.1s`, traffic continues until `t = 45.0s`, then waits for drain + auto-reconcile.

---

## 3. Experiment A — Redis Sudden SIGKILL (`redis-sigkill`) -> **`PASS`**

### 3.1 What Happened (Monotonic & Docker Evidence)
- **Container & Volume Preservation**: `ve-fault1231-a-redis` (`id=af93d7807196...`, volume `ve-fault1231-a-191421-redis-vol`): `same_container_id_restarted = true`, `same_volume_mounts_preserved = true`.
- **Docker Events (`docker_events.log`)**:
  - `kill (signal=9)`: `timeNano=1798715706460568268` (monotonic `t = 10.020s`, `2026-12-31T11:15:06.425Z`)
  - `die (exitCode=137)`: `timeNano=1798715706509899466` (monotonic `t = 10.109s`, `2026-12-31T11:15:06.515Z`)
  - `start`: `timeNano=1798715714653462454` (monotonic `t = 18.140s`, `2026-12-31T11:15:14.546Z`) → exact dead-to-start outage **`8.031s`**
- **Redis Startup & AOF Replay (`redis.log`)**: Replayed `appendonly.aof.1.incr.aof` in **`0.318s`** (`DB loaded from append only file: 0.319 seconds`), container healthy at **`t = 18.611s`** (`+0.471s` after `docker start`).

### 3.2 Business Behavior During Outage & Recovery
- **Pre-fault (`t = 0..10s`)**: Steady `2,000 QPS`; `20,168` orders accepted and persisted before Redis died.
- **During outage (`t = 10..18s`)**:
  - `per_sec_accepted` dropped to **`0`** for all 8 outage seconds (`t = 11..18s`).
  - All `400` active Tomcat worker threads (`max-threads=400`) blocked on Redisson's 3-retry (~5s) Redis rate-limiter call, then failed closed at `t = 15.123s..15.144s`, logging `[ALERT][RATE_LIMIT_UNAVAILABLE]` × **`400`** and returning clean **HTTP 503 (`unavailable = 400`)** (no half-deducted state, no fake success).
  - `PendingOrderTracker` logged `[PENDING_FLUSH_WARN] ... voucherId=9300101, batchSize=26` when its async `HDEL` batch failed after Redis died; those `26` pending records survived AOF replay intact (`redis_pending = 26`, `db_status0 = 20,168`, `redis_stock = 179,832` immediately post-replay).
- **Recovery (`t = 18..51.7s`)**:
  - First post-restart HTTP 200 returned at **`t = 19.646s` (`+1.506s` after `docker start`)**; queued open-loop requests cleared during `t = 19..20s` (`5,294 + 16,091`), returning to steady `2,000/s` for `t = 21..44s`.
  - `SeckillPendingRecoveryTask` cleared the `26` persisted pending entries **`+1.18s`** after Redis became ready (`19:15:16.151`, `[PENDING_RECOVERY_CLEARED] voucherId=9300101, count=26`).
  - Full drain & convergence completed at **`t = 51.656s` (`+6.09s` after traffic end)** (`drain_after_loadgen_end_s = 6.09`).

### 3.3 1-to-1 Per-Request Reconciliation & Final Invariants (`90,000` Dispatched)
| Audit Dimension | Result |
| :--- | :--- |
| Dispatched / Unissued | `90,000` dispatched, `0` unissued |
| Accepted (`HTTP 200 success`) | **`89,600`** → **`89,600 / 89,600`** exact `(orderId, userId)` in MySQL `status=0` (`0` missing, `0` diff oid, `0` status4) |
| Accepted Pending (`HTTP 200 pending`) | `0` |
| Explicit Rejected (`HTTP 503 unavailable`) | **`400`** → **`400 / 400`** absent in MySQL AND absent in Redis (`0` phantom orders or stuck users) |
| Uncertain Responses (timeout / IO / other) | **`0`** |
| Duplicate Orders / Oversell | **`0`** (`dup_db_active_user_voucher = 0`, `unexplained_extra_db_users = 0`) |
| Stock Conservation (16 Buckets) | **PASS**: `db_stock_sum = redis_stock = 110,400` (`200,000 - 89,600`), `16/16` buckets exact match, `0` negative buckets |
| Redis vs MySQL User Set Parity | **EXACT MATCH**: `89,600 == 89,600`, `db_only = 0`, `redis_only = 0`, sorted SHA256 `673eec873b3a3716af922edc8cc2f8b85be4d319c3cb66586c6d7a950a52042d` |
| Pending / Retry / MQ / DLQ / Local Msg | `redis_pending = 0`, `redis_pending_retry = 0`, `9/9` durable queues `ready=0 & unacked=0`, `order.dlq.queue publish = 0`, `[ALERT][MQ_DLQ] = 0`, `pending_local_messages = 0` |

### 3.4 Honest Redis AOF `everysec` Durability Caveat
Zero AOF data loss occurred in this experiment because Redis issues `write()` to the Linux kernel page cache on every event loop, and `docker kill -s SIGKILL` terminates only the userspace Redis process while leaving the Linux kernel page cache intact. **This experiment proves crash resilience against Redis process crash/OOM-kill with AOF replay, NOT zero data loss under physical host power loss or kernel panic**, where `appendfsync everysec` inherently carries an up-to-1-second un-`fsync`ed window. Under a physical power loss causing AOF rollback of recent deductions, `SeckillReconciliationTask` is the intended safety net to repair Redis/DB drift after quiescence (not triggered in this run because `0` AOF loss occurred).

---

## 4. Experiment B — RabbitMQ Sudden Stop (`rabbitmq-stop`) -> **`FAIL` (Strict Auxiliary Key Gate) / 100% Business Data Intact**

### 4.1 What Happened (Monotonic & Docker Evidence)
- **Container & Volume Preservation**: `ve-fault1231-b-mq` (`id=031d31afba0d...`, volume `ve-fault1231-b-191642-mq-vol`): `same_container_id_restarted = true`, `same_volume_mounts_preserved = true`.
- **Docker Events (`docker_events.log`)**:
  - `kill (signal=9)`: `timeNano=1798715846858674837` (monotonic `t = 10.017s`, `2026-12-31T11:17:26.824Z`)
  - `die (exitCode=137)`: `timeNano=1798715846961562127` (monotonic `t = 10.174s`, `2026-12-31T11:17:26.980Z`)
  - `start`: `timeNano=1798715853693496543` (monotonic `t = 18.208s`, `2026-12-31T11:17:33.562Z`) → exact monotonic dead-to-start outage **`8.034s`** *(note: `timeNano` difference shows ~6.73s due to a WSL2 `CLOCK_REALTIME` step during outage; monotonic `t_rel_s` proves exact `8.034s`)*.
- **Broker Recovery (`mq.log`)**: Rebuilt persistent message store indices from disk (`rebuilding indices from scratch`), recovered all **`9` classic durable queues in `112ms`**, completed startup in **`5,724ms`**, healthy at **`t = 24.252s`** (`+6.044s` after `docker start`).

### 4.2 Business Behavior During Outage & Recovery
- **HTTP Ingress Continuity (Zero Drops / Zero 5xx)**:
  - Open-loop pacing remained rock-solid across all 45 seconds (`per_sec_written = 2,000` every second, `unissued = 0`, `dispatch_delay p99 = 0.08ms`, `http_resp p99 = 45.97ms`, `max = 106.44ms`, **`0` HTTP 5xx, `0` timeouts, `0` IO errors**).
  - Because Redis remained healthy, seckill pre-deduction + `seckill:pending:9300201` write succeeded at full 2,000 QPS while RabbitMQ was unavailable (`t = 10.253s .. 23.855s`, `13.6s` total unavailability = `8.0s` stopped + `~5.6s` Erlang/Mnesia boot):
    - **`27,872` requests** hit synchronous publish failure (`[SECKILL_MQ_PUBLISH_INCOMPLETE] = 27,872`) and cleanly returned HTTP 200 `"系统繁忙，抢券结果待确认，请稍后查询"` (`cat=pending`), leaving their durable recovery credentials in `seckill:pending:9300201` (peaked at **`27,985`** at `t = 26.576s`).
    - **`69` in-flight unconfirmed messages** triggered `[SECKILL_MQ_NOT_CONFIRMED] = 69` (`client_synthesized_nack` on broker disconnect) and were held for Pending recovery rather than blindly rolled back.
- **Broker Reconnection, Durable Redelivery & Pending Republish**:
  - All `8` striped publisher connections (`voucher-pub-0..7`) reconnected within `10ms` of TCP port `5672` opening (`11:17:39.351Z → 11:17:39.361Z`); first post-restart HTTP 200 `"抢券成功"` returned at **`t = 24.055s` (`+5.847s` after `docker start`)**, restoring full `2,000/s` normal acceptance for `t = 24..44s`.
  - Durable disk queues recovered and redelivered **`2,328` unconsumed messages** across all 4 order shards (`order.create.queue = 592`, `.1 = 588`, `.2 = 574`, `.3 = 574`; `mq_order_ready` peaked `2,328` at `t = 26.576s`). All `32` consumers (`8 × 4`) reconnected cleanly.
  - `SeckillPendingRecoveryTask` logged **`[PENDING_RECOVERY_REPUBLISH] = 28,722`**, **`[PENDING_RECOVERY_CLEARED] = 160`** batches, and **`0` premature tombstones** (`db_status4 = 0`, `[ALERT][SECKILL_PENDING_COMPENSATED] = 0`).
- **Convergence Timestamps (Both Observed Timeline & Strict Harness Gate)**:
  - **Timeline-observed (`timeline.jsonl`)**:
    - MySQL reached **`90,000 / 90,000` (`status=0`)** at **`t = 66.513s` (`+21.001s` after traffic end)** (`t = 45.512s → 66.513s`).
    - Primary **`seckill:pending:9300201 = 0`** and **`9/9` durable MQ queues `0`** reached at **`t = 72.936s` (`+27.424s` after traffic end)**.
  - **Strict harness verdict (`verdict.json`, preserved unmodified)**: `drain_converged_t_s = null`, `verdict = "FAIL"`, `integrity_failures = ["pending_not_empty(pending=0,retry=21)"]` (harness waited full `240s` requiring both `redis_pending == 0` AND `redis_pending_retry == 0`).

### 4.3 1-to-1 Per-Request Reconciliation & Final Invariants (`90,000` Dispatched)
| Audit Dimension | Result |
| :--- | :--- |
| Dispatched / Unissued | `90,000` dispatched, `0` unissued |
| Accepted (`HTTP 200 success`) | **`62,128`** → **`62,128 / 62,128`** exact `(orderId, userId)` in MySQL `status=0` (`0` missing, `0` diff oid, `0` status4) |
| Accepted Pending (`HTTP 200 pending`) | **`27,872`** → **`27,872 / 27,872`** recovered & committed in MySQL `status=0` (`0` missing, `0` status4) |
| Explicit Rejected / Uncertain | **`0` / `0`** |
| Duplicate Orders / Oversell | **`0`** (`dup_db_active_user_voucher = 0`, `unexplained_extra_db_users = 0`) |
| Stock Conservation (16 Buckets) | **PASS**: `db_stock_sum = redis_stock = 110,000` (`200,000 - 90,000`), `16/16` buckets exact match, `0` negative buckets |
| Redis vs MySQL User Set Parity | **EXACT MATCH**: `90,000 == 90,000`, `db_only = 0`, `redis_only = 0`, sorted SHA256 `8b82e117741be67216413b9d36280a60a222505d6d74efe45907e5b534d82783` |
| Primary Pending / MQ / DLQ / Local Msg | **`redis_pending = 0`**, **`9/9` durable queues `ready=0 & unacked=0`**, `order.dlq.queue publish = 0`, `[ALERT][MQ_DLQ] = 0`, `pending_local_messages = 0` |
| **Auxiliary Retry Hash (Sole Failure Gate)** | **`seckill:pending:retry:9300201 = 21`** (`FAIL` gate triggered; root cause proven below) |

### 4.4 Exact Forensic Root Cause of `seckill:pending:retry:9300201 = 21` (Read-Only AOF Proof)
Read-only mount & full RESP replay of preserved volume `ve-fault1231-b-191642-redis-vol` (`appendonly.aof.2.incr.aof`, 15.86 MB; full audit in `experiments/real-faults-1231/exp_b_retry21_readonly_audit.txt`) proved:
- **All `21/21` residual fields** have `retry_cnt = 1`, `ev_cat = success` (`HTTP 200`, `send_rel_ms = 42716..43176ms`), **`ALL_RESIDUAL_COMMITTED_IN_MYSQL_STATUS0 = True`**, and key TTL **`PEXPIREAT +7 days`** (`RETRY_HASH_TTL_DAYS = 7`).
- **Exact byte-order AOF sequence** (verified on sample `2138595518601891840:570010679`):
  1. `hit@4846704`: `HSET seckill:pending:9300201 2138595518601891840:570010679 1798715862405` — written right after a **WSL2 `CLOCK_REALTIME` backward step of `-15.541s`** (`timeline.jsonl` `t_rel=42.235s→43.065s`, `app.log` lines `2536060→2536061`). Because `SeckillPendingRecoveryTask` had computed `cutoffEpochMs = System.currentTimeMillis() - 3000` *before* the backward step, the fresh post-step entry appeared ~12.6s old when only ~26ms had elapsed monotonically.
  2. `hit@4891750`: `HINCRBY seckill:pending:retry:9300201 ... 1` + `PEXPIREAT ... +7d` (`SeckillPendingRecoveryTask.java:274-276`, after `republishOrder()`).
  3. `hit@4891912`: `HSET seckill:pending:9300201 ... +3000ms` (`SeckillPendingRecoveryTask.java:278`).
  4. `hit@4921695`: `HDEL seckill:pending:9300201 ...` (`PendingOrderTracker.java:132`, flushing the original RabbitMQ `ConfirmCallback(ack=true)` batch).
- **Root Cause & Production Assessment**:
  - **Code-level asymmetry (`3220c94`, untouched per scope)**: `PendingOrderTracker.flushVoucher()` (`PendingOrderTracker.java:132`) deletes only `seckill:pending:{voucherId}` and does **not** delete `seckill:pending:retry:{voucherId}`. Once removed from `seckill:pending:{voucherId}`, `SeckillPendingRecoveryTask` never scans the member again, leaving a harmless `retry_cnt=1` entry bounded by the 7-day key TTL. Even without a clock jump, this race can occur if any confirm ACK flush lags past `grace-ms` (`3000ms`) and executes after `SeckillPendingRecoveryTask.java:278`.
  - **Downstream safety**: Duplicate republish delivery was cleanly intercepted by `OrderCreateConsumer` idempotency (`app.log` line `2537876` / `2537745`), causing zero duplicate rows, zero stock drift, and zero compensation errors.
  - **Why kept as `FAIL`**: Per Owner's strict redline ("keep failure evidence, do not sneak code fixes to force PASS"), `verdict.json` remains unmodified `FAIL`. Fixing `PendingOrderTracker.flushVoucher()` (e.g., also `HDEL retryKey` when clearing `pendingKey`, or using monotonic age) is deferred as a tiny optional follow-up only if Owner separately authorizes.

---

## 5. Historical App SIGKILL Review (`214af5d` / `63358d0` F2 vs `3220c94`)

Per Owner scope, live App SIGKILL was **NOT re-run** on `3220c94`. Verified comparison against archived historical evidence (`git show 214af5d:evidence/v2_fault_recovery/f2_sigkill_crash_recovery_verdict.json`):

| Aspect | Historical F2 (`63358d0`, Verified) | Current `main` (`3220c94`) | Verification Status on `3220c94` |
| :--- | :--- | :--- | :--- |
| Topology & Reliability | Single `order.create.queue` (4 consumers), `rate-limit=false`, **no `seckill:pending`**, **no `SeckillPendingRecoveryTask`**, **no `SeckillReconciliationTask`** | 4 durable order shards (`32` consumers) + `ConsumerConnectionPool` + `seckill:pending` + `SeckillPendingRecoveryTask` + `SeckillReconciliationTask` + P1/P2/P3 | Verified for Redis SIGKILL & RabbitMQ stop; **live App SIGKILL NOT re-run** |
| Historical F2 Observed Outcome | `4k QPS × 10s` (`40,000` planned), App `SIGKILL` at `4.0s`: `827` durable MQ messages preserved & redelivered, restart healthy `7.56s`, `15,480/15,480` confirmed HTTP 200 persisted + `1` `ECONNRESET` persisted (`db_orders=15,481`), `24,520` uncertain, `0` dup/oversell, 16 buckets conserved, **but `2` pre-MQ Redis deductions permanently stranded (`redis_only_stranded_users=2`, `stock_gap=2`)** | Designed to eliminate pre-MQ stranding via `seckill:pending` + `SeckillPendingRecoveryTask` + `SeckillReconciliationTask` | **Unverified live on `3220c94`** (code-level design + unit/integration tests exist, but real JVM `SIGKILL` on 4-shard `3220c94` was intentionally not re-run in this round) |

---

## 6. Resume-Safe Wording Guardrails (Not Applied to Resume)

- **Accurate & Defensible to Claim (after independent review)**:
  - Under 2,000 QPS steady open-loop traffic (`90,000` unique requests per run, MySQL double-1, Redis AOF `everysec`, RabbitMQ 9 durable queues, all reliability tasks enabled):
    - **Redis process `SIGKILL` (8s outage, same container/AOF volume)**: Fail-Closed HTTP 503 (`400` in-flight threads cleanly rejected), automatic reconnect (`+1.5s` first HTTP 200, `0.32s` AOF replay), `26` in-flight Pending entries auto-cleared (`+1.2s`), `89,600/89,600` accepted committed + `400/400` rejected cleanly absent, zero duplicates/oversell/stock drift/DLQ.
    - **RabbitMQ sudden stop (8s outage, `13.6s` broker unavailability, same container/volume)**: Zero HTTP 5xx/timeouts (`27,872` degraded to HTTP 200 pending + `69` in-flight NACKs held without blind rollback), `2,328` durable messages redelivered across 4 shards, `90,000/90,000` committed in MySQL (`+21.0s` post-traffic), primary `seckill:pending=0` & `9/9` queues `0` (`+27.4s`), zero duplicates/oversell/tombstones/DLQ — and in an honest engineering interview, the `21` residual `seckill:pending:retry` counter finding is an **excellent real troubleshooting story** (racing `PendingOrderTracker` vs `SeckillPendingRecoveryTask` under a clock step, bounded by 7-day TTL, zero data loss).
- **Do NOT Overclaim**:
  - Do **not** claim zero Redis AOF loss under physical host power-off / kernel panic (`appendfsync=everysec` still has a ≤1s `fsync` window).
  - Do **not** claim live App `SIGKILL` was re-verified on `3220c94` (only historical `63358d0` F2 was run live).
  - Do **not** claim Exp B passed every strict auxiliary-key gate without noting `seckill:pending:retry=21`.

---

## 7. Evidence Artifacts & Reproducibility

### Committed in PR #9 (`experiments/real-faults-1231/`)
- `experiments/real-faults-1231/REAL-FAULTS-1231-ROLLUP.json` (SHA256 `0d8f4c9271912e278661919ee326a80bef62915b5dce63ce970c943a6eab3e76`)
- `experiments/real-faults-1231/REAL-FAULTS-1231-SHA256SUMS.txt` (**82/82** local archive files verified, SHA256 `118741b756559d6e90611b64730816951ab400be602e92246b6c5e10fa4a643d`)
- `experiments/real-faults-1231/exp_a_verdict.json` & `experiments/real-faults-1231/exp_a_env_manifest.json`
- `experiments/real-faults-1231/exp_b_verdict.json` & `experiments/real-faults-1231/exp_b_env_manifest.json`
- `experiments/real-faults-1231/exp_b_retry21_readonly_audit.txt` (SHA256 `00e3e50beb9edc05be0ea1f43402cc7d8dfd8dbdd87d18e6d2271ae53f9907f2`)
- `experiments/real-faults-1231/harness/FaultOpenLoopLoadGen.java`
- `experiments/real-faults-1231/harness/run_real_faults_1231.py` (sanitized `--repo-dir` default to `.`; verbatim executed copy preserved in local archive)

### Local Complete Raw Archive (Not Pushed to Public Git Due to Size — ~270 MB Logs/TSVs)
- Contains all **82 verified files** (`exp_a_redis_sigkill/`: 37 files, `SHA256SUMS.txt` SHA256 `5187245665da7935e6e410dbd679472713fb48e700c0ac31f08904bf945ed3cc` verified 37/37; `exp_b_rabbitmq_stop/`: 37 files, `SHA256SUMS.txt` SHA256 `4c394f4ae7a838494f6c4905b2203aeff380968f7a2243c608738bc47477c95b` verified 37/37; console logs, `exp_b_retry21_readonly_audit.txt`, `harness/`, `REAL-FAULTS-1231-ROLLUP.json`, `REAL-FAULTS-1231-SHA256SUMS.txt`), plus all 6 preserved Docker data volumes (`ve-fault1231-a-191421-*`, `ve-fault1231-b-191642-*`).

---

## 8. Unverified / Pending Items
1. **Independent Review**: Dot has not yet independently audited the 82 local raw files / PR #9 artifacts.
2. **Live App SIGKILL on `3220c94`**: Intentionally not re-run (out of scope); historical F2 applies to `63358d0`.
3. **Physical Host Power-Off Redis AOF `everysec` Window**: Not testable via container `SIGKILL` (kernel page cache survives userspace kill).
4. **MySQL Outage, Network Partition, Mixed Faults**: Explicitly out of scope.
5. **Optional Future Hygiene Fix**: `PendingOrderTracker.flushVoucher()` (`PendingOrderTracker.java:132`) cleaning `seckill:pending:retry:{v}` alongside `seckill:pending:{v}` (not touched; awaits Owner decision if desired).

---

## 9. Ready-to-Paste Notion Spec Sync Block (Preserves Prior History)

> *(Leader has no direct Notion write tool in this session; Dot may append the block below to Notion Spec `https://app.notion.com/p/444f7088e5408126ae5be9b9e69f38a9` after independent verification without overwriting prior records.)*

```markdown
### 2026-12-31 真实中间件故障恢复实验（`VOUCHER-REAL-FAULTS-1231`，基线 `main 3220c94`）
- **状态**：Leader 自测完成，待独立验收（PR #9 Report-Only，未修改 `main` / 业务代码 / 简历；6 个数据卷完整保留未 `down -v`）。
- **实验 A（Redis 突然 SIGKILL，2k QPS×45s，8.031s 宕机，同容器原 AOF 卷重启）**：**`PASS`**。故障期 400 活跃线程经 Redisson 重试后 Fail-Closed 返回 HTTP 503（400/400 DB 与 Redis 均无残留）；重启后 AOF 0.318s 回放，+1.506s 恢复首笔 HTTP 200，+1.18s 自动清理 26 笔在途 Pending，+6.09s 完全排空；逐单 89,600/89,600 精确 `orderId` 落库，0 丢单/重复/超卖/DLQ，16 桶库存与 Redis/DB 用户集 SHA256 一致。诚实边界：容器 SIGKILL 保留内核 page cache，不代表物理断电下 `everysec` 零丢失。
- **实验 B（RabbitMQ 突然 SIGKILL，2k QPS×45s，8.034s 宕机 / 13.6s 不可用，同容器原卷重启）**：**严格门禁 `FAIL`（仅辅助计数键 `seckill:pending:retry=21`），业务数据与主队列 100% 守恒**。全程 2k QPS 零 5xx/超时，27,872 笔降级 HTTP 200 待确认 + 69 笔在途 NACK 保留不误退库；重启后 4 分片重投 2,328 条持久化消息、Pending 重投 28,722 次、0 墓碑；停压后 +21.00s DB 90,000/90,000 落齐，+27.42s 主 `seckill:pending=0` 且 9 持久队列全清零、0 DLQ、16 桶与用户集 SHA256 一致。只读 AOF 复核证实残留 21 条均为已成单 `status=0`（7 天 TTL），成因：`PendingOrderTracker.java:132` 仅删 `pending` 未删 `retry` + 本次 WSL2 `-15.541s` 墙钟回拨。
- **历史 App SIGKILL 对照**：未重跑；历史 `63358d0` F2 已证 827 持久化重投与 15,480/15,480 已确认落库（旧版无 Pending 遗留 2 笔 Redis 预扣滞留），新版 `3220c94` 四分片实机 App SIGKILL 待另行立项才算实证。
- **证据归档**：PR #9（`report/voucher-real-faults-1231`）+ 本地 82 文件完整 SHA256SUMS（`118741b7...`）。
```
