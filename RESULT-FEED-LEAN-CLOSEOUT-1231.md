# VOUCHER-LEAN-CLOSEOUT-1231

Coordination-only result feed. Do not merge this reporting branch into main. Append fixed evidence links, status, and unresolved verification items. Do not include credentials, private paths or personal data.

## Status Summary (`2026-12-31`)

- **Task ID**: `VOUCHER-LEAN-CLOSEOUT-1231` (Protocol `v1.3.0`)
- **Overall Verdict**: **`HOLD` (Do Not Merge to `main` Yet — Pending Owner Decision on Metric A HTTP 30k 3/3 Gate & Dot Independent Verification)**
- **Why HOLD (Strict Gate Discipline)**:
  - **Passed 100% (Leader Self-Test, Pending Independent Verification)**:
    - Prior test failure forensic classification (`75/76`, `74/76`, `11/12`, `6/6 ×3`);
    - P1 + P2 + P3 reliability fixes on `Lean-MQ-MyBatis` (`9ea5b94`, zero performance scope expansion: no JDBC fast path, no hand-written JSON, no publisher pool rewrite);
    - **2× full Maven regression (`90/90 PASS`: original 18 classes `76/76` + new 3 classes `14/14`)**;
    - **3× standalone `LeanShardingAndBoundaryTest` (`6/6 PASS`, cumulative `5/5`)**;
    - **14/14 P1/P2/P3 unit + real 3-service fault-injection tests** with explicit fault-hit log evidence;
    - Teachable 3-mode `bench/capacity/` tool (`--help`, zero-side-effect `--dry-run`, local loopback guard, `SHA256SUMS.txt`, **20/20** fail-closed unit tests, Chinese `GUIDE.md`);
    - **Metric B (Sustained 26k × 30s)**: **`3/3 PASS`** (`http_p99` mean `28.32 ms`, `window_db_tps` mean `25,821.97 TPS` — zero regression vs `ccba330`'s `31.98 ms / 25,862.47 TPS`);
    - **Metric C (Pure MQ Drain 500k)**: **`3/3 PASS`** (`total` mean `89,745.61 TPS`, `steady 10–90%` mean `97,028.19 TPS` — `+0.41% / +2.32%` vs `ccba330`'s `89,380.58 / 94,829.57 TPS`);
    - **Metric A Verified 3/3 Floor (HTTP 26k × 15s)**: **`3/3 PASS`** (`acc_qps` mean `25,990.29/s`, `http_p99` mean `26.51 ms`);
    - **Data Conservation across ALL 27 completed capacity rounds (`14,158,179` orders)**: **`27/27 recon=True`** (zero lost/extra/duplicate orders, 16 buckets conserved, Redis/DB user sets SHA-256 identical, 9 durable queues strictly `0`).
  - **Single Gate Triggering `HOLD`**:
    - **Metric A Owner Target (`HTTP 30k × 15s`, required `3/3`)**: On final business SHA (`9ea5b94` / bench `aec33c4`), aligned `10k × 6s` warmup achieved **`2/3`** (`http_30k_3x_r2`) and **`1/3`** (`http_30k_3x_r3`), combined **`3/6`** (plus `2/3` on earlier short-warmup `attempt1`, and `2/3` at `28k`), NOT `3/3`.
    - Per Owner closeout redline (*"如果最终版本未能通过，就如实说明。不能继续引用旧 SHA 的实验成绩冒充最终版本成绩... 遇到未解决的问题必须明确 HOLD"*), `main` (`ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce`) was **NOT modified**, and the clean candidate worktree/branch (`feat/lean-closeout-1231`) is preserved for Owner decision.

---

## Fixed Version Anchors & Artifact Hashes

| Item | Fixed Reference / SHA |
| --- | --- |
| `main` / `origin/main` (untouched) | `ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce` |
| B0 Baseline | `565e3c0c7b087f0e36ae6740d1854ec061c37390` |
| Lean-MQ-MyBatis Candidate | `ccba33026d0c631cf6fa30529ca0b1f7003af9af` |
| Lean Test Addendum | `cbc1c74` (ancestor of closeout branch) |
| **P1/P2/P3 Reliability Code Commit** | `9ea5b94b0d1e24c92ed9aa13e1c72d3c925729ba` (`+274/-68` in 9 `src/main/` files; `pom.xml`/`application.yml` untouched) |
| **Capacity Verification Code+Bench Commit** | `aec33c431f595153e75d234043802ee64b3955ca` (`git diff 9ea5b94..HEAD -- src/ pom.xml` empty) |
| **Final Branch HEAD (`feat/lean-closeout-1231`)** | `3a3921eba9270cb0548584c9d4f722d7a8c40cbb` (docs-only `bench/capacity/GUIDE.md` Sec 7 real output) |
| Verified Final App JAR (`target/voucher-engine-1.0.0.jar`) | `SHA256: 97602646325c5e63bf216e92523daec560bbcd7427efdc6e811edeaa9720980e` |
| Self-Contained Verified Git Bundle | `voucher-lean-closeout-1231-commits.bundle` (`SHA256: 507d172494182903d7b9ed33233eba200e40e4b81c85fc2e035278640825a2d7`, `git bundle verify` + real `git clone` restore verified) |
| Local Raw Evidence Archive Checksum Manifest | `CLOSEOUT-1231-SHA256SUMS.txt` (**455/455 files** verified; structured summary committed alongside in `CLOSEOUT-1231-ROLLUP.json`) |
| Java Bench Tools (byte-identical to `experiments/capacity-1229/tools/`) | `OpenLoopLoadGen.java`: `d58dffdd...` · `NullHttpServer.java`: `5fada1a1...` · `DrainBenchLauncher.java`: `afbd982a...` |

---

## 1. Forensic Root-Cause Classification of Historical Failures (`75/76`, `74/76`, `11/12`, `6/6 ×3`)

Reproduced before applying any fix (`diag_unacked_repro_before_fix.log`):

1. **`BatchOrderAndTimeoutTest:207` (`expected <10> but was <0>`) — Class 1 (Real Business Code Defect: P3) + Class 3 (Clock Amplifier)**:
   - `OrderTimeoutScanTask` wrote `LocalDateTime.now()` (with nanoseconds) into MySQL `DATETIME(0)` `next_retry_time`. Fractional seconds `.500–.999` rounded up `+1s`, causing immediate `relayOneBatch()` to miss all 10 newly written rows (~50% failure probability even with zero clock drift).
2. **`SeckillRecoveryAndReconciliationTest:482` (`unacked=1`) — Class 2 (Test Wall-Clock Wait Bug) + Class 3 (WSL2 ±16s Clock Jump), NOT a Business Code Defect**:
   - Dual-probe (`rabbitmqctl` vs Management API) proved `ch.basicAck` clears live Erlang queue `unacked` to `0` in `<1ms`, while RabbitMQ Management HTTP API takes `~5.0–5.6s` (`collect_statistics_interval`) to publish `unacked: 1 -> 0`.
   - The legacy `waitAllSixQueuesClean(10)` loop used `System.currentTimeMillis()`, so WSL2's `+15–17s` forward clock jump terminated the wait loop before the 5s stats emit. Identical wall-clock wait loops existed in `LateBrokerCallbackRaceTest`, `StripedPublisherFaultRecoveryTest`, and `MixedPathSeckillTest`; switched strictly to `System.nanoTime()` with zero weakened assertions.
3. **`LeanShardingAndBoundaryTest` (`6/6 ×3`)**: Already used `System.nanoTime()` and did not hit `DATETIME(0)` rounding.

---

## 2. Three Historical Reliability Fixes (`9ea5b94`) & Full Reliability Verification

- **P1 — Pending Recovery Rollback Idempotency** (distinct from consumer `seckill_compensate_stock.lua`):
  - `PendingOrderTracker.rollbackGuardKey(orderId)` (`seckill:rollback:{orderId}`) + `seckill_rollback.lua` optional `KEYS[5]` 7-day (`604,800s`) atomic guard returning `3` on repeat (without gating on `HDEL==1`, preserving recovery convergence after late ACK deletes pending);
  - `SeckillPendingRecoveryTask`: `HSCAN` batch deduplication on both `field` and `orderId`, 5-key Lua rollback, explicit `[PENDING_RECOVERY_ROLLBACK_ALREADY_APPLIED]` skip on `rb == 3L`.
- **P2 — `RabbitQueueInspector` Strict Fail-Closed Across All 9 Tracked Queues**:
  - AMQP `getQueueInfo()==null` / negative / exception -> `amqpVerified=false` + conservative non-zero count;
  - Management HTTP non-200 / malformed JSON / missing any of 9 tracked queues / non-`durable` / missing or non-strict-non-negative-int (`null`/`bool`/`string`/`float`/`<0`) counter fields -> `managementVerified=false` + conservative `unacked=1`, blocking recovery compensation and quiescent reconciliation from making false-clean conclusions.
- **P3 — `next_retry_time` Whole-Second Scheduling Semantics**:
  - `LocalMessageService.immediateRetryTime(now)` (floor to seconds, eliminating MySQL `DATETIME(0)` `.500–.999` +1s rounding) and `delayedRetryTime(now, delaySeconds)` (ceil to seconds + `delaySeconds`, guaranteeing backoff `>= delaySeconds`); wired consistently into `OrderTimeoutScanTask`, `RabbitConfirmConfig`, `RedisRefundRelayTask`, and `LocalMessageRelayTask`.

### Reliability Self-Test Results on Fixed Commit `9ea5b94` (0 failures / 0 errors / 0 skipped)

| Suite | Scope | Result | Raw Log Artifact |
| --- | --- | --- | --- |
| Full Maven Run 1 (fresh isolated MySQL 8.0 + Redis 7 + RabbitMQ 3.13) | 21 classes (original 18 classes `76/76` + new 3 classes `14/14`) | **90/90 PASS** | `closeout_mvn_full_90_run1.log` |
| Full Maven Run 2 (fresh isolated Docker stack) | 21 classes (original 18 classes `76/76` + new 3 classes `14/14`) | **90/90 PASS** | `closeout_mvn_full_90_run2.log` |
| Standalone `LeanShardingAndBoundaryTest` | 3 independent rounds | **3/3 × 6/6 PASS** (5/5 cumulative) | `lean_sharding_6_round{1,2,3}.log` |
| Targeted Unit + Real 3-Service Fault Injection | `RabbitQueueInspectorFailClosedTest` (5) + `NextRetryTimeSemanticsTest` (3) + `ReliabilityCloseoutFaultInjectionTest` (6) | **14/14 PASS** (explicit fault-hit logs verified: `[PENDING_RECOVERY_ROLLBACK_ALREADY_APPLIED]`, `mgmt_queue_missing`, `mgmt_fields_missing`, real deleted shard queue, real MySQL `.999` boundary) | `p1_p2_p3_unit_and_fault_injection.log` |
| Benchmark Fail-Closed Unit Tests | `bench/capacity/test_run_capacity_bench_fail_closed.py` | **20/20 PASS** | `run_capacity_bench_fail_closed_20.log` |

---

## 3. Capacity Re-Verification on Final Business SHA (`9ea5b94` / `aec33c4`, JAR `97602646...`)

Identical 32 vCPU isolation quota, MySQL double-1 (`sync_binlog=1`, `trx_commit=1`, `REPEATABLE-READ`, `1G BP`, `1G Redo`), Redis AOF `everysec`/`noeviction`, RabbitMQ 9 durable queues + confirm + mandatory + manual ACK, all reliability background tasks enabled, `rate-limit=false` main-pipeline regime, 2,048 open-loop lanes, `10,000 × 6s` warmup (`env_manifest.json` 100% identical to `ccba330`).

| Metric / Suite | Regime | Pass Rate | Mean Key Metrics | vs `ccba330` Baseline | Full Recon |
| --- | --- | --- | --- | --- | --- |
| **A. HTTP 15s (Owner Target — HOLD)** | `30k × 15s` (`r2` + `r3`, aligned `10k×6s`) | **`3/6` (`r2`: 2/3, `r3`: 1/3)** | Passing rounds: `26.69–49.43 ms` (`29,923–29,995/s`); Failures: `r2 R3 53.92 ms` (`-16.4s/+18.2s` WSL2 clock jump triggering Pending recovery + 11 InnoDB lock waits `458 ms`), `r3 R1 116.0 ms` (sec-1 `max_if=2048`), `r3 R3 disp_p99=78.24 ms / http=45.20 ms` (`pend=11,761`) | `ccba330` was `3/3` (`33.34 ms`, R1 already `42.19 ms / max_if=2048`) | **6/6 PASS** |
| A. HTTP 15s (Short-Warmup Diagnostic) | `30k × 15s` (`attempt1`, `6k×4s`) | `2/3` | R1 cold-start fail (`unissued=1821`), R2 `42.08 ms` PASS, R3 `29.86 ms` PASS | Exposed insufficient warmup default; fixed in `aec33c4` | **3/3 PASS** |
| A. HTTP 15s (Aborted Warmup Fail-Closed) | `30k` warmup (`aligned/http_30k_3x`) | `ABORTED` | WSL2 `-916ms` backward jump froze RabbitMQ Mgmt `unacked=2509` despite `publish=deliver_get=ack=60,000` & DB/Redis `60,000/60,000`; harness failed closed | Proves zero false-pass in harness | Fail-closed |
| **A. HTTP 15s (Boundary Probe)** | `28k × 15s` (`http_28k_3x`) | **`2/3`** | R1 `80.20 ms` FAIL (sec-1 `max_if=2048`), R2 `26.02 ms` PASS, R3 `41.58 ms` PASS | — | **3/3 PASS** |
| **A. HTTP 15s (Verified 3/3 Floor)** | `26k × 15s` (`http_26k_3x`) | **`3/3 PASS`** | `acc=25,990.29/s`, `disp_p99=0.15 ms`, **`http_p99=26.51 ms`** (`20.04 / 22.30 / 37.20 ms`) | — | **3/3 PASS** |
| **B. Sustained 30s (Owner Target)** | `26k × 30s` (`sust_26k_3x`) | **`3/3 PASS`** | `acc=25,994.66/s`, `disp_p99=0.15 ms`, **`http_p99=28.32 ms`**, **`db_win=25,821.97 TPS`**, `catchup=0.933 s` | `ccba330`: `31.98 ms / 25,862.47 TPS` (**-3.66 ms faster P99, -0.16% DB TPS = zero regression**) | **3/3 PASS** |
| **C. Pure MQ Drain 500k (Owner Target)** | `500k × 3` (`drain_500k_3x`) | **`3/3 PASS`** | **`total=89,745.61 TPS`**, **`steady(10–90%)=97,028.19 TPS`** (`90.2k/95.8k`, `96.1k/103.4k`, `82.9k/91.9k`) | `ccba330`: `89,380.58 / 94,829.57 TPS` (**+0.41% / +2.32% = zero regression**) | **3/3 PASS** |

- **Zero Hot-Path Regression Proof**: `git diff ccba330..9ea5b94 -- src/main/` touches zero HTTP/Redis/MQ/MySQL hot-path classes; Metric B (`-3.66 ms` P99) and Metric C (`+0.41% / +2.32%` TPS) match or exceed `ccba330`; steady warmed HTTP 30k rounds (`26.69–29.57 ms`) match `ccba330`'s `28.10–29.72 ms`. The inability to reproduce `30k 3/3` is a genuine repeatability/tail-jitter boundary at `28k–30k` HTTP 15s (where a single 150–350 ms GC/Erlang/WSL2 clock-jump recovery pause affects `>1%` of a 15-second window).
- **Cumulative Conservation**: **27/27 completed rounds (`14,158,179` orders)** passed 100% bidirectional `(orderId, userId)` SHA-256, Redis/DB user set SHA-256, 16-bucket conservation, `db_non_zero_status=0`, `redis_pending=0`, and 9 durable queues strictly `0`.

---

## 4. Teachable Benchmark Tool Deliverable (`bench/capacity/` @ `3a3921e`)

- `bench/capacity/run_capacity_bench.py`: Readable sequential Python CLI supporting `http` (15s), `sustained` (30s), `drain` (500k), `--help`, zero-side-effect `--dry-run`, loopback-only `127.0.0.1/localhost` guard, offline `BOOT-INF/lib` unpack for `drain`, non-empty `--out-dir` protection, auto `SHA256SUMS.txt`.
- `bench/capacity/test_run_capacity_bench_fail_closed.py`: **20/20** fail-closed unit tests (6/9 queue strict parsing, missing/corrupt loadgen JSON, unissued/high-dispatch rejection, high-TPS-with-failed-recon rejection, remote host rejection, `--dry-run` zero-side-effect).
- `bench/capacity/GUIDE.md`: Concise Chinese guide (Mermaid flowchart, simplest commands, parameter table, core concepts, 7 invalidity redlines, 4 self-audit commands, and real PASS/FAIL run outputs).
- `bench/capacity/tools/`: Byte-identical copies of `OpenLoopLoadGen.java`, `NullHttpServer.java`, `DrainBenchLauncher.java`.

---

## 5. Git, Worktree, Archive & Pending Verification Items

- **`main` / `origin/main`**: Untouched at `ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce`; PR #7 remained closed unmerged; PR #8 remains open draft coordination-only (never merged).
- **Worktree & Branch**: Dedicated worktree on `feat/lean-closeout-1231` (`3a3921eba9270cb0548584c9d4f722d7a8c40cbb`) kept clean and intact pending Owner HOLD resolution; 4 temporary fetched `lean-1230-*` tags removed from main repo; all rebuildable `/tmp` files & isolated `ve-cap-bench-*` Docker containers/volumes cleaned (`0` stray); 3 prior immutable archives re-verified intact; unrelated services untouched.
- **Unverified / Pending Items**:
  1. **Dot Independent Review**: Pending independent verification of `3a3921e` bundle, 455-file `CLOSEOUT-1231-SHA256SUMS.txt`, Maven `90/90 ×2` / `6/6 ×3` / `14/14` logs, and 27-round capacity raw data.
  2. **Owner HOLD Decision on Metric A (`HTTP 30k 3/3`)**:
     - **Option 1 (Recommended)**: Accept `3a3921e` with honest verified 3/3 numbers (**HTTP 26k 3/3**, **Sustained 26k 3/3**, **Pure Drain 500k 3/3**, transparently noting HTTP `28k` 2/3 & `30k` 3/6 boundary jitter with 27/27 zero-error conservation) and authorize clean integration into `main` + worktree cleanup.
     - **Option 2**: Authorize same-host `ccba330` A/B control or WSL2 clock-stability isolation before deciding `main` integration.
     - **Option 3**: Keep `main` at V2.2 (`ff5aedd`) and archive `feat/lean-closeout-1231` without merging.
  3. **Notion Spec Update**: No Notion MCP/CLI/plugin is installed in this environment; ready-to-paste Notion update block (preserving historical records & original resume snapshot) delivered directly in the final report.

---

## Final Closeout Update (`2026-12-31`, Owner Decision Executed)

- **Status**: **`COMPLETED_AND_INTEGRATED_TO_MAIN`** (Owner lifted HTTP 30k 3/3 HOLD under Option 1; Dot offline independent evidence audit confirmed on PR #8 `7604d1c`, 455/455 hashes, bundle `507d1724...`, Maven 90/90×2 / 6/6×3 / 14/14 / 20/20 logs, and 27 non-warmup rounds / 14,158,179 orders — noting Dot's verification is offline evidence review, not an independent live rerun).
- **No New Benchmarks / No Business Code Changes / No Resume Overwrite**: Strictly obeyed.
- **Main Integration (Non-Destructive 2-Parent Merge + Honest README Update)**:
  - Merge Commit on `main`: `19f20ac6c94982770c81a14872d84a80fc573b6a` (`HEAD^1 = ff5aedd2d31f81d969f21cdd1ad0b8ea1dbdb3ce`, `HEAD^2 = 3a3921eba9270cb0548584c9d4f722d7a8c40cbb`)
  - Final `main` / `origin/main` HEAD: **`3220c94f09a457b2cf1ff0ee77531f047879f514`** (`https://github.com/xiaolebao516/voucher-engine/commit/3220c94f09a457b2cf1ff0ee77531f047879f514`)
  - Zero-Drift Verification on `main`:
    - `git diff 9ea5b94..3220c94 -- src pom.xml` -> **empty** (exact reliability business code & tests preserved byte-for-byte)
    - `git diff 3a3921e..3220c94 -- bench/capacity` -> **empty** (exact teachable benchmark tool, 20/20 tests & Chinese `GUIDE.md` preserved)
    - `git diff ff5aedd..3220c94 -- experiments` -> **empty** (all historical `experiments/capacity-1229/` & `experiments/p0-verify-20261211/` preserved untouched)
    - Post-merge sanity on `main`: all 20 relative links in `README.md` verified, `bench/capacity/test_run_capacity_bench_fail_closed.py` **20/20 PASS**, offline `mvn -o -DskipTests package` PASS, zero-side-effect `--dry-run` PASS.
- **Honest Final Verified Metrics Published in `README.md` (`3220c94`)**:
  - HTTP 15s: verified 3/3 tier **`26,000 req/s`** (`25,990.29/s`, `http_p99 = 26.51 ms`); boundary probes `28k` **2/3**, `30k` **3/6** (27/27 completed rounds / `14,158,179` orders 100% recon PASS);
  - Sustained 30s: verified 3/3 tier **`26,000 req/s`** (`window_db_tps = 25,821.97 TPS`, `http_p99 = 28.32 ms`, `db_catchup = 0.933 s`);
  - Pure MQ Drain (500k): verified 3/3 **`89,745.61 total / 97,028.19 steady (10–90%) TPS`**;
  - Production default retains `seckill.rate-limit.enabled=true`; Pending rollback guard explicitly documented as 7-day TTL (not permanent idempotency).
- **Cleanup & Archive Verification**:
  - Dedicated temporary worktree and branch `feat/lean-closeout-1231` safely removed (`git merge-base --is-ancestor` verified, clean status verified);
  - Main repository clean on single `main` worktree (`3220c94`), tags restored (`archive/voucher-branches-20261223`), zero stray benchmark Docker containers/volumes or `/tmp` artifacts;
  - Self-contained verified Git bundle (`507d1724...`), 455-file checksum manifest (`CLOSEOUT-1231-SHA256SUMS.txt`), and all 3 prior historical archives preserved intact.
- **Remaining Handoff Items**:
  - **Notion Sync**: No Notion write integration available in this session; ready-to-paste final Notion state block with fixed `main` (`3220c94`) links provided in session reply for Dot to sync.
  - **PR #8 Closeout**: Draft PR #8 remains OPEN / unmerged for Dot confirmation and closeout.
