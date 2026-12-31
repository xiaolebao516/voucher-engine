# Pending Retry Cleanup Fix & RabbitMQ SIGKILL Verification (`VOUCHER-RETRY-CLEANUP-1231`)

> **Channel Status**: Dedicated report-only Draft PR #9 (`report/voucher-real-faults-1231`). **DO NOT MERGE.** Original `RESULT-FEED-REAL-FAULTS-1231.md` (`5852c1e`) is preserved untouched.  
> **Verification Status**: **Leader self-test & self-audit complete; pending independent review by Dot & Owner acceptance before any merge.**  
> **Baseline**: `main = origin/main = 3220c94f09a457b2cf1ff0ee77531f047879f514` (untouched).  
> **Candidate Commit**: `fe515e3e02c85c1a0a4016fb43238b67c2ebc509` (branch `fix/retry-cleanup-1231`, preserved in verified Git bundle + patch; candidate JAR SHA256 `cfbbb3272958e84087af522734a724e41b6d4b419b4eb8e70ebd1529e5896c51`).  
> **Integrity Pledge**: Minimal single-issue fix only; zero piggyback optimizations, zero architecture/business expansion, zero changes to `main` or resume; all 6 previous raw volumes (`191421`, `191642`) and new candidate volumes (`205357`) preserved intact (`no down -v`).

---

## 1. Root Cause & Minimal Atomic Fix

### Root Cause
In `3220c94`, two threads concurrently mutate `seckill:pending:{voucherId}` (`P`) and `seckill:pending:retry:{voucherId}` (`R`):
1. **Forward race (Exp B's 21 residual entries)**: `SeckillPendingRecoveryTask` increments `R[m]` and updates `P[m]` backoff; then `PendingOrderTracker.flushVoucher()` (`PendingOrderTracker.java:132`) executes `HDEL P m` **only**, leaving `R[m]` orphaned until its 7-day TTL expires.
2. **Reverse race (resurrection)**: `SeckillPendingRecoveryTask` scans `P[m]` via `HSCAN`, checks MySQL (not yet committed) or runs `RabbitQueueInspector.inspect()`; meanwhile `PendingOrderTracker.flushVoucher()` clears `P[m]` upon Broker Confirm ACK; then `SeckillPendingRecoveryTask` unconditionally executes `HINCRBY R m 1` + `HSET P m backoff` (or `HSET P m backoff` on defer), **resurrecting already-cleared `P[m]`** and creating orphan `R[m]`.

### Minimal Fix (`fe515e3e02c85c1a0a4016fb43238b67c2ebc509`, 4 prod files + 1 test file)
Both operations are serialized inside Redis's single-threaded Lua engine using two tiny scripts loaded via `LuaScripts.loadLong(...)` (`StaticScriptSource`, zero jar-stat lock contention):
1. **`src/main/resources/lua/seckill_pending_clear.lua` (13 lines)**: Atomically executes `HDEL KEYS[1] ARGV...` (`P`), and only if `EXISTS KEYS[2] == 1` (`R`), executes `HDEL KEYS[2] ARGV...`.
   - Used by `PendingOrderTracker.flushVoucher()` (`+8/-1` lines) and `SeckillPendingRecoveryTask` (`committedMembers` & `extraCommitted`).
2. **`src/main/resources/lua/seckill_pending_backoff.lua` (21 lines)**: Atomically checks `HEXISTS KEYS[1] ARGV[1]`:
   - If `0` (already cleared by Confirm ACK): **never resurrects `P[m]`**, defensively cleans `R[m]` if `R` exists, and returns `0` (recovery skips `republishOrder` / defer).
   - If `1` (still needs recovery): optionally executes `HINCRBY R m 1` + `EXPIRE R 7d` (`ARGV[3]=='1'`) and updates `HSET P m nextTs`.
   - Used by `SeckillPendingRecoveryTask` (`+47/-20` lines) in Branch C (before `republishOrder`), Branch D1 (MQ-unsafe defer), and Branch D3 (tombstone race defer).

### Why Every Interleaving Is Safe & Zero-Leak
- **Linearization 1 (`backoff` before `clear`)**: `backoff` sees `HEXISTS P == 1` → updates `R[m]` & `P[m]`; `clear` atomically deletes BOTH `P[m]` and `R[m]` →终态 `0 / 0`.
- **Linearization 2 (`clear` before `backoff`)**: `clear` atomically deletes `P[m]` & `R[m]`; `backoff` sees `HEXISTS P == 0` → skips `HINCRBY` / `HSET` / `republishOrder` → 终态 `0 / 0`, **zero resurrection**.
- **Unrelated active retries ("不误删有效重试")**: `clear` passes ONLY the exact confirmed members in `ARGV`, leaving all unconfirmed `P[m_active]` and `R[m_active]` untouched.
- **Redis transient failure & duplicate calls**: `PendingOrderTracker` keeps its existing catch/bounded-requeue loop; retrying `seckill_pending_clear.lua` is 100% idempotent; if memory queue is lost (e.g., crash), `SeckillPendingRecoveryTask` verifies MySQL and atomically clears both `P` and `R`.

### Performance-Path Overhead Analysis
- **HTTP hot path (`VoucherOrderServiceImpl`)**: `0` changes, `0` extra RTTs.
- **ConfirmCallback thread (`PendingOrderTracker.markConfirmed`)**: `0` changes (still O(1) lock-free queue offer).
- **Background flusher (`PendingOrderTracker.flushVoucher`, 100-item / 20ms batches)**: Still **1 single Redis RTT** per batch (`EVALSHA` instead of `HDEL`). In normal traffic where `seckill:pending:retry:{v}` does not exist, Lua executes `HDEL` + one O(1) `EXISTS` (`= 0`) → **zero extra `HDEL`, zero extra AOF bytes**.
- **Recovery path (`SeckillPendingRecoveryTask`, off hot path)**: **Reduces** Redis RTTs (`committedMembers` `2 → 1` RTT; retry backoff `3 → 1` RTT).

---

## 2. Deterministic Before-vs-After Race Tests & Full Regression

### Targeted Race Suite (`PendingRetryCleanupRaceTest.java`, Real MySQL 8.0 + Redis 7 + RabbitMQ 3.13)
| Test Case | Baseline `3220c94` (`01_baseline_race_repro.log`) | Candidate `fe515e3` (`02_candidate_race_pass.log`) | What It Proves |
| :--- | :---: | :---: | :--- |
| 1. Recovery `HINCRBY` → late Confirm ACK flush | **FAIL** (`retry` expected `0`, was `1`) | **PASS** (`pending=0, retry=0`, DB `1/1`) | Exact Exp B 21-entry leak reproduced & fixed |
| 2. Reverse interleaving (Branch C): Confirm ACK during `HSCAN`/DB check | **FAIL** (`pending` resurrected `1`) | **PASS** (`pending=0, retry=0, republished=0`) | Never resurrects already-cleared pending or leaks retry |
| 3. Reverse interleaving (Branch D MQ guard): Confirm ACK during `inspect()` | **FAIL** (`pending` resurrected `1`, `retry=5`) | **PASS** (`pending=0, retry=0, deferred=0`) | MQ-guard defer never resurrects cleared pending |
| 4. Active retry preservation (confirmed + active retry in same voucher) | **FAIL** (confirmed `retry` leaked `1`) | **PASS** (confirmed cleared, active `retry=3→4→commit→0`) | Never deletes unrelated active retries still needing recovery |
| 5. Redis transient flush failure requeue + lost-queue DB fallback | **FAIL** (`retry` expected `null`, was `2`) | **PASS** (requeue clears both; DB fallback clears both) | Crash/network failure recovers cleanly without leak |
| 6. Duplicate confirm idempotency + 60-order 2-thread real-Redis stress | **FAIL** (`retry` leaked `1`) | **PASS** (`pending=0, retry=0` post-stress) | Duplicate calls idempotent; real concurrent interleaving zero-leak |
| **Summary** | **6 run, 6 FAIL, 0 errors** | **6 run, 0 FAIL, 0 errors** | Deterministic before-vs-after closure |

### Full Project Regression Suite (`mvn -B -o -DreuseForks=false`, `TZ=Asia/Shanghai`)
- **Clean Isolated Run (`03_candidate_full_mvn_test_clean.log`)**: **`96 run, 0 FAIL, 0 errors, 0 skipped` (`BUILD SUCCESS`)**.
- **Environment Transparency Note**: An initial run without `-e TZ=Asia/Shanghai` and `-DreuseForks=false` (`03_candidate_full_mvn_test.log`) hit 6 test-env failures (UTC 8h offset on `DATETIME(0)` assertions + Spring `ContextCache` keeping prior class consumers live across classes); a second run reusing the same ephemeral IT Redis container (`03_candidate_full_mvn_test_isolated.log`) hit the 7-day `seckill:rollback:{fixedOrderId}` guard left by run 1 on 4 hardcoded test orderIds; flushing the ephemeral IT Redis container gave clean `96/96 PASS`. All 3 raw logs are retained in the local archive.

---

## 3. Real Middleware Fault Retest: 2k QPS × 45s RabbitMQ SIGKILL (`fe515e3`) -> **`PASS`**

Same hardware, same MySQL double-1 / Redis AOF `everysec` / RabbitMQ 9 durable queues / all reliability tasks enabled / 2k QPS × 45s open-loop traffic (`10,000/10,000` warmup PASS), using **new isolated volumes** (`ve-fault1231-b-205357-{mysql,redis,mq}-vol`; all 6 previous raw volumes untouched):

| Metric / Gate | Previous Baseline `3220c94` (Exp B) | Candidate `fe515e3` (Exp B Retest) |
| :--- | :--- | :--- |
| **Strict Harness Verdict** | **`FAIL`** (`pending_not_empty(pending=0,retry=21)`) | **`PASS`** (`integrity_failures = []`) |
| **Target Container & Fault Hit** | `ve-fault1231-b-mq`, `SIGKILL` (`ExitCode=137`), `8.034s` outage, same ID & volume | `ve-fault1231-b-mq` (`19171ed2e496...`), `SIGKILL` (`ExitCode=137`), **`8.033s`** outage (`t=10.180→18.213s`), same ID & volume (`ve-fault1231-b-205357-mq-vol`) |
| **HTTP Traffic (`90,000` slots)** | `62,128` success + `27,872` pending, `0` 5xx/timeout/uncertain, `unissued=0` | **`61,127` success + `28,873` pending**, **`0` 5xx/timeout/uncertain**, `unissued=0` (`disp_p99=0.09ms`) |
| **Fault-Hit Proof** | `PUBLISH_INCOMPLETE=27,872`, `NOT_CONFIRMED=69`, `2,328` redelivered, `REPUBLISH=28,722` | `PUBLISH_INCOMPLETE=28,873`, `NOT_CONFIRMED=66`, **`1,600` durable redelivered** (`406+403+396+395`), `REPUBLISH=29,707`, `CLEARED=156` |
| **HTTP 200 Recovery (`docker start` → 1st `"抢券成功"`)** | `+5.847s` (`t=24.055s`) | **`+6.436s`** (`t=24.649s`, broker healthy `t=25.271s`) |
| **DB 90k & Full Convergence** | DB 90k `+21.00s` (`t=66.513s`); strict `drain_converged_t_s = null` (timed out 240s on `retry=21`) | DB 90k **`+17.91s`** (`t=63.347s`); timeline all-zero **`+23.72s`** (`t=69.162s`); strict **`drain_converged_t_s = 70.01s` (`+24.57s`)** |
| **1-to-1 Per-Request Audit** | `90,000/90,000` exact `status=0`, `0` tombstones/dup/oversell | **`90,000/90,000`** (`61,127` exact `oid` + `28,873` recovered) `status=0`, **`0` tombstones/dup/oversell** |
| **Stock (16 Buckets) & User Set Parity** | `110,000 == 110,000`, SHA256 `8b82e117...` | **`110,000 == 110,000`** (`16/16` buckets), exact user SHA256 **`8b82e117...`** |
| **Pending / Retry / 9 Queues / DLQ** | `pending=0`, **`retry=21`**, `9/9=0`, `DLQ=0` | **`pending=0`**, **`retry=0`**, **`9/9 durable queues=0`**, **`DLQ=0`**, `local_msg=0` |
| **Read-Only AOF Replay (`retry` lifecycle)** | `HINCRBY=18,098`, `HDEL=20,984`, **`rem=21`** | **`PEAK_RETRY=11,197` (`t=52.442s`)**, **`HINCRBY=18,107`**, **`HDEL=20,908`**, **`rem=0`** |

> **Why this is NOT accidental**: Deterministic race suite `PendingRetryCleanupRaceTest` proved **both** forward & reverse interleavings directly against real Redis/MySQL/MQ (`6/6 FAIL → 6/6 PASS`), and the live candidate RabbitMQ SIGKILL run exercised `18,107` `HINCRBY` operations (`peak retry = 11,197`) and converged strictly to `pending = 0, retry = 0` in `24.57s` post-traffic.

---

## 4. Candidate Preservation, Artifacts & Cleanup State

### Committed in PR #9 (`experiments/retry-cleanup-1231/`)
- `experiments/retry-cleanup-1231/RETRY-CLEANUP-1231-ROLLUP.json` (SHA256 `cf9c48a521d2cb092fe11103e12d77c8c68d427a4322fc22b5bec6c7a1d14820`)
- `experiments/retry-cleanup-1231/RETRY-CLEANUP-1231-SHA256SUMS.txt` (**50/50** local archive files verified, SHA256 `a568f31933d32b34c0f79d295dcac223b75befef9c079961c0b32dc4f4e841be`)
- `experiments/retry-cleanup-1231/fe515e3-retry-cleanup.patch` (SHA256 `4aeaf8beec68529422ee533d60ffa8d1e071e2e8a2a04aa033966492ee70f91b`)
- `experiments/retry-cleanup-1231/exp_b_candidate_verdict.json` & `exp_b_candidate_env_manifest.json`

### Local Complete Raw Archive (50/50 Verified Files, Not Pushed Due to Raw Log/TSV Size)
- Verified Git bundle `voucher-retry-cleanup-1231-fe515e3.bundle` (SHA256 `626064d8a8b7c003ff7549ad84f4a5a959f763c9f2b25cd9118b0dcfaa670724`, verified via `git bundle verify` + real clone fetch recovery to `fe515e3e02c85c1a0a4016fb43238b67c2ebc509`).
- Recovery command: `git fetch <bundle> refs/heads/fix/retry-cleanup-1231:refs/heads/fix/retry-cleanup-1231`.
- Raw Maven logs (`01_baseline_race_repro.log`, `02_candidate_race_pass.log`, `03_candidate_full_mvn_test*.log`, `04_candidate_package.log`) + full 37-file `exp_b_rabbitmq_stop_candidate/` (`SHA256SUMS.txt` SHA256 `3b92bcb7c1812a8da7d18b38af3d379864ba62b2674c4fc04d22455519c6070c`, 37/37 OK) + console log.
- **Worktree & Host Cleanup**: Candidate worktree & temporary branch `fix/retry-cleanup-1231` removed cleanly after bundle verification; main repo clean on `main = origin/main = 3220c94f09a457b2cf1ff0ee77531f047879f514`; zero leftover test containers; all 6 previous volumes (`191421`, `191642`) and candidate volumes (`205357`) preserved intact.

---

## 5. Unverified / Pending Items
1. **Independent Review & Owner Decision**: Pending Dot independent audit of the 50 local raw files, Git bundle/patch, and PR #9 report, followed by Owner approval to integrate `fe515e3` into `main`.
2. **Redis SIGKILL Retest on `fe515e3`**: Not re-run in this round (Owner scoped live retest strictly to RabbitMQ SIGKILL; Redis SIGKILL path passed on `3220c94` and the fix only adds atomic `retry` cleanup in `PendingOrderTracker` / `SeckillPendingRecoveryTask`, already unit/integration tested with Redis failure simulation).
3. **Peak-TPS Re-benchmark**: Explicitly out of scope (`0` hot-path HTTP/Lua changes; steady-state flusher remains 1 Redis RTT/batch with O(1) `EXISTS` no-op when `retry` key absent).
