# Voucher Initial Order Path Closure: Durable Pending Intent, Auto Recovery & Quiescent CAS Reconciliation

- **Date**: 2026-12-14
- **Code Branch**: [`perf/p0-mq-publisher-and-bucket-fix`](https://github.com/xiaolebao516/voucher-engine/tree/perf/p0-mq-publisher-and-bucket-fix)
  - [`08a4508`](https://github.com/xiaolebao516/voucher-engine/commit/08a4508198564335dd4a06f25e6bf57288b1ab54) — Durable Redis `seckill:pending:{v}` written inside `seckill.lua` + `PendingOrderTracker` + `SeckillPendingRecoveryTask` + `SeckillReconciliationTask` + `POST /api/voucher/{id}/reconcile` + 6 `@SpringBootTest` cases.
  - [`e57226b`](https://github.com/xiaolebao516/voucher-engine/commit/e57226b7a2d510e48fabb863df631d3934281e47) — Fast-path tuning switching `seckill:pending:{v}` from `ZSET (ZREM 500/50ms)` to `O(1)` Redis `HASH (HSET + HDEL 100/20ms + HSCAN + HLEN)`.
- **Full Evidence Branch**: [`report/p0-openloop-fix-ladder-20261213`](https://github.com/xiaolebao516/voucher-engine/tree/report/p0-openloop-fix-ladder-20261213) (`38c1625`, Section 5 of `REPORT.md`, `evidence/v3_pending_recovery/`).

## Summary of Closure (Zero Reliability Relaxation)

1. **Both gaps confirmed in `88a3d7f` and closed**:
   - **Link 1 (Durable Recovery Basis)**: `orderId` generated pre-Lua; `seckill.lua` atomically performs `DECR + SADD + HSET seckill:pending:{v}` inside the same Redis AOF invocation (0 extra hot-path RTT); `PendingOrderTracker` batches `ConfirmCallback(ack=true)` cleanups via lock-free queue (`HDEL 100 / 20ms`).
   - **Link 2 (Safe Retry or Compensation)**: `SeckillPendingRecoveryTask` checks MySQL first (already persisted → `HDEL`), safely re-publishes missing orders with the exact original `orderId`, or executes atomic `seckill_rollback.lua` once retries are exhausted / voucher offlined & confirmed absent in DB.
   - **Link 3 (Final Reconciliation)**: `SeckillReconciliationTask` + `POST /api/voucher/{id}/reconcile` guarded by a 5-layer quiescence check (`quietWindow`, `HLEN pending == 0`, 6 MQ queues `== 0`, pending `REDIS_REFUND == 0`, post-scan watermark re-check) repairs `redisOnly`/`dbOnly` sets and executes CAS Lua `seckill_reconcile_stock.lua`.
2. **Verification on Final Hash Commit `e57226b`**:
   - **Maven Full Suite**: **59/59 PASS** (`0` failures/errors).
   - **Live F1 (`rabbitmqctl close_connection` mid-2k QPS)**: `17` ambiguous NACKs → `4` auto-republished + `17` DB-cleared; **`confirmed_missing_in_db = 0` (`24,000/24,000`), `redis_only_stranded_users = 0`, `db_only_oversell_users = 0`, `stock_gap = 0`, `pending = 0`, `/reconcile consistentAfter = true`**.
   - **Live F2 (`docker kill -s SIGKILL app` mid-4k QPS + restart)**: `426` durable MQ msgs + `113` Redis AOF pending entries preserved while dead; healthy in `7.58s`, auto-converged in `8.20s` (`87` republished, `113` DB-cleared, including `4` pre-response SIGKILL victims); **`db == redis == 15,255`, `confirmed_missing_in_db = 0`, `redis_only_stranded_users = 0`, `stock_gap = 0`, `pending = 0`, `/reconcile consistentAfter = true`**, post-restart `500/500` smoke PASS.
   - **Fast-Path Zero-Regression (QPC Calibrated, `4/250/500`, MySQL dual-1 + Redis AOF + MQ confirm)**:
     - `20k × 30s` (`600,000` orders): `ZSET → HASH` eliminated all `41` drops (`41 → 0`), **`written/accepted = 20,028 QPS`, `0 err/drop`, `persist_slope = 19,059 TPS`, `HTTP P50 = 1.2ms / P95 = 12.2ms / P99 = 44.2ms`, `4/4 PASS`, `pending = 0`**.
     - `18k × 45s` (`810,000` orders): **`written/accepted = 18,595 QPS`, `0 err/drop`, `inject_tps = 18,539 TPS (99.70%)`, `db_drain = 0.158s`, `mq_ready_max = 0`, `HTTP P50 = 1.1ms / P95 = 7.1ms / P99 = 27.5ms`, `4/4 PASS`, `pending = 0`**.
     - `S1–S5` Multi-Scenario Regression: **5/5 PASS**, `0` MySQL deadlocks, `redis_pending_hlen = 0`.
