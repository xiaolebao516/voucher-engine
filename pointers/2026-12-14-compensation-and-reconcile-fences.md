# Voucher Race-Condition Audit & Linearizable Fencing Fixes (`a5755ed`)

- **Date**: 2026-12-14
- **Code Commit**: [`a5755ed`](https://github.com/xiaolebao516/voucher-engine/commit/a5755ed4516a3fbcff68d32bd0c813d33261aac2) on [`perf/p0-mq-publisher-and-bucket-fix`](https://github.com/xiaolebao516/voucher-engine/tree/perf/p0-mq-publisher-and-bucket-fix)
- **Full Evidence**: [`report/p0-openloop-fix-ladder-20261213`](https://github.com/xiaolebao516/voucher-engine/tree/report/p0-openloop-fix-ladder-20261213) (`REPORT.md` Section 6 + `evidence/v4_race_fences/`).

## Both Code-Audit Findings Confirmed & Closed

1. **Compensation Race (late/unacked/`retry.30s` MQ consumption after Redis rollback)**:
   - Confirmed real in `e57226b`.
   - Fixed with **2 linearizable layers**: (a) lag-aware deferral gate checking all order-pipeline queues' `ready + unacked` via `RabbitQueueInspector` + `inFlightOrderBatches`; (b) atomic InnoDB `status = 4` cancelled tombstone (`INSERT IGNORE INTO tb_voucher_order ...`) executed *before* `seckill_rollback.lua` — serializing compensation vs. late MQ delivery on `PRIMARY KEY (id)` with 0 extra hot-path SQL.
2. **Reconciliation Race (only 3 queues `ready` checked; non-atomic window + mid-flight `redisStockMidStr` re-read)**:
   - Confirmed real in `e57226b` (and earlier doc overstatement of 6 queues corrected).
   - Fixed with: (a) `RabbitQueueInspector` checking **all 6 queues** (`create`, `retry.5s`, `retry.30s`, `dlq`, `delay`, `timeout.dlq`) for **both `ready` and `unacked`** via AMQP + RabbitMQ Management API (`fail-closed` if Management unreachable, default `quiescence-ms: 6000` > 5s stats interval); (b) zero-AOF optimistic Redis Fence Token (`seckill:reconcile:fence:{v}`) checked read-only via `EXISTS` in all 4 mutating Lua scripts (0 writes / 0 AOF bytes when idle, atomically shattered on any concurrent mutation across any node, ABA-immune); (c) single-script `seckill_reconcile_apply.lua` enforcing `fence + pending==0 + stock==redisStockBefore` atomically.

## Verification (`a5755ed`)
- **Maven Suite**: **63/63 PASS** (including 4 new adversarial tests #7–#10 proving zombie MQ fencing, `retry.30s` deferral, `order.delay.queue` `ready=0 & unacked=1` blocking, and mid-scan concurrent traffic + ABA fence abort).
- **Live F1 & F2 Auto-Recovery**: Both **PASS** (`0` missing confirmed, `0` stranded, `0` oversell, `0` stock gap, `pending=0`, all-6-queue `/reconcile consistentAfter=true`).
- **Fast-Path Zero-AOF Proof**: `20k × 30s` `redis_aof_delta = 25.20 MiB` (0 extra bytes vs `25.96 MiB`), `Redis CPU 0.58/0.89c`, `persist_slope = 19,012 TPS`, `4/4 PASS`; `18k × 45s` (`810k/810k`, `0` err/drop): `inject_tps = 17,609 TPS (persist_slope 17,661 = 99.99%)`, `HTTP P99 = 25.1ms`, `tomcat_busy_max = 34`, `db_drain = 0.157s`, `0` row-lock waits, `4/4 PASS`.
