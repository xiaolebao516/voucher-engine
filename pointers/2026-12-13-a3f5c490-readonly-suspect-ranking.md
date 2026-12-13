# Voucher Pointer (2026-12-13) — a3f5c490 Read-Only Suspect Ranking (No Load, No Stack)

**Status: DIAGNOSTIC_ONLY. No stack started, no preflight, no load sent, no Fin / original-stack cleanup, restart or config change. Frozen v8 unchanged. Everything below is static code fact or existing-evidence re-read; none of it is causal proof.**

- **Governing rulings**: Neon 19:33 (`#issuecomment-7671421917`, hold while Fin residue is non-zero and thresholds unchanged) and the 20:17 review of frozen v8 (`3cec61b`), which keeps v8 and its exact unclosed items until real-machine conditions are restored.
- **Scope**: read-only comparison of frozen business code `a3f5c490` against evidence already on disk. No new report on already-published sections (`SECTION_3500_30S`, `SECTION_3500_SUPPLEMENT`, `SECTION_4000_30S`, `SECTION_1401_PROFILE`); only what those do not contain.
- **Material identity**: business `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`, `app.jar` `347c2082a35796c3d3ad7fecc10eea768c523b31fccd0b3052d37edf185d0fb9`, gate `0ec9ecb4…`, qpc `c67dcf98…`, client `978e13bc…`, frozen diag sampler `d9100808…`.

## 1. Suspect strength, in order

**MQ channel / confirm — strongest static suspect, and the only one with a same-app runtime failure.**

- Single AMQP connection (`connections_opened_total=1`), no `spring.rabbitmq.cache.channel.size` anywhere in the jar → `channelCacheSize=25`; publish path is `RabbitTemplate.convertAndSend` at `VoucherOrderServiceImpl` line 143, inside try/catch that rolls back Redis stock on throw.
- Same-app runtime failure exists: 233 `AmqpResourceNotAvailableException: The channelMax limit is reached`, in **two distinct failure sites**, both at bare-channel creation rather than at confirm:
  - **82** on Tomcat request threads, `getChannel → getCachedChannelProxy → createBareChannel → doCreateBareChannel → SimpleConnection.createChannel` (cache miss on the publish path), each followed by the rollback log;
  - **151** on `rabbitConnectionFactory<NNNN>` threads inside the async `CachedChannelInvocationHandler.lambda$returnToCache$1` confirm-reset task, whose `waitForConfirms` proxy needs a channel that cannot be created.
- **Correction to published text**: the four app logs on disk are identical (8,095 lines each) and contain **no** `:27` timestamp; the last timestamped line is `:26.530`. All 233 occurrences are therefore bounded by `04:20:26.202–04:20:26.530Z` (≤328 ms), not `:27.035` with "5 at :27". The 151 async entries carry no timestamp of their own and only inherit position in the file.
- Corroboration, all published separately: `published`/`confirmed` reset 5× in the 4k window (channels repeatedly rebuilt), `channel_sum` 31 → 511/563 → stepwise decay, 0 `[ALERT]` / 0 `WARN` in the whole log (so no SECKILL nack and no return fired — consistent with failure *before* publish, not after).
- **Boundary**: this burst is the 04:20 warm-up, 73 min before the 3.5k window and 79 min after the 4k window. No log covers any measured window. It proves the mechanism is reachable in this app; it does not prove it operated during 3.5k/4k.

**Tomcat worker pool — weak, measured, still unresolved.**

- `exec_n` stops at exactly 200 = Spring Boot default `maxThreads`, `application.yml` has no `server.tomcat.threads.*` / `max-connections` override; threads 160 → 1,044, Tomcat exec +190. Published `SECTION_3500_SUPPLEMENT` already corrects `exec_n=200` to a high-water mark, not busy-ness; that correction stands and is not repeated here.
- What is still missing is the only thing that would separate "200 threads blocked in publish" from "200 threads blocked elsewhere": thread stacks during queuing.

**ID lock — weak, but it does exist and the published exclusion overstates the case.**

- Bytecode of the frozen jar: `cn.hutool.core.lang.Snowflake.nextId()J` has access `0x0021` = `ACC_PUBLIC|ACC_SYNCHRONIZED` (one global monitor per `Snowflake` singleton); `nextIdStr()` is not synchronized; `IdUtil.getSnowflakeNextId` is a static (acc `0x0009`) wrapper onto that singleton. The seckill path calls exactly this at the point where it mints the order ID.
- `SECTION_1401_PROFILE` says "排除应用内锁（高置信）" on the basis that `seckillByRedis` itself contains no `synchronized`/`ReentrantLock`/`Semaphore`. That is true of the method body but **not** of its callees — the Snowflake monitor is inside the call.
- Why it is still weak: it guards a counter increment, and the independent Snowflake-ordering bound already published (`SECTION_3500_SUPPLEMENT`, `88fac8c5` analysis) puts ≥284.00 ms of the 384.67 ms mean **before** ID generation and only ~51.91 ms after. A monitor on a counter cannot manufacture 0.6 s on its own.

**Redis — weak, and the historical global lock is already gone.**

- `LuaScripts` uses `setScriptText`, so the old `DefaultRedisScript.getSha1()` global `ReentrantLock` path is not in play at `a3f5c490`; stock deduct is one Lua with 4 `redis.call`.
- In-window Redis CPU 0.21–0.42 core-s/s in both 3.5k and 4k; the 2k point executes the same Lua at 1.0–1.6 ms p50. Not a 4k-specific new cost.

**Spring AMQP / amqp-client internals — neutral, not a suspect of their own.**

- Bytecode: `getChannel` / `createBareChannel` / `doCreateBareChannel` / `CachedChannelInvocationHandler.returnToCache` / `ChannelCachingConnectionProxy.createChannel` / amqp-client `AMQConnection.createChannel` / `ChannelManager.createChannel` are all **non-synchronized**. So there is no application-level lock to blame; the serialization is the single connection's shared channel-creation path plus the broker round trip. This supports the MQ row above rather than adding a suspect.

## 2. Why the gate cannot score 3.5k/4k (two independent reasons)

1. **Replay rejects drop traces.** Frozen `openloop_qpc.replay()` raises `ValueError("no actual write for completion or lane saturation")` whenever a completion/drop slot has no preceding `w`. Lane-saturation drops never write, so any trace with drops is rejected by construction — both 3.5k (1,517 drops) and 4k (18,673 drops) return `INCONCLUSIVE_MISSING_EVIDENCE` with every measurement block absent. This is a client-trace schema mismatch, not a service verdict.
2. **The app-telemetry attribution block has no producer at all.** `_attribute_bottleneck_clue` reads `app_cpu_pct_max`, `db_cpu_pct_max`, `redis_cpu_pct_max`, `tomcat_busy_ratio_max`, `hikari_pending_max`, `db_row_lock_waits_delta` out of the `inject_samples` rows. The only writer of those rows is the gate's own `_sample_db_and_mq()`, which emits `db_orders`, `mq_ready`, `mq_unacked`, `mq_messages` and read latencies — nothing else. The frozen `diag_sampler.py` contains no reference to `8082` / `actuator` / `prometheus` / `tomcat_busy` / `hikari_pending` / `app_cpu` at all. So those six fields are `None` in **every** run, and for any verdict that reaches the block it must return `UNATTRIBUTED_INSUFFICIENT_TELEMETRY`.

This is stronger than the already-published "`application-observability.yml` was never activated": activating the profile would still not help, because no collector ever reads it.

## 3. Missing runtime evidence (unchanged, not backfillable)

- 1 s `rabbitmq_channels_opened_total` / `closed_total` deltas. The sidecar's `PROM_KEYS` omits both; the only counter file in the tree is a flat idle series (`122,594` / `122,563`, byte-identical across 31 samples over 5 min 03 s). No in-window channel-open rate exists anywhere and it cannot be reconstructed.
- `jcmd Thread.print` during 4k queuing and `jstat -gcutil`. The production image is JRE-only; this is exactly what the frozen JDK-17 diagnostic stack was built for, and it is held.
- Any app log covering a measured window. The logs on disk hold only startup plus the 04:20 burst.
- A run in which the six attribution fields actually have a producer.

## 4. Newly confirmed unclosed items in the frozen v8 materials (read-only; no script changed, no new review round)

Recorded so the exact unclosed list is not lost. None of these change the HOLD; none needs action until real-machine conditions are restored.

1. `diag_reconcile.py` derives `uncertain_zero` / `failed_zero` from line counts of possibly-absent `uncertain_p*` / `failed_p*` files, so a missing file records 0 = PASS instead of UNVERIFIED — while the gate treats a client-file count mismatch as `INCONCLUSIVE`. Contradicts the module's own "missing input is never PASS" contract.
2. `diag_reconcile.py` lists the gate's `after-redis.tsv` as a required input (its absence blocks PASS) but never parses it: the DB and MQ both have a `gate_vs_audit_*` cross-check, Redis has none, so two required Redis observations can disagree silently.
3. `EXECUTION_CHECKLIST.md` §4.3 / §8.7 run an in-container `ps` residue check against all four containers, but the diag MySQL image is `mysql:8.0`, which ships no `ps`; the loop prints `0` from a failed observation and the "all four must be 0" rule then reads as clean. Violates the checklist's own "failed probe is never 0" rule.
4. `EXECUTION_CHECKLIST.md` §6.1 guards only `out/diag_4k15` as a fresh directory, while the sampler is pointed at `out/step_4000_diag15/timing.json`; a surviving step dir is adopted as authoritative (`timing.json(authoritative)`, no mtime check) and the gate then refuses to rewrite it, so stale `after-*` / `timing` / `qpc` could be reconciled as this run's.

## 5. Standing

Nothing here is causal proof, and nothing here was produced by touching a running service: no stack started, no preflight, no load, no exec into Fin or the original stack, no config or script change, no data reset. The measured comparison that does exist (3.5k 3,449.4/s vs 4k 3,377.6/s — +500 QPS offered buys −71.8/s; 0.6 s median in-service; client at 34–40 % CPU and 2.6–4.5 ms loop p99; app/redis/mysql/rabbit inside their envelope; DB rows exactly equal to accepted; all queues zero after drain) is already published in the sections named above and is not restated.

Next step remains GPT read-only re-check of the frozen v8 material; no diagnostic stack, no load, and no Fin or original-stack action by this work.
