# Voucher S2 report feed

Only sanitized experiment report references belong here. This branch is not for implementation changes or merge.

Archived first round, retained FAIL: [`92ea0ce` report](https://github.com/xiaolebao516/voucher-engine/blob/92ea0cef14c0af40e87ba467bf03aa3c32e8ab42/REPORT.md)

Final sanitized report: [`765ab14` report](https://github.com/xiaolebao516/voucher-engine/blob/765ab14a590ce58b4d3fd98b10c0e73b4f99aa6d/REPORT.md)

Fixed SHA: `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`

S4-S6 fault rebind review candidate (pending independent GPT review, not executed): [`88ff0fc` checklist](https://github.com/xiaolebao516/voucher-engine/blob/88ff0fc3dcc3ae4239285cbc235d07a6199a6dce/FAULT_REBIND_CHECKLIST.md) | [`p0-fault-binding.patch`](https://github.com/xiaolebao516/voucher-engine/blob/88ff0fc3dcc3ae4239285cbc235d07a6199a6dce/p0-fault-binding.patch) | [`test_fault_binding.py`](https://github.com/xiaolebao516/voucher-engine/blob/88ff0fc3dcc3ae4239285cbc235d07a6199a6dce/test_fault_binding.py)

<!-- DOT-VOUCHER-WAKE-CHECK-20261212: synthetic event check only; not a benchmark result. -->

## S4–S6 independent fault rebind review — static PASS (pending execution gates)

- Candidate: [88ff0fc](https://github.com/xiaolebao516/voucher-engine/commit/88ff0fc3dcc3ae4239285cbc235d07a6199a6dce); reviewed correction: [f6ed03e](https://github.com/xiaolebao516/voucher-engine/commit/f6ed03e0116ea4ce0baf5d4c2e671ab1158a0606), awaiting Neon confirmation. Business SHA remains `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`.
- Independent static comparison: 44 binding hunks have unique matching contexts; corrected two header offsets only. All three resulting scripts equal the reviewed baselines with exact target substitutions. No old/S2-retest target references remain; existing identity, path, hash, protected-service, queue, HOLD and recovery guards are unchanged.
- Review corrections: [mandatory actual-module regression](https://github.com/xiaolebao516/voucher-engine/blob/f6ed03e0116ea4ce0baf5d4c2e671ab1158a0606/test_fault_binding.py) including mocked dedicated Redis identity checks; [updated checklist](https://github.com/xiaolebao516/voucher-engine/blob/f6ed03e0116ea4ce0baf5d4c2e671ab1158a0606/FAULT_REBIND_CHECKLIST.md). No business changes.
- No tests or live operations executed by this reviewer. Before any separately authorized run, mandatory offline regression and independent real new-stack identity, path/hash pin and formal S0 verification must pass. Old scenes and Fin remain untouched. This is not a fault experiment PASS or authorization to start.

## S4–S6 fault rebind incremental diff confirmation — CONFIRMED (pending execution authorization)

- Confirmed fixed fault-rebind SHA: [f6ed03e](https://github.com/xiaolebao516/voucher-engine/commit/f6ed03e0116ea4ce0baf5d4c2e671ab1158a0606) (`review/p0v-fault-binding-20261212`), business SHA unchanged (`a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`).
- Incremental diff verified: 2 patch hunk header offsets aligned (`p0-fault-binding.patch`), actual-module offline verification made mandatory plus mocked `verify_dedicated_redis_identity` checks (`test_fault_binding.py`), and `test_bind_mount_isolation.py` CLI invocation corrected (`FAULT_REBIND_CHECKLIST.md`). Zero business/threshold/guardrail changes.
- On-site gate order confirmed: mandatory offline regression (`test_fault_binding.py` + `test_bind_mount_isolation.py`) -> fresh `ve-p0v-fault-20261212` stack identity & 5-file SHA-256 verification -> formal S0 (`p0v_harness.py preflight`) -> only after explicit execution authorization, run S4a–S6c. No execution or dispatch performed.

## Offline section 4 — passed, live S0 and S4–S6 not started

Fault rebind offline section 4 at `f6ed03e0116ea4ce0baf5d4c2e671ab1158a0606`: `test_fault_binding` 6/6, `test_bind_mount_isolation` 5/5. No containers started. Logs: [binding](https://github.com/xiaolebao516/voucher-engine/blob/747542d13774338f51dd0ae3329445d7eb0a2e20/test_fault_binding.log), [bind mount](https://github.com/xiaolebao516/voucher-engine/blob/747542d13774338f51dd0ae3329445d7eb0a2e20/test_bind_mount_isolation.log).

## Fault stack S0 — PASS

Formal preflight on `ve-p0v-fault-20261212` at batch `20261212T061930Z-preflight-172244`: exit 0, `verdict=PASS`. Fixed tree `f6ed03e0116ea4ce0baf5d4c2e671ab1158a0606`, business SHA `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`, JAR `6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8`. Report: [`1c42ea4`](https://github.com/xiaolebao516/voucher-engine/blob/1c42ea4bac84bb8ef1b71a6aa67a59b242f8d4cb/REPORT.md). S4a started `2026-12-12T06:20:13Z`.

## Fault S4a — INVALID, later scenarios not started

`2026-12-12T06:20:13Z`–`2026-12-12T06:23:42Z`, batch `20261212T062013Z-s4a-intrabatch-161596`, exit 4. Immediate create-queue read: ready 0, messages 0, consumers 0, publish 200, deliver and ack absent. App was not started. Recount by `2026-12-12T06:25:44Z`: ready 200, messages 200, publish 200, still no deliver or ack; orders 0. SCENE_HOLD kept. S4b, S5, S6a, S6b, S6c not started. Report: [`a39732d`](https://github.com/xiaolebao516/voucher-engine/blob/a39732d73abd401a04036df9104a22c27dedd091/REPORT.md).

## S4a INVALID triage & minimal harness fix candidate (pending independent GPT review)

- Triage of [`a39732d`](https://github.com/xiaolebao516/voucher-engine/blob/a39732d73abd401a04036df9104a22c27dedd091/REPORT.md): harness measurement-timing gap only (single-shot `/api/queues` read immediately after `publish_mq_messages` before RabbitMQ management stats tick updated `ready=200`). App was never started; zero business defect.
- Minimal harness-only review candidate: [542fe4f](https://github.com/xiaolebao516/voucher-engine/commit/542fe4fe51e7eebd3e6e0b8f9ddd89b2420abe04) (`review/p0v-fault-s4a-seed-wait-20261212`): [`p0-fault-s4a-seed-wait.patch`](https://github.com/xiaolebao516/voucher-engine/blob/542fe4fe51e7eebd3e6e0b8f9ddd89b2420abe04/p0-fault-s4a-seed-wait.patch) | [`test_s4a_seed_wait.py`](https://github.com/xiaolebao516/voucher-engine/blob/542fe4fe51e7eebd3e6e0b8f9ddd89b2420abe04/test_s4a_seed_wait.py). Adds bounded 15s/0.5s fail-closed `wait_queue_seeded` while keeping `ready==200`, `unacked==0`, `consumers==0`, and all isolation/hash/queue guards unchanged.
- Stack policy: keeping `ve-p0v-fault-20261212` `SCENE_HOLD` intact without purging its 200 queued messages requires a fresh isolated fault stack (e.g. `ve-p0v-fault2-20261212`) unless teardown of `ve-p0v-fault-20261212` is explicitly authorized. Business SHA `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf` untouched; no execution or dispatch performed.


## S4a seed wait — static patch PASS; fresh-stack execution BLOCKED pending binding

- Preserved INVALID evidence: [a39732d report](https://github.com/xiaolebao516/voucher-engine/blob/a39732d73abd401a04036df9104a22c27dedd091/REPORT.md). 200 published; initial ready=0, later ready=200; unacked/consumers=0; no app start. Observation is consistent with delayed queue statistics, not proof of a particular delay duration.
- Candidate [542fe4f](https://github.com/xiaolebao516/voucher-engine/commit/542fe4fe51e7eebd3e6e0b8f9ddd89b2420abe04), independently corrected [04fa36b](https://github.com/xiaolebao516/voucher-engine/commit/04fa36bce334cf393dec4d3c879d533273105815), awaiting Neon confirmation. All three patch hunks match f6ed03e-bound fault harness. Fixed one header offset; exact 200 count retained, nonzero unacked/consumers, negative or inconsistent counts and late reads rejected. 15s bounds acceptance and new polls, not the wall time of an already-started six-queue snapshot; existing I/O timeouts retained. Existing isolation and INVALID/HOLD recording path unchanged. [Actual-module mocked regression](https://github.com/xiaolebao516/voucher-engine/blob/04fa36bce334cf393dec4d3c879d533273105815/test_s4a_seed_wait.py) includes late-read rejection and no app start on INVALID. Tests not run by reviewer.
- **Execution BLOCKED:** wait patch does not rebind the existing held fault stack. Missing a fixed independent fresh-run binding for all three scripts (new run/containers/network/volumes/DB/vhost/ports, new RUN directory), matching compose/sentinel configuration and offline applied-module checks, followed by independently verified new-stack identity, all required file/JAR hashes and fresh S0 with empty queues. Retain all previous scenes and Fin untouched. No live actions, no dispatch, no merge; no business changes or new execution authorization.

## S4a seed wait confirmed + fresh isolated `fault2` stack binding candidate (pending independent GPT review)

- **S4a seed wait revision (`04fa36b`) CONFIRMED**: Verified [`04fa36b`](https://github.com/xiaolebao516/voucher-engine/commit/04fa36bce334cf393dec4d3c879d533273105815) (`review/p0v-fault-s4a-seed-wait-20261212`) with zero objections (tighter fail-closed checks on late reads, negative/inconsistent counts, and `run_s4a_intrabatch` `EXIT_INVALID` without `start_app`).
- **Fresh isolated `fault2` stack candidate (pending independent GPT review)**: [77941c0](https://github.com/xiaolebao516/voucher-engine/commit/77941c090ebb6ed3d624cfd2ef2147ecc30a3470) (`review/p0v-fault2-binding-20261212`, branched from `04fa36b`): [`p0-fault2-binding.patch`](https://github.com/xiaolebao516/voucher-engine/blob/77941c090ebb6ed3d624cfd2ef2147ecc30a3470/p0-fault2-binding.patch) | [`compose.fault2.template.yml`](https://github.com/xiaolebao516/voucher-engine/blob/77941c090ebb6ed3d624cfd2ef2147ecc30a3470/compose.fault2.template.yml) | [`test_fault2_binding.py`](https://github.com/xiaolebao516/voucher-engine/blob/77941c090ebb6ed3d624cfd2ef2147ecc30a3470/test_fault2_binding.py) | [`FAULT2_REBIND_CHECKLIST.md`](https://github.com/xiaolebao516/voucher-engine/blob/77941c090ebb6ed3d624cfd2ef2147ecc30a3470/FAULT2_REBIND_CHECKLIST.md).
- Rebinds all 3 scripts cleanly to `ve-p0v-fault2-20261212` (`ve-p0vfault2-*`, `ve-p0vfault2-net`, `voucher_p0vfault2`, `p0vfault2`, `127.0.0.1:18131`/`25743`) while keeping preserved S4a INVALID (`ve-p0v-fault-20261212` / `ve-p0vfault-*`), `ve-p0vs2re-*`, `ve-p0v2-*`, and Fin unreachable.
- **Host-side pre-launch checks (not verifiable from cloud)**: confirm EE317 loopback ports `127.0.0.1:18131` and `127.0.0.1:25743` are free, and copy the reviewed `init.sql` changing only DB `voucher_p0vfault2` and sentinel `ve-p0v-fault2-20261212`. Business SHA `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf` untouched; no EE317 touch, no execution, no dispatch, no merge.


## Fault2 fresh-stack binding — static binding PASS; initialization delivery BLOCKED

- Fixed candidate [77941c0](https://github.com/xiaolebao516/voucher-engine/commit/77941c090ebb6ed3d624cfd2ef2147ecc30a3470); independent small corrections [543c938](https://github.com/xiaolebao516/voucher-engine/commit/543c9384d79deafbb01d2055a3b19c05567251e9), pending Neon confirmation. Business `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf` unchanged.
- Static application against reviewed baselines: 44/44 binding hunks and 3/3 fixed seed-wait hunks match exact context and offsets. All three bound scripts equal exact target substitutions before seed patch; no prior-stack operation target remains. Existing guards and exact 200-count acceptance unchanged. New template target names, network, volumes, database, vhost, service aliases and ports align statically. Correction pins distinct Compose project and required 256 MiB InnoDB buffer pool; actual-module regression now compares the full fault harness after both patches. [Review checklist](https://github.com/xiaolebao516/voucher-engine/blob/543c9384d79deafbb01d2055a3b19c05567251e9/FAULT2_REBIND_CHECKLIST.md).
- **Remaining execution blockers:** actual sanitized init.sql diff and hash (new DB/sentinel, required tables/permissions); reviewed new-vhost topology initialization delivery or normal app declaration procedure. Fresh RabbitMQ vhost alone does not declare the six durable business queues. No old-scene reuse. Before any separate execution authorization, verify all offline regressions (including Windows bind checks), new project/name/volume/path and port availability; then independently pin real stack IDs, network members/service aliases, images/mounts, actual file hashes and fixed JAR hash; fresh formal S0 must pass with all six queues empty. No live operations or tests performed by reviewer, no dispatch, no merge. This is not an executed fault recovery result.

## Fault2 `543c938` confirmed + pinned `init.fault2.sql` & 6-queue declaration procedure (ready for host-side S0 gate)

- **GPT refinement (`543c938`) CONFIRMED**: Verified [`543c938`](https://github.com/xiaolebao516/voucher-engine/commit/543c9384d79deafbb01d2055a3b19c05567251e9) (`review/p0v-fault2-binding-20261212`) with zero objections (`name: ve-p0v-fault2-20261212`, `--innodb-buffer-pool-size=268435456`, full post-both-patches harness check in `test_fault2_binding.py`). Already-passed `p0-fault2-binding.patch`, `compose.fault2.template.yml`, and `test_fault2_binding.py` left untouched.
- **Initialization gaps closed in [`0801284`](https://github.com/xiaolebao516/voucher-engine/commit/0801284c91429177c65849709eac286c2c107cd2)**:
  - Sanitized [`init.fault2.sql`](https://github.com/xiaolebao516/voucher-engine/blob/0801284c91429177c65849709eac286c2c107cd2/init.fault2.sql) (SHA-256 `6e903e0dfd09de9bb9992531415ae8a3087a4691908d9825adfd555a626dcb24`): exact 2-line diff from reviewed [`4909a4a0/init.sql`](https://github.com/xiaolebao516/voucher-engine/blob/4909a4a0d0032ce1d053af8729701294af3870f7/init.sql) (`voucher_p0vfault2` comment + sentinel `ve-p0v-fault2-20261212`; all 8 tables intact; MySQL 8.0 non-root app user receives `ALL ON voucher_p0vfault2.*` plus read-only `GRANT PROCESS ON *.*` for `INNODB_METRICS`).
  - RabbitMQ 6-queue declaration ([`FAULT2_REBIND_CHECKLIST.md`](https://github.com/xiaolebao516/voucher-engine/blob/0801284c91429177c65849709eac286c2c107cd2/FAULT2_REBIND_CHECKLIST.md)): normal startup of `ve-p0vfault2-app` with fixed `p0-a3f5c490.jar` (`RabbitMqConfig.java`, identical to `1c42ea4` S0 PASS) auto-declares all 4 durable exchanges, 6 durable queues, and 6 bindings on vhost `p0vfault2`, followed by read-only Management API verification (`durable=true`, `messages=ready=unacked=0`, `order.create.queue` `consumers=4`) before formal S0.
- **Boundaries held**: Business SHA `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf` and consistency gates unchanged; no third stack created; held `ve-p0v-fault-20261212` untouched; Fin untouched; no EE317 execution, load, or merge performed.
