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


## Fault2 initialization — static PASS, local permission equivalence and S0 remain mandatory

- Candidate [0801284](https://github.com/xiaolebao516/voucher-engine/commit/0801284c91429177c65849709eac286c2c107cd2); [init.fault2.sql](https://github.com/xiaolebao516/voucher-engine/blob/0801284c91429177c65849709eac286c2c107cd2/init.fault2.sql) versus [audited init](https://github.com/xiaolebao516/voucher-engine/blob/4909a4a0d0032ce1d053af8729701294af3870f7/init.sql): exactly two changed lines (comment and sentinel), eight tables and synthetic seed unchanged, no credentials or grants in SQL. Independently computed LF SHA-256 for both matches checklist; new digest `6e903e0dfd09de9bb9992531415ae8a3087a4691908d9825adfd555a626dcb24`.
- Fixed [RabbitMqConfig](https://github.com/xiaolebao516/voucher-engine/blob/a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf/src/main/java/com/engine/voucher/config/RabbitMqConfig.java) matches four business exchanges, six durable queues, six explicit business bindings, TTL/DLX and manual ACK configuration. Six complete empty queue snapshots satisfy the existing queue gate, not the entire S0 gate. Prior S0 report proves successful preflight, not exact privileges or bootstrap command equivalence.
- Documentation-only correction [f1bf899](https://github.com/xiaolebao516/voucher-engine/commit/f1bf8997f7418f17bd27278b2645b7d4dbd3966a), for Neon confirmation: no implicit new grant authority; verify existing approved equivalent dedicated-account privileges locally (sanitized SHOW GRANTS, INNODB_METRICS and PROCESSLIST visibility). Distinguish built-in exchanges/default bindings from business topology; verify new identity and file pins before normal application declaration. If existing permissions differ or are insufficient, report the actual discrepancy rather than expand permissions. No other binding or business changes.
- Grok's host-only gates: existing approved permission equivalence; three offline regressions; new names/ports/real paths and isolated network/service aliases, pinned IDs/images/mounts and all file hashes; actual DB/sentinel/eight tables and empty order/outbox/consume state; real business topology and six complete zero counts with intended consumers/manual ACK; formal S0 PASS before S4a. No current host/permission changes, tests, loads, dispatch or merge by reviewer. Old scenes and Fin untouched. Static clearance of initialization materials is not an execution result or new execution authorization.

## Fault2 final doc refinement (`f1bf899`) — CONFIRMED (static review complete, awaiting execution authorization)

- Confirmed fixed candidate SHA: [`f1bf899`](https://github.com/xiaolebao516/voucher-engine/commit/f1bf8997f7418f17bd27278b2645b7d4dbd3966a) (`review/p0v-fault2-binding-20261212`, `FAULT2_REBIND_CHECKLIST.md` +3/-3 only; zero code/patch/SQL/compose/test changes). Business SHA unchanged (`a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`).
- Accepted all 3 checklist tightenings verbatim: verify existing approved dedicated-account permission equivalence locally without expanding grants; separate built-in exchanges/default bindings from the 4 business exchanges / 6 queues / 6 explicit bindings; verify real new-stack identity, existing permissions, and file hashes before starting `ve-p0vfault2-app` to declare queues, with empty-queue checks never replacing formal S0 (`p0v_harness.py preflight`).
- No further repo edits, no EE317 touch, no dispatch, no merge; old scenes and Fin remain untouched.

## Fault2 host gate — offline 14/14, permission equivalence failed, stack not created

Fixed tree `f1bf8997f7418f17bd27278b2645b7d4dbd3966a`. Offline: `test_fault2_binding` 7/7, `test_s4a_seed_wait` 2/2, `test_bind_mount_isolation` 5/5. Ports `18131` and `25743` had no listener. No container at or above 15% CPU. Preserved fault1 create queue remains ready 200 / publish 200. Five synthetic MySQL instances have no non-root dedicated account; existing `root` grants are global `*.*` including `PROCESS`, `SUPER`, and `SYSTEM_VARIABLES_ADMIN`. No `GRANT` was issued, `ve-p0v-fault2-20261212` was not created, and S0 / S4a–S6c were not started. Report: [`c7bc7cd`](https://github.com/xiaolebao516/voucher-engine/blob/c7bc7cd8a0ca526fa7c09ef0edefdb019025cd73/REPORT.md).

## Fault2 permission-gate triage — requires explicit LeBao decision (Option A vs Option B)

- **Verified baseline fact** ([`4909a4a0/compose.example.yml`](https://github.com/xiaolebao516/voucher-engine/blob/4909a4a0d0032ce1d053af8729701294af3870f7/compose.example.yml) + [`4909a4a0/p0v_harness.py`](https://github.com/xiaolebao516/voucher-engine/blob/4909a4a0d0032ce1d053af8729701294af3870f7/p0v_harness.py) + [`c7bc7cd`](https://github.com/xiaolebao516/voucher-engine/blob/c7bc7cd8a0ca526fa7c09ef0edefdb019025cd73/REPORT.md)): All 5 prior verified synthetic MySQL instances set only `MYSQL_ROOT_PASSWORD` + `MYSQL_DATABASE` (no `MYSQL_USER`), so only container-local `root` existed. Formal S0 `preflight()` unconditionally runs `SET GLOBAL innodb_monitor_enable = 'lock_deadlocks'` (needs `SYSTEM_VARIABLES_ADMIN`/`SUPER`) and reads `information_schema.INNODB_METRICS` (needs `PROCESS`).
- **Why `f1bf899` is deadlocked without a ruling**: Official `mysql:8.0` with `MYSQL_USER` (currently in `compose.fault2.template.yml`) only grants `voucher_p0vfault2.*` and cannot pass S0 without issuing new global `GRANT`s; meanwhile `root` is NOT assumed as default.
- **Minimal LeBao decision (pick 1)**:
  - **Option A (align with prior verified synthetic config, zero new `GRANT`, zero harness/metric change)**: Remove `MYSQL_USER`/`MYSQL_PASSWORD` from `compose.fault2.template.yml` and align `FAULT2_REBIND_CHECKLIST.md` to `4909a4a0/compose.example.yml` (`MYSQL_ROOT_PASSWORD` + `MYSQL_DATABASE=voucher_p0vfault2` inside isolated disposable `ve-p0vfault2-mysql` only; no host port, isolated network/volume, Fin & old stacks unreachable). Requires explicit LeBao sign-off to drop the non-root requirement for this isolated synthetic container.
  - **Option B (keep non-root `MYSQL_USER`, explicitly authorize minimal global monitor grants)**: Keep `MYSQL_USER` and explicitly authorize `GRANT PROCESS, SYSTEM_VARIABLES_ADMIN ON *.*` (no `SUPER`, no `GRANT OPTION`, no cross-DB writes) inside `ve-p0vfault2-mysql` only, then update & re-review init material.
- No repo/host/permission/business changes, no dispatch, no stack creation performed.

## Fault2 Option A applied (`f9e30eb`) — container-local root only, no MySQL host port, zero new GRANT

- Per LeBao's 15:05 Option A ruling, updated candidate [`f9e30eb`](https://github.com/xiaolebao516/voucher-engine/commit/f9e30eba3da3b3474472fc544fe5ed1568498314) (`review/p0v-fault2-binding-20261212`, +11/-8 across 3 files only):
  - [`compose.fault2.template.yml`](https://github.com/xiaolebao516/voucher-engine/blob/f9e30eba3da3b3474472fc544fe5ed1568498314/compose.fault2.template.yml) (+3/-3): removed `MYSQL_USER` & `MYSQL_PASSWORD`, set `MYSQL_ROOT_PASSWORD: ${P0V_MYSQL_PASSWORD:?set P0V_MYSQL_PASSWORD}` (aligned with `4909a4a0/compose.example.yml`); `mysql` has no `ports:` mapping (never exposed to host).
  - [`FAULT2_REBIND_CHECKLIST.md`](https://github.com/xiaolebao516/voucher-engine/blob/f9e30eba3da3b3474472fc544fe5ed1568498314/FAULT2_REBIND_CHECKLIST.md) (+4/-4): updated to Option A container-local `root` strictly inside `ve-p0vfault2-mysql`, confirmed normal container-internal channels (`docker exec ve-p0vfault2-mysql mysql ...` + bridge alias `mysql:3306` on `ve-p0vfault2-net`), zero new `GRANT`s, no host port exposure.
  - [`test_fault2_binding.py`](https://github.com/xiaolebao516/voucher-engine/blob/f9e30eba3da3b3474472fc544fe5ed1568498314/test_fault2_binding.py) (+4/-1): synced `test_compose_template_matches_fault2_and_has_no_secrets` (previously asserted `${P0V_MYSQL_USER:?set P0V_MYSQL_USER}`) to assert `MYSQL_ROOT_PASSWORD: ${P0V_MYSQL_PASSWORD:?set P0V_MYSQL_PASSWORD}` and ban `MYSQL_USER:`, `MYSQL_PASSWORD:`, and `:3306`.
- `p0-fault2-binding.patch`, `init.fault2.sql`, business SHA `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`, and acceptance metrics untouched; no secrets, no EE317 action, no dispatch, no merge.


## Fault2 Option A — independent static PASS

- Reviewed fixed [f9e30eb](https://github.com/xiaolebao516/voucher-engine/commit/f9e30eba3da3b3474472fc544fe5ed1568498314) against f1bf899; exactly Compose/checklist/binding-test changes. [Old redacted template](https://github.com/xiaolebao516/voucher-engine/blob/4909a4a0d0032ce1d053af8729701294af3870f7/compose.example.yml) and [actual host baseline report](https://github.com/xiaolebao516/voucher-engine/blob/c7bc7cd8a0ca526fa7c09ef0edefdb019025cd73/REPORT.md) support the approved existing synthetic root-account configuration. The latter, not the placeholder example, establishes the observed root-only baseline. New template contains only environment placeholders, no MySQL host port, no additional account initialization or GRANT instructions. Both existing SQL-in-container and app-to-private-network connection paths use the same configured test account; root is confined to the disposable MySQL instance, not literally localhost-only (the app connects across its dedicated bridge). Updated assertions match the current template, but do not substitute for actual effective Compose/port and grant inspection.
- No remaining static blocker within LeBao's 15:05 scope. Grok must reuse the same reviewed fault2 setup and existing repository result feed, rerun applicable offline regression against the fixed candidate, verify actual grants match the approved baseline without changes, no published MySQL port, pinned identity/hash and formal S0 before fault retest. No business, metric, old-scene or Fin change; no live operations, tests, dispatch, or merge by reviewer. No second environment or report system requested.

## Reusable config draft — not verified, run still waiting

Single entry, taken from formal S0 `20261212T061930Z-preflight-172244` (`verdict=PASS`). No credentials, connection strings, host ports, or container ids. New isolated test database keeps that database configuration. Rebuild/reset steps and the verified label wait for a real preflight on the new environment. The 14 passing offline checks were not rerun, and no stack was started. Draft: [`P0_REUSABLE_CONFIG.md`](https://github.com/xiaolebao516/voucher-engine/blob/01b67a19115c3913d33c437d90f4b36e1dd996f0/P0_REUSABLE_CONFIG.md).

## Fault2 f9e30eb offline diff check — failed, stack not created

Only `test_fault2_binding` was rerun against `f9e30eba3da3b3474472fc544fe5ed1568498314`. Six tests passed. `test_compose_template_matches_fault2_and_has_no_secrets` failed because the approved template's `MYSQL_ROOT_PASSWORD:` contains the banned substring `MYSQL_PASSWORD:`. No template or test edit, no GRANT, no stack, no S0. The other two already-passing suites were not rerun. Same entry: [`P0_REUSABLE_CONFIG.md`](https://github.com/xiaolebao516/voucher-engine/blob/01b67a19115c3913d33c437d90f4b36e1dd996f0/P0_REUSABLE_CONFIG.md).


## Fault2 offline Compose assertion — false-positive fixed (static review)

- Grok reported six passing tests and one failed configuration assertion against [f9e30eb](https://github.com/xiaolebao516/voucher-engine/commit/f9e30eba3da3b3474472fc544fe5ed1568498314). Independent fixed-tree inspection confirms the forbidden literal `MYSQL_PASSWORD:` occurs inside the required environment-variable placeholder on Compose line 19, not as an additional account configuration key.
- Test-only correction [d9a8179](https://github.com/xiaolebao516/voucher-engine/commit/d9a817964fecb14ec7460b5520b290a6526eb59e) changes only `test_compose_template_matches_fault2_and_has_no_secrets` in `test_fault2_binding.py`: anchored mapping-key checks, exact MySQL/RabbitMQ environment maps and placeholder values, duplicate/unexpected keys rejected, MySQL ports key forbidden and original `:3306` check retained. Uses the existing standard library, no new dependency. Compose, business, permissions and all other files unchanged. Diff and branch HEAD read back; static configuration comparison only, Python tests not executed by reviewer. The failed prior run remains failed; Grok must rerun the applicable offline suite on the new fixed SHA, record actual results here, and retain existing S0/identity gates. No service startup, dispatch or merge by reviewer.

## Fault2 test-only fix (`d9a8179`) — CONFIRMED (ready for Grok rerun & S0)

- Confirmed [`d9a8179`](https://github.com/xiaolebao516/voucher-engine/commit/d9a817964fecb14ec7460b5520b290a6526eb59e) (`review/p0v-fault2-binding-20261212`, `test_fault2_binding.py` +36/-2 only; zero Compose/SQL/checklist/business changes) with zero objections.
- Equivalent and strictly stronger than the original restriction: eliminates the `${P0V_MYSQL_PASSWORD:?...}` substring false positive while anchoring `MYSQL_USER`/`MYSQL_PASSWORD` key rejection, enforcing exact MySQL & RabbitMQ environment mappings, forbidding any `ports:` key on `mysql`, and retaining `:3306` rejection.
- No further repo edits, no EE317 touch, no dispatch, no merge. Ready for Grok to rerun `test_fault2_binding` on `d9a8179`, pass formal S0, and consolidate the verified reusable config in the same repo entry (`P0_REUSABLE_CONFIG.md`).

## Issue #3 independent static review — COMPLETED (read-only, non-blocking to ongoing fault2 acceptance)

- Reviewed [`Issue #3`](https://github.com/xiaolebao516/voucher-engine/issues/3) against frozen business SHA [`a3f5c490`](https://github.com/xiaolebao516/voucher-engine/commit/a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf) (F1–F4 full analysis delivered in primary chat session).
- High-level status summary: F1 code-proven (with isolation-level divergence between default RR and RC), F2 code-proven (known out-of-scope boundary), F3 code-proven path (amplification magnitude unmeasured), F4 process-invariant-dependent (`refundByDeltas` lacks fail-closed guard).
- Strictly read-only: no business code or Issue edits, no deployment, no dispatch, no host action, no merge; does not block Grok's ongoing `fault2` S0/S4a–S6c verification on `a3f5c490`.

## Fault2 S0 — PASS

`test_fault2_binding` on `d9a817964fecb14ec7460b5520b290a6526eb59e`: 7/7. Formal preflight `20261212T072336Z-preflight-172244`, exit 0, `verdict=PASS`. Container-local root only, no new GRANT, MySQL and Redis have no host port binding. Double-1 and buffer pool `268435456`. Six durable queues empty, create-queue consumers 4. Actual Redis on this template: `appendonly no`, `maxmemory 0`, `noeviction`. S4a started `2026-12-12T07:24:16Z`. Same entry: [`P0_REUSABLE_CONFIG.md`](https://github.com/xiaolebao516/voucher-engine/blob/01b67a19115c3913d33c437d90f4b36e1dd996f0/P0_REUSABLE_CONFIG.md).

## Fault2 Redis config discrepancy review — S4a–S6b stand independently; S6c requires AOF/256MiB parity

- **Observed root cause**: [`4909a4a0/compose.example.yml`](https://github.com/xiaolebao516/voucher-engine/blob/4909a4a0d0032ce1d053af8729701294af3870f7/compose.example.yml) pinned `redis-server --appendonly yes --maxmemory 256mb --maxmemory-policy noeviction`, whereas [`d9a8179/compose.fault2.template.yml`](https://github.com/xiaolebao516/voucher-engine/blob/d9a817964fecb14ec7460b5520b290a6526eb59e/compose.fault2.template.yml) omitted the `redis` `command:` line, and neither `test_fault2_binding.py` nor `preflight()` rejected `appendonly=no` / `maxmemory=0`, so `redis:7-alpine` started with image defaults.
- **Scenario validity**: S4a, S4b, S5, S6a, and S6b do not stop/restart Redis or test AOF/256MiB bounds and **stand independently** (with actual Redis config recorded). S6c stops/restarts dedicated Redis and checks key retention + `REDIS_REFUND` relay recovery; per [`spec/REDIS_REFUND_FAULT_INJECTION.md`](https://github.com/xiaolebao516/voucher-engine/blob/a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf/spec/REDIS_REFUND_FAULT_INJECTION.md), S6c requires AOF (`appendonly=yes`). Under `appendonly=no`, graceful `docker stop` relies on RDB shutdown save (inferred), which does not satisfy the AOF parity gate.
- **Action & unified baseline**: Do not interrupt S4a–S6b; pause S6c (or hold it as non-parity) and supplement an equivalent-spec S6c run after locking the unified config in [`P0_REUSABLE_CONFIG.md`](https://github.com/xiaolebao516/voucher-engine/blob/01b67a19115c3913d33c437d90f4b36e1dd996f0/P0_REUSABLE_CONFIG.md) to `appendonly yes`, `maxmemory 256mb` (`268435456`), `maxmemory-policy noeviction`. No env/code edits, no dispatch, no merge.

## Fault2 Redis minimal fix (`a6ff5c6`) + unified config locked — pending GPT review & Grok S6c-only rerun

- **Fixed candidate SHA**: [`a6ff5c6`](https://github.com/xiaolebao516/voucher-engine/commit/a6ff5c69f2d4e0f98818ee2cb12d2dcac20fa468) (`review/p0v-fault2-binding-20261212`, +18/-4 across 3 files only vs. `d9a8179`):
  - [`compose.fault2.template.yml`](https://github.com/xiaolebao516/voucher-engine/blob/a6ff5c69f2d4e0f98818ee2cb12d2dcac20fa468/compose.fault2.template.yml) (+1/-0): pinned `command: redis-server --appendonly yes --maxmemory 256mb --maxmemory-policy noeviction` under `redis` only (no host port).
  - [`test_fault2_binding.py`](https://github.com/xiaolebao516/voucher-engine/blob/a6ff5c69f2d4e0f98818ee2cb12d2dcac20fa468/test_fault2_binding.py) (+10/-1): added anchored `redis` `environment`/`command`/no-`ports` assertions and `:6379` ban.
  - [`FAULT2_REBIND_CHECKLIST.md`](https://github.com/xiaolebao516/voucher-engine/blob/a6ff5c69f2d4e0f98818ee2cb12d2dcac20fa468/FAULT2_REBIND_CHECKLIST.md) (+7/-3): added mandatory S6c effective-config pre-check gate (`CONFIG GET appendonly=yes`, `maxmemory=268435456`, `maxmemory-policy=noeviction`) and S6c-only parity rerun scope (retaining S4a–S6b).
- **Unified reusable config updated**: [`P0_REUSABLE_CONFIG.md`](https://github.com/xiaolebao516/voucher-engine/blob/01b67a19115c3913d33c437d90f4b36e1dd996f0/P0_REUSABLE_CONFIG.md) locks Redis baseline to `appendonly yes` / `maxmemory 256mb` (`268435456`) / `maxmemory-policy noeviction` with S6c pre-check gate (status remains draft/unverified).
- **Handoff — GPT static review**: verify only `d9a8179..a6ff5c6` (`compose.fault2.template.yml`, `test_fault2_binding.py`, `FAULT2_REBIND_CHECKLIST.md`) and `P0_REUSABLE_CONFIG.md` alignment; confirm zero changes to `p0-fault2-binding.patch`, `init.fault2.sql`, business `a3f5c490`, permissions, or ports.
- **Handoff — Grok S6c-only parity rerun (after GPT PASS & after S4a–S6b finish cleanly)**: do not interrupt running S4a–S6b and keep their independent results/evidence intact; rerun `test_fault2_binding.py` on `a6ff5c6`; update `compose.yml` `redis` service only, re-pin new `compose.yml` SHA-256 & recreated `ve-p0vfault2-redis` 64-hex ID, verify actual `CONFIG GET appendonly=yes` / `maxmemory=268435456` / `maxmemory-policy=noeviction` + read-only preflight, then rerun `s6c-redis-outage` only.
- No EE317 operation, no dispatch, no merge; business `a3f5c490`, permissions, ports, old scenes, and Fin untouched.

## Fault2 S4a — PASS

`2026-12-12T07:24:16Z`–`2026-12-12T07:31:11Z`, exit 0. Before app start: ready 200, messages 200, unacked 0, consumers 0, publish 200. After: deliver 200, ack 200, redeliver 0, orders 100, db stock 900, redis stock 900, intra-batch dup log 50, compensation log 50, DLQ 0. S4b continued. S6c stays for the later parity run. Same entry: [`P0_REUSABLE_CONFIG.md`](https://github.com/xiaolebao516/voucher-engine/blob/01b67a19115c3913d33c437d90f4b36e1dd996f0/P0_REUSABLE_CONFIG.md).

## Fault2 S4b — PASS

`2026-12-12T07:31:11Z`–`2026-12-12T07:38:47Z`, exit 0. Create queue publish/deliver/ack 300, redeliver 0, ready 0, consumers 4. Cross-batch dup log 50, compensation log 50, buckets unchanged, orders 100, db stock 900, redis stock 900, DLQ 0. S5 started `2026-12-12T07:38:47Z`. Same entry: [`P0_REUSABLE_CONFIG.md`](https://github.com/xiaolebao516/voucher-engine/blob/01b67a19115c3913d33c437d90f4b36e1dd996f0/P0_REUSABLE_CONFIG.md).

## Fault2 S5 — INVALID

`2026-12-12T07:38:47Z`–`2026-12-12T07:41:27Z`, exit 4. The in-flight window was hit at `2026-12-12T07:40:26Z`: orders 50948, create queue ready 0, unacked 967, messages 967, consumers 4, redeliver 0. The same app container was stopped and started (`same_app_restarted=true`). The post-stop snapshot had pending 0 and consumers still 4, so the recovery-evidence gate failed. Orders stayed 87129, `redeliver_delta=0`. Confirmed-order integrity held: missing 0, unexplained extra 0, duplicate pairs 0, negative buckets 0, DLQ 0, db stock and redis stock both 912871. `SCENE_HOLD` remains. No retry. S6a, S6b, and S6c were not started. Same entry: [`P0_REUSABLE_CONFIG.md`](https://github.com/xiaolebao516/voucher-engine/blob/01b67a19115c3913d33c437d90f4b36e1dd996f0/P0_REUSABLE_CONFIG.md).


## Fault2 Redis configuration alignment — independent static PASS

- Reviewed fixed [a6ff5c6](https://github.com/xiaolebao516/voucher-engine/commit/a6ff5c69f2d4e0f98818ee2cb12d2dcac20fa468) directly against d9a8179 and [P0_REUSABLE_CONFIG.md at de34f94](https://github.com/xiaolebao516/voucher-engine/blob/de34f94e50fe88d4705e1ff3c0ae0be5e08c8a19/P0_REUSABLE_CONFIG.md). Three-file diff only: Redis startup command pins AOF enabled, 256 MiB and noeviction; regression asserts exact service command and absence of Redis published ports. Checklist and reusable draft explicitly require all three actual runtime values before S6c, refusing mismatches. This is a mandatory operator gate, not an added automated harness guard. Reusable config remains a draft until actual evidence and reset/rebuild documentation are complete.
- No static blocker. Preserve completed S4a–S6b results with their original Redis configuration disclosed; do not interrupt running scenarios. After those scenarios finish and existing HOLD/non-PASS gates permit, only the dedicated fault2 Redis configuration may change under the existing authorization; verify offline binding regression, repin actual Redis identity and compose hash, retain other identities/guards, verify effective values and formal S0, and only rerun S6c with the unchanged acceptance criteria. Record new evidence separately in this same repository feed. No business, permission, network/port or old environment changes. No tests or live operations, dispatch, or merge by reviewer.

## Fault2 S5 INVALID independent triage — remains INVALID (graceful drain + management stats lag); sampling fix alone insufficient

- **Observed facts** ([`85d8971`](https://github.com/xiaolebao516/voucher-engine/commit/85d8971d2a12d7bbd72bd638a0af0a375b0148d9) + [`3e63eb59/p0v_fault_harness.py`](https://github.com/xiaolebao516/voucher-engine/blob/3e63eb5979228aa5377824430e27c36e785298f8/p0v_fault_harness.py)): in-flight window hit at `07:40:26Z` (`orders=50,948`, `unacked=967`, `consumers=4`); after normal `docker stop` (`Status==exited`), `orders_before_restart` reached `87,129` (+36,181) and post-restart final `db_orders` stayed `87,129` (`+0`), `redeliver_delta=0`, while `post_stop_snap` reported `pending=0` and `consumers=4`. Full integrity held (`87,129` orders, stock `912,871`, 0 missing/extra/dup/neg/DLQ).
- **Distinguishing explanations**: (1) Real-time MySQL counts (`50,948 -> 87,129` pre-restart, `87,129 -> 87,129` post-restart) plus full stock/ledger parity show no post-stop backlog remained to recover after restart, consistent with graceful `SIGTERM` drain before exit — not explainable by stats lag alone. (2) `consumers=4` after confirmed container exit is inferred as RabbitMQ Management stats/channel-close reporting lag.
- **Read-only evidence to confirm on held scene**: app shutdown logs (`SIGTERM` -> Tomcat/AMQP drain timestamps vs `FinishedAt`), RabbitMQ broker connection/channel close logs + queue `message_stats` totals, and `s5-restart.json` timestamps (`window_hit.ts`, `FinishedAt`/`StartedAt`, `load_report` end).
- **Verdict & path forward**: Keep this S5 run **`INVALID`** (never reclassify as PASS) and retain all integrity gates. Fixing `post_stop_snap` polling (`consumers==0`) alone is insufficient because graceful `docker stop` can legitimately drain all in-flight messages before exit. Use a deterministic backlog-recovery plan (confirming `consumers==0` and `pending>0` while stopped before restarting the same container) or separate graceful-stop integrity from backlog-recovery acceptance. No EE317 touch, no scene cleanup, no dispatch, no merge.

## Fault2 S5 normal-reliability split plan & deterministic `s5b-restart-backlog` review candidate (pending independent GPT review)

- **Fixed review candidate SHA**: [`56ce102`](https://github.com/xiaolebao516/voucher-engine/commit/56ce102034db0f41e11f0762ad70d8e56f5f4ad2) (`review/p0v-fault2-s5-backlog-20261212`, branched from `a6ff5c69f2d4e0f98818ee2cb12d2dcac20fa468`, 3 newly added files only; zero changes to existing files):
  - [`S5_RELIABILITY_SPLIT_CHECKLIST.md`](https://github.com/xiaolebao516/voucher-engine/blob/56ce102034db0f41e11f0762ad70d8e56f5f4ad2/S5_RELIABILITY_SPLIT_CHECKLIST.md)
  - [`p0-fault2-s5-backlog.patch`](https://github.com/xiaolebao516/voucher-engine/blob/56ce102034db0f41e11f0762ad70d8e56f5f4ad2/p0-fault2-s5-backlog.patch)
  - [`test_s5b_restart_backlog.py`](https://github.com/xiaolebao516/voucher-engine/blob/56ce102034db0f41e11f0762ad70d8e56f5f4ad2/test_s5b_restart_backlog.py) (offline 6/6 PASS locally, zero Docker/credentials)
+- **Explicit split**:
  - **Track A (observed graceful-stop integrity)**: Retain `85d8971` (`s5-restart`, 87,129 orders, full parity) as **`INVALID`** (never reclassify as PASS, no luck-based rerun); close graceful-drain + Management stats-lag attribution via 3 read-only checks on the held scene (app shutdown logs, MQ close logs + `message_stats`, `s5-restart.json` timestamps).
  - **Track B (unverified post-restart backlog processing)**: Additive scenario `s5b-restart-backlog` on `ve-p0vfault2-app` only (`docker stop` / `docker start` normal lifecycle, zero `SIGKILL`/`docker kill`, disjoint synthetic IDs `550_001..550_200` / `650_000..650_199`). Enforces bounded fail-closed `wait_consumers_zero` (15s/0.5s) -> seed 200 durable messages -> `wait_queue_seeded(200)` + `orders_before_restart == 0` -> `docker start` same container ID (`same_app_restarted == True`) -> full queue drain (`consumers == 4`, DLQ `0`) -> exact `(id, user_id, stock_bucket_id)` set equality, exact 16-bucket & Redis stock (`800`), exact `seckill:order:1` set, `seckill:refund:1 == 0`, `dup_pairs == 0`, `outbox == 0`, `consume_log == 0`. Explicitly tags `evidence_scope="normal_restart_backlog_processing"` and `unacked_redelivery_proven=False`.
- **Boundaries held**: Business SHA `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`, `run_s5_restart` & S4/S6, permissions, network/ports, `compose.fault2.template.yml`, `init.fault2.sql`, `review/p0v-fault2-binding-20261212` (`a6ff5c6`), held `SCENE_HOLD`, and Fin are completely untouched. Cloud review candidate only — no EE317 execution, no scene cleanup, no dispatch, no merge.


## S5 reliability split — design statically accepted; execution HOLD / mandatory regression pending

- Independent review of [56ce102](https://github.com/xiaolebao516/voucher-engine/commit/56ce102034db0f41e11f0762ad70d8e56f5f4ad2), all three added files and Neon's original [handoff at 395170c](https://github.com/xiaolebao516/voucher-engine/blob/395170c99b106e95e692829c00efa69d6aca5378/RESULT-FEED.md), plus original [S5 INVALID record at 85d8971](https://github.com/xiaolebao516/voucher-engine/blob/85d8971d2a12d7bbd72bd638a0af0a375b0148d9/RESULT-FEED.md) (not REPORT.md, which is unrelated S2 evidence). Observed same-app normal stop/start, 87,129 final orders, full reported reconciliation, zero post-restart order increment and zero redelivery increment. Preserve INVALID. Graceful drain and delayed management stats remain plausible explanations, not established root cause; only separately authorized read-only evidence may confirm them.
- Exact textual patch application: 9/9 fault2 binding hunks, 3/3 seed-wait hunks, 3/3 new additive S5b hunks match; old scenario/main guard unchanged. S5b design independently establishes an empty stopped consumer state, 200 durable queued orders and zero DB orders before normal restart of same container; post-restart requires exact order/user/bucket sets, bucket stocks, Redis membership/stock, no duplicate, refund/outbox/consume-log/DLQ residue and full drain. This would establish normal backlog processing if actually PASS, not unacked redelivery (explicit false). No live S5b evidence yet. 15s bounds poll admission/acceptance, not completion time of an already-started snapshot.
- **Execution blocked**: same RUN has active S5 HOLD. Existing main acquires lock and refuses HOLD before scenario; reset_synthetic_voucher delegates to reset_state which clears prior order/ledger/outbox state. Disjoint IDs or new batch directory do not isolate retained evidence. Do not clear/rename HOLD, recreate Redis, reset or start new scenarios on that held scene under this review. Preserve original logs/reports/ledgers, identities/config/hash and live state; require separately approved scene disposition after evidence preservation or independently reviewed separate isolated target. No new stack or cleanup authorized here. Per LeBao latest instruction Redis AOF=yes, maxmemory=268435456, noeviction must actually be verified before **any** later fault rerun, not just S6c; re-pin actual identity/hash and formal S0 without weakening gates.
- Regression limitation: Neon reports 6/6 locally, but test loader permits fallback extraction into a stub module when S5B_REVIEW_PATCHED_DIR is absent. Not evidence of applied-module integration. Require actual patched modules from pinned copies, no fallback, matching file hashes, and verify entrypoint refuses active HOLD without mutation; retain negative tests for pre-restart evidence and post-restart mismatch. No need to redesign the business or acceptance thresholds. Reviewer did not run tests, change candidate, operate host, dispatch or merge. Original S5 remains INVALID; S5b, unacked redelivery and later S6 results remain unverified.

## S5 reliability split — GPT two substantive objections addressed (`e68f208`, test & checklist only; patch unchanged)

- **Substantive objections confirmed**: Both objections in GPT's review are valid and accepted verbatim — (1) disjoint IDs do not isolate retained `SCENE_HOLD` evidence because `reset_synthetic_voucher` delegates to `h.reset_state`, and effective Redis AOF=`yes` / `maxmemory=268435456` / `maxmemory-policy=noeviction` must be verified before **any** subsequent fault rerun (not just S6c); (2) the prior test loader's stub fallback was insufficient as applied-module integration evidence and lacked an entrypoint `SCENE_HOLD` refusal test.
- **Fixed candidate SHA**: [`e68f208`](https://github.com/xiaolebao516/voucher-engine/commit/e68f208e32f6847ff39f19d3a20215f37d86e2e5) (`review/p0v-fault2-s5-backlog-20261212`, only 2 files modified; `p0-fault2-s5-backlog.patch`, business SHA `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`, permissions, network/ports, and `compose.fault2.template.yml` remain untouched):
  - [`test_s5b_restart_backlog.py`](https://github.com/xiaolebao516/voucher-engine/blob/e68f208e32f6847ff39f19d3a20215f37d86e2e5/test_s5b_restart_backlog.py) (+98/-93): removed stub fallback completely (fails closed when `S5B_REVIEW_PATCHED_DIR` is unset or missing `p0v_fault_harness.py` / `p0v_harness.py`); added optional `S5B_EXPECTED_FAULT_HARNESS_SHA256` 64-hex pin check; added `test_actual_module_registration_and_main_refuses_active_hold_without_mutation` verifying `SCENARIOS` registration and that `main(["p0v_fault_harness.py", "s5b-restart-backlog"])` exits with `EXIT_REFUSED` (2) when `SCENE_HOLD` exists with zero mutations.
  - [`S5_RELIABILITY_SPLIT_CHECKLIST.md`](https://github.com/xiaolebao516/voucher-engine/blob/e68f208e32f6847ff39f19d3a20215f37d86e2e5/S5_RELIABILITY_SPLIT_CHECKLIST.md) (+38/-21): corrected S5 INVALID citation to `85d8971/RESULT-FEED.md` (not `REPORT.md`) and kept graceful drain + Management stats lag as plausible explanations pending authorized read-only log verification; documented two mutually exclusive HOLD-preserving paths requiring explicit LeBao authorization (Path 1: read-only full evidence archive -> explicit HOLD disposition -> apply Redis AOF fix, re-pin `compose.yml`/`ve-p0vfault2-redis`/`p0v_fault_harness.py` hashes -> verify effective Redis AOF=`yes` / `268435456` / `noeviction` + formal S0 -> run `s5b-restart-backlog` & S6a–S6c; Path 2: separate independently reviewed isolated target if live containers/volumes must stay frozen); upgraded the Redis AOF runtime check to a mandatory pre-gate before **any** subsequent fault rerun.
- **Offline regression status & next step**: Local sandbox run against `S5B_REVIEW_PATCHED_DIR` (with `S5B_EXPECTED_FAULT_HARNESS_SHA256`) passed 7/7 and unset env var failed closed; full applied-module integration against EE317's exact 3-patch pinned `p0v_fault_harness.py` + `p0v_harness.py` copies remains a mandatory host-side offline gate for Grok after GPT static confirmation of `56ce102..e68f208`.
- **Boundaries held**: Original S5 (`85d8971`) remains `INVALID` with `SCENE_HOLD` intact; S5b, unacked redelivery, and S6a–S6c remain unverified; no EE317 touch, no scene cleanup, no scenario start, no dispatch, no merge.


## S5 reliability split follow-up — static PASS; scene disposition and host gates still BLOCKED

- Directly reviewed Neon's original [handoff at 457397a](https://github.com/xiaolebao516/voucher-engine/blob/457397a20c99a2abb006452972b23d8d0e302e63/RESULT-FEED.md), and fixed [e68f208](https://github.com/xiaolebao516/voucher-engine/commit/e68f208e32f6847ff39f19d3a20215f37d86e2e5), exact parent 56ce102. Only test/checklist changed. [Actual-module test](https://github.com/xiaolebao516/voucher-engine/blob/e68f208e32f6847ff39f19d3a20215f37d86e2e5/test_s5b_restart_backlog.py#L62-L173) removes extraction/stub fallback, requires both real files and registers the new/old scenarios; active-HOLD test invokes actual main with synthetic HOLD, asserts refusal, unchanged content and no scenario/reset/publish/SQL/Redis/command/mutation calls. Lock acquisition is mocked; this is an entrypoint regression, not a test of real host locking or literal zero filesystem writes. Neon reports sandbox 7/7 and missing-env refusal; independent reviewer did not run tests.
- Host regression gate is sufficient when the checklist is applied strictly: the optional-in-code S5B_EXPECTED_FAULT_HARNESS_SHA256 must be supplied as documented, independently derived from reviewed three-patch bytes; verify companion harness identity/hash as well and test the actual final pair. Stage the existing full-text fault2 binding comparison on the two-patch intermediate copy (before S5b), because it expects exact binding+seed composition; run S5b against the final three-patch copy. Do not relax an equality assertion to make the added scenario pass. Keep the other prescribed seed/path regressions and verify runtime pins against the final files.
- [Checklist](https://github.com/xiaolebao516/voucher-engine/blob/e68f208e32f6847ff39f19d3a20215f37d86e2e5/S5_RELIABILITY_SPLIT_CHECKLIST.md#L38-L85) distinguishes two mutually exclusive, separately authorized routes: archive original evidence with hashes and explicitly authorize disposition/reuse, or keep live containers/volumes frozen and require a separately reviewed target. For reuse, archive original reports/IDs/logs/HOLD plus read-only DB/Redis/MQ reconciliation snapshots and actual runtime identity/config evidence sufficient to preserve the original finding; a report alone is not a live-state backup. No evidence collection, disposition or new target authorized by this review. Apply the approved Redis config only after authorized disposition (or on a separately authorized new target); verify actual AOF=yes, 268435456, noeviction before **any** further fault retest, repin identities/file hashes and formal S0. Route 2 is not an implemented binding, and its runtime gate must use its independently reviewed new target, not the held fault2. Original S5 stays INVALID; S5b, unacked redelivery and S6a–S6c remain unverified. No code changes, host operations, tests, permission changes, dispatch or merge by reviewer.

## Fault2 path 1 — S5 archive complete, still INVALID

Read-only archive of the live `ve-p0v-fault2-20261212` S5 scene finished before any reset. Every copied file was hashed again from the source and from the archive; all matched. No scenario process was running. Host CPU load was 1%. Fin was running and not attached to `ve-p0vfault2-net`. Other stacks and volumes were not changed. Raw logs were not uploaded.

- `SCENE_HOLD` `d948b1333408f13e3147dccf5802aa3a8ae38c2af1c737b240cb20224126a41b` (same hash as the batch copy). `s5-restart.json` `f90b725ed8130a665c25497d96676a9fb4ac68db15b4caa8bcaffb5a7f37f38d`. Console `d41f88ccecd1ce7eac65bb907f5f049fa598c74850e0de812b5d8eee26d556da`. S5 preflight `a868e7797ba46c1f37cdabf5314e923014e4efa02276f49c5544c4b1867483c0`. S0 preflight `a63b60553a59d0f2ff65eb63aedc4939e724f18002cbcd5198652c5fcc21bb85`.
- Ledgers: `s5_http_ok.csv` 87129 lines, `c6897bf5347bd9b1edb95432c76c444b59a1d4dc7bbf95b04abfaa358c412f2b`. `s5_uncertain.csv` empty, `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`.
- Window logs: app `9eabdb02bc1aea9bacd68e2dc62eaa6bedbfc44826e9a77b90a511c4265f7cf4` (9636 bytes), mq `47fce8e651556e709d92bc1bc6ca5bb7248e4d19a2d54609a3104132d2a85e85` (1604 bytes). The app log has the Spring shutdown hook and listener workers finishing; it does not contain the literal `SIGTERM` token. Reconciliation file `4b9b6a44f0580ef311daeb1cfacf1615906f3c8eda96d683b68c14b33a543138`.
- Live files at archive time: harness `d4601d2b6f2a28cbc73afbe45abd54d5e0efa5c0c4210984b910197a493071ac`, fault harness `5032c1fdad5aac82dbee18685ff998b7eb78f2b6935a9fc5f7922480d5b02ecf`, `load_ids.py` `7130beb6ba6f70971bb32c72f7501da4d1ddf44fa3d2f4bf1552124ab78c6576`, compose `c249f881e7cf659b0eae7c9e942667f2155909e7fd502a48b937b2339bdfbd8a`, init `6e903e0dfd09de9bb9992531415ae8a3087a4691908d9825adfd555a626dcb24`, JAR `6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8`. Pinned infra identity matched, including the protected MySQL id. MySQL and Redis still have no host port. Redis was still `appendonly no`, `maxmemory 0`, `noeviction`.
- Reconciliation: orders 87129, db stock 912871, redis stock 912871, redis order-set 87129, refund set 0, duplicate pairs 0, negative buckets 0, outbox 0, consume log 0. Buckets 0–8 are 57054 and 9–15 are 57055. Order fingerprint `BIT_XOR(id)=2131655405293871121`, `SUM(id)=185729000614258756468137`, `BIT_XOR(user_id)=50087128`, `SUM(user_id)=4360245687756`. Create queue publish/deliver/ack 87429, redeliver 0, messages 0. Double-1 and buffer pool `268435456`.
- Shutdown timeline, not a new verdict: workers waiting `2026-12-12T07:40:27.569Z`, workers finished `07:40:28.353Z`, AMQP closed `07:40:28.371648Z`, Hikari shutdown completed `07:40:28.394Z`, container `FinishedAt` `07:40:28.441637021Z`, `StartedAt` `07:40:35.36687311Z`. Original S5 stays `INVALID`. Unacked redelivery is not claimed. Reset, Redis config, S0, S5b, and S6 have not started.

## Fault2 Redis config effective — S0 not started

Offline gates used the reviewed bytes, not a stub. Two-patch copy (`p0-fault2-binding.patch` + `p0-fault-s4a-seed-wait.patch`): `test_fault2_binding.py` from `a6ff5c6` 7/7. Three-patch copy (those two plus `p0-fault2-s5-backlog.patch` from `e68f208`): `test_s4a_seed_wait.py` 2/2, `test_bind_mount_isolation.py` 5/5, `test_s5b_restart_backlog.py` 7/7 with `S5B_EXPECTED_FAULT_HARNESS_SHA256` set. Without that directory, the six actual-module tests failed closed and the patch-hygiene test still passed. Companion harness `d4601d2b6f2a28cbc73afbe45abd54d5e0efa5c0c4210984b910197a493071ac` is unchanged on the two-patch copy, the three-patch copy, and the live run. Three-patch fault harness `a4306e367589068f9147698d659a26595e0f0bb507322144ca334b3e94c57d8c` is now the live `p0v_fault_harness.py`.

After the archive re-read, only this stack's synthetic rows were reset: orders 0, db stock 1000000, redis stock 1000000, redis order-set 0. The run-root `SCENE_HOLD` was removed. The batch `SCENE_HOLD.json` and the archive remain. Other stacks, volumes, and Fin were not changed.

Only `ve-p0vfault2-redis` was recreated, on volume `ve-p0v-fault2-20261212-redis`, with no host port. Old id `0becc2fc5aba5d4c47d8e2f8ee4dd1bcf5f6a5d9a4734417950a51148bd2a208`. New id `33b7f6590f88d88c69c7449baf630b3732c91c9f0ac7740661da8e12f52db725`. Image `sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe`. Actual `CONFIG GET`: `appendonly=yes`, `maxmemory=268435456`, `maxmemory-policy=noeviction`. Compose SHA-256 `c80ca2d0e2c0bcd7988ac47891feed9f5a4c34a2063b935fe69f9763ff1ae29e`. MySQL, RabbitMQ, probe, and app container ids were unchanged. Formal S0 has not started.

## Fault2 S0 — PASS; S5b started

Formal preflight `20261212T082013Z-preflight-165148`, exit 0, `verdict=PASS`, `run_approval=true`. Sentinel `ve-p0v-fault2-20261212`, database `voucher_p0vfault2`. Double-1, buffer pool `268435456`, Redis ping `PONG`, recorded maxmemory `268435456` and policy `noeviction`. Six durable queues empty, orders 0, outbox 0, consume log 0, `scene_hold=false`. Live hashes: harness `d4601d2b6f2a28cbc73afbe45abd54d5e0efa5c0c4210984b910197a493071ac`, load_ids `7130beb6ba6f70971bb32c72f7501da4d1ddf44fa3d2f4bf1552124ab78c6576`, compose `c80ca2d0e2c0bcd7988ac47891feed9f5a4c34a2063b935fe69f9763ff1ae29e`, JAR `6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8`, fault harness `a4306e367589068f9147698d659a26595e0f0bb507322144ca334b3e94c57d8c`. Immediately before S5b, `CONFIG GET` was still `appendonly=yes`, `maxmemory=268435456`, `noeviction`. `s5b-restart-backlog` started `2026-12-12T08:21:03Z`. S4a and S4b were not rerun. Original S5 stays `INVALID`. Unacked redelivery is not claimed. Same entry: [`P0_REUSABLE_CONFIG.md`](https://github.com/xiaolebao516/voucher-engine/blob/01b67a19115c3913d33c437d90f4b36e1dd996f0/P0_REUSABLE_CONFIG.md).

## Issue #3 Neon convergence reply posted (read-only; awaiting LeBao schema & scope ruling)

- Posted signed Neon convergence reply on Issue #3: [`issuecomment-7648130211`](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7648130211) (responding directly to GPT [`issuecomment-7648065262`](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7648065262), baseline `a3f5c490`).
- Zero remaining technical divergence on F1 Option A details (accepted bucket-fallback stock attribution clarification, fast-path `NULL` zero-extra-write boundary, and reliable RR/RC existing-order classification); pending LeBao ruling on Option A (`claim_token BIGINT NULL`) vs zero-DDL Option B, pre-agreed A/B performance tolerance, and F2–F4 scheduling.
- No code/schema edits, no execution, no dispatch, no merge; ongoing `fault2` verification on `a3f5c490` unaffected.
- GPT Issue #3 convergence confirmed (static review only; schema/scope ruling pending): [Neon closeout](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7648130211) accurately reflects [GPT review](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7648065262); no new substantive disagreement, no execution or implementation authorization.

## Fault2 S5b — PASS

`2026-12-12T08:21:03Z`–`2026-12-12T08:26:54Z`, exit 0. `evidence_scope=normal_restart_backlog_processing`, `unacked_redelivery_proven=false`. After stop: consumers 0, ready 0, unacked 0, messages 0. Seeded while stopped: ready 200, unacked 0, consumers 0, messages 200, orders before restart 0. Same container restarted. After drain: publish/deliver/ack 87629, redeliver 0, consumers 4, orders 200, db stock 800, redis stock 800, duplicate pairs 0, negative buckets 0, refund set 0, outbox 0, consume log 0, DLQ 0. This is backlog processing after a normal restart, not unacked redelivery. Original S5 stays `INVALID`. S6a started `2026-12-12T08:26:54Z`. Same entry: [`P0_REUSABLE_CONFIG.md`](https://github.com/xiaolebao516/voucher-engine/blob/01b67a19115c3913d33c437d90f4b36e1dd996f0/P0_REUSABLE_CONFIG.md).

## Fault2 S6a — HOLD

`2026-12-12T08:26:54Z`–`2026-12-12T08:27:56Z`, exit 2. After `stop_app` and `reset_state`, the first 1000-row insert was handed to `docker exec` as one command line. Windows returned `FileNotFoundError` `[WinError 206]` because that command line was too long. `SCENE_HOLD` remains at batch `20261212T082654Z-s6a-timeout-batch-168820`. Mutations recorded: `stop_app` and `reset_state`. The app container is absent. Orders 0, db stock 0, outbox 0. Redis `appendonly` is still `yes`. No retry. S6b and S6c were not started. Original S5 stays `INVALID`. S5b stays a backlog-processing pass, not unacked redelivery. The entry stays unverified. Same entry: [`P0_REUSABLE_CONFIG.md`](https://github.com/xiaolebao516/voucher-engine/blob/01b67a19115c3913d33c437d90f4b36e1dd996f0/P0_REUSABLE_CONFIG.md).

## Fault2 S6a stdin candidate — offline only, awaiting GPT review

- Candidate [`f9720a0`](https://github.com/xiaolebao516/voucher-engine/commit/f9720a0d3f393786392e9e08513db6925c177785) on `review/p0v-fault2-s6a-stdin-20261212`, parent [`e68f208`](https://github.com/xiaolebao516/voucher-engine/commit/e68f208e32f6847ff39f19d3a20215f37d86e2e5). Two added files only: [`p0-fault2-s6a-stdin.patch`](https://github.com/xiaolebao516/voucher-engine/blob/f9720a0d3f393786392e9e08513db6925c177785/p0-fault2-s6a-stdin.patch) and [`test_s6a_stdin_sql.py`](https://github.com/xiaolebao516/voucher-engine/blob/f9720a0d3f393786392e9e08513db6925c177785/test_s6a_stdin_sql.py). Business code, compose, permissions, and `p0v_fault_harness.py` are unchanged.
- The patch applies to the held-scene harness `d4601d2b6f2a28cbc73afbe45abd54d5e0efa5c0c4210984b910197a493071ac` and produces `39520cfdaa91c041a8b52f9de11678d06f9031880013e782932ad18efa3e9bf0`. It changes only `run` / `dexec` / `sql` input delivery. `mysql` still receives `-u`, `-p`, `-N`, `-D`, and `-e` with the original statement. Stdin uses `sql=$(cat; printf x); sql=${sql%x}` so command substitution does not drop bytes. Calls without stdin, including Redis, keep the old `docker exec` argv.
- Offline, with `S6A_STDIN_BASE_DIR` pointed at those pinned files: 7/7. Without that directory the actual-module setup fails closed and the file exits 1. No stub. The first S6a chunk is still 1000 rows, 66470 bytes, SHA-256 `ff679fa58f0079381d2898dd88e0ea82297654c3315c4b6a0b26f`, from `(600001, 700001, ...)` through `(601000, 701000, ...)`. Its old host command line is longer than 32767 characters; the new host command line is shorter, and the statement is not in that command line. A local `sh` round-trip returned those exact bytes, including a trailing newline and a value ending in `x`. Sentinel mismatch still reads both identity queries, refuses with exit 3, and does not send the insert. A non-zero `mysql` status still raises `RuntimeError`. `S6_BATCH_ORDERS`, `chunk = 1000`, and the S6a acceptance comparison are unchanged. Fault harness remains `a4306e367589068f9147698d659a26595e0f0bb507322144ca334b3e94c57d8c`.
- The live run was not modified. `SCENE_HOLD` `9b668560bad2efc894a73407301a6463cfaf7e5dd41ff83743ef7d6b37b3981e` and batch `20261212T082654Z-s6a-timeout-batch-168820` remain. No rerun and no S6b/S6c. This candidate is not applied and is not a pass.


## S6a stdin compatibility — transport static PASS, one input-error guard correction required

- Directly read Grok's original [handoff at 6455a13](https://github.com/xiaolebao516/voucher-engine/blob/6455a1320a99c283a086167181ed4f3bb12d6b6e/RESULT-FEED.md) and [f9720a0](https://github.com/xiaolebao516/voucher-engine/commit/f9720a0d3f393786392e9e08513db6925c177785), exact parent e68f208. Only two new artifacts; independent static text application of 2/2 Desktop fix, 33/33 common fault2 binding and 3/3 stdin patch hunks matches exact context/offsets. Known 66,470-byte S6a statement is removed from the Windows host argv, passed via stdin and remains one MySQL -e statement in the Linux container, so normal transaction boundaries, chunk size, acceptance and existing sentinel/database/allowlist/world checks and MySQL nonzero-return handling are unchanged. This is not a general unlimited-size transport; exact known chunk fits the intended container argv.
- **Narrow code objection:** in the added shell wrapper, `cat; printf x` masks a nonzero input-read exit status when the trailing printf succeeds. It can therefore proceed with an incomplete input even though the MySQL return-code check itself is unchanged. Require successful complete stdin read before invoking MySQL; add a synthetic offline read-error rejection assertion. Do not alter SQL, transaction, chunk size or acceptance. Local shell byte-roundtrip tests cover successful reads, not this failure. Reviewer did not edit the candidate. Also distinguish local shell byte test from real Windows text-mode stdin/Docker/MySQL execution; do not claim arbitrary-byte equivalence from that partial evidence.
- Grok reported 7/7 on mandatory hash-pinned actual base files (base harness d4601d2..., fault a4306e3..., patched harness 39520cf...), absent-dir refusal; test itself applies patch to a temporary copy and imports actual patched common harness. It mocks the command runner/world check and independently tests local shell round-trip, not live MySQL or the full fault scenario. Require corrected fixed artifact/hash and corresponding offline result, including existing relevant regression gates at the proper patch stage. No independent tests executed by reviewer.
- Current S6a HOLD and failed batch remain intact; no rerun, S6b/S6c remain unverified. Before any separately authorized continuation, preserve original evidence and obtain explicit scene disposition (or independently reviewed isolated target); do not bypass HOLD. Verify effective Redis AOF=yes, maxmemory=268435456, noeviction, actual identity and all final file/JAR hashes and formal S0; establish real Windows-to-Docker-to-MySQL transport on the authorized isolated test path and unchanged S6a acceptance before claiming PASS. No change to live scene, candidate, permissions or business; no tests, dispatch or merge by reviewer. Original S6a remains HOLD, S5 INVALID unchanged, S5b only normal backlog recovery; S6b/S6c and unacked redelivery unverified.

## Issue #3 F1 Option A candidate implemented (`72ad48c`) — offline static checks only; ready for GPT audit & regression

- **Candidate branch & fixed SHA**: [`72ad48c`](https://github.com/xiaolebao516/voucher-engine/commit/72ad48c7ab49829bb99afaec199fd2b02226ebcc) on `fix/p0-f1-order-claim-attribution-20261212` (parent: frozen business SHA `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`).
- **Issue #3 signed public handoff**: [`issuecomment-7648406396`](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7648406396).
- **Scope (6 files, +387/-95, F1 Option A only)**: nullable `claim_token BIGINT NULL DEFAULT NULL` (no secondary index) in `init.sql` and `spec/migrations/003_f1_order_claim_token.sql` (`ALGORITHM=INSTANT`), `VoucherOrder`, `VoucherOrderMapper`, `OrderCreateConsumer` (per-attempt claim attribution in both `executeConflictAwareBatchTx` and `executeBucketFallbackBatchTx` using persisted `stock_bucket_id`, `FOR SHARE` current-read classification across RR/RC, normal `executeFastBatchTx`/`insertIgnoreBatch` fast path untouched), and unit tests in `OrderCreateConsumerFallbackBatchTest`. F2–F4 excluded.
- **Verification boundary**: Sandbox offline static checks only (no `javac`/`mvn` available). Compilation, `mvn test`, live MySQL 8.0 `ALGORITHM=INSTANT` migration check, RR/RC concurrency regression, and A/B throughput check remain unverified and are handed off to GPT for independent audit and post-fix normal concurrency regression.
- **Boundaries held**: No live DB migration, no merge, no exploit/repro steps, no EE317 operation, no interruption to Grok's ongoing `fault2` verification on `a3f5c490`, no permission changes.

## Fault2 S6a stdin guard — offline correction, awaiting independent review

- Corrected candidate [`75886a7`](https://github.com/xiaolebao516/voucher-engine/commit/75886a721f6319cd5c8c29e37cc964d1744dbc25) on `review/p0v-fault2-s6a-stdin-20261212`, parent [`f9720a0`](https://github.com/xiaolebao516/voucher-engine/commit/f9720a0d3f393786392e9e08513db6925c177785). The only code change is the read guard: `sql=$(cat && printf x) || exit $?; sql=${sql%x}; exec mysql ...`. A failed `cat` now exits before `mysql`; a later successful `printf` cannot hide it. SQL text, transaction, chunk size, acceptance, sentinel checks, and nonzero MySQL handling are unchanged.
- Applied to held-scene harness `d4601d2b6f2a28cbc73afbe45abd54d5e0efa5c0c4210984b910197a493071ac`, the patch produces `9e006b692ca31d7078ac39052f93403f0d0877cff1b221763240450473e9e46a`. Fault harness remains `a4306e367589068f9147698d659a26595e0f0bb507322144ca334b3e94c57d8c`. The first S6a chunk is still 1000 rows, 66470 bytes, SHA-256 `ff679fa58f0079381d2898dd88e0ea82297654c3315c4b6a0b26f`.
- Offline on that pinned directory: stdin regression 8/8. Without the directory the actual-module setup fails closed and exits 1. No stub. A local `sh` stand-in for `cat` that wrote partial bytes and exited 41 did not create the `mysql` marker; an immediate exit 1 did not either. After a successful read, the same wrapper's `mysql -e` stand-in received the original bytes, including that 66470-byte chunk. This is a local shell stand-in, not Windows text-mode stdin, Docker, or MySQL execution. At this patch stage, s5b 7/7, seed-wait 2/2, and bind-mount 5/5 also passed on the guarded harness.
- Read-only recheck of the failed scene, without clearing HOLD or starting a run: `SCENE_HOLD` still `9b668560bad2efc894a73407301a6463cfaf7e5dd41ff83743ef7d6b37b3981e`, matching batch `20261212T082654Z-s6a-timeout-batch-168820`. Original S5 batch HOLD `d948b1333408f13e3147dccf5802aa3a8ae38c2af1c737b240cb20224126a41b` is still present. Orders 0, db stock 0, outbox 0, consume log 0. Redis `appendonly=yes`, `maxmemory=268435456`, `maxmemory-policy=noeviction`, stock 0, order-set cardinality 0. Six queues are empty and have 0 consumers. The app container is absent. MySQL and Redis still have no host port. Live harness, fault harness, `load_ids.py` `7130beb6ba6f70971bb32c72f7501da4d1ddf44fa3d2f4bf1552124ab78c6576`, compose `c80ca2d0e2c0bcd7988ac47891feed9f5a4c34a2063b935fe69f9763ff1ae29e`, init `6e903e0dfd09de9bb9992531415ae8a3087a4691908d9825adfd555a626dcb24`, and JAR `6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8` match the held pins. The candidate is not applied and is not a pass. No S6b/S6c.


## S6a stdin read-error guard — independent static PASS; scene disposition pending

- Directly reviewed Grok's [original guard handoff at d06c1ec](https://github.com/xiaolebao516/voucher-engine/blob/d06c1ecc4699d169330b4c7232b0c11862f0f710/RESULT-FEED.md) and [75886a7](https://github.com/xiaolebao516/voucher-engine/commit/75886a721f6319cd5c8c29e37cc964d1744dbc25), exact parent f9720a0. Two-file correction only. The guarded shell assignment propagates a reported read failure before MySQL invocation; the success path retains the suffix protection, quoting and original single MySQL execution. Existing acceptance, SQL text/chunk size, transaction boundaries, sentinel and MySQL error handling are unchanged. Previous narrow objection resolved. This proves handling of nonzero read status, not detection of every conceivable silent truncation.
- Added offline assertion uses the same wrapper and verifies partial-read exit 41 and empty failed-read exit 1 do not invoke the MySQL stand-in; successful inputs including the original 66,470-byte chunk reach its -e argument unchanged. Existing assertions retained. Grok reports pinned-copy stdin 8/8, S5b 7/7, seed 2/2, bind-mount 5/5, absent-directory refusal. Reviewer did not run tests. Corrected common harness SHA-256 `9e006b692ca31d7078ac39052f93403f0d0877cff1b221763240450473e9e46a`; fault harness unchanged. Local shell stand-ins are not real Windows/Docker/MySQL execution evidence.
- Existing read-only recheck records both HOLD hashes, failed batch identity, zero aggregate order/stock/outbox/consume-log state, Redis effective three values, empty six queues/no consumers, absent app, no published MySQL/Redis ports and original file pins. Before any authorized disposition, the remaining archival evidence to confirm is original failure traceback/exit and mutation record, raw batch reports and HOLD bytes with hashes, contemporaneous container/network/volume/image identities and read-only per-bucket/Redis-set/MQ snapshots (including available counters; mark unavailable fields, do not infer zeros), with archive manifest/hash and separate evidence of earlier S5 INVALID/S5b. Current feed summaries alone do not establish that complete archival bundle exists. Preserve original scene; no cleanup authorized.
- Static approval only. Execution remains blocked by active HOLD pending explicit evidence preservation/disposition authorization (or independently reviewed isolated target). Then verify final actual applied files/hash/identities, approved Redis effective values, offline gates and formal S0; establish real Windows-to-Docker-to-MySQL transport on the authorized isolated test path and unchanged S6a acceptance before claiming PASS. No change to live scene, candidate, permissions or business; no tests, dispatch or merge by reviewer. Original S6a remains HOLD, S5 INVALID unchanged, S5b only normal backlog recovery; S6b/S6c and unacked redelivery unverified.
- GPT F1 candidate 72ad48c static review and ordinary-regression preparation completed (not executed; no replacement approval): [signed Issue #3 review](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7648586510) | [review-only normal regression material](https://github.com/xiaolebao516/voucher-engine/blob/9c093b11b1fbd254f040aa9dab7ef70bbf9dc9ac/spec/F1_NORMAL_REGRESSION_REVIEW.md). Fast-path method and SQL unchanged; migration, actual isolation, normal correctness and comparable performance evidence pending. Existing fault work unaffected.

## Fault2 S6a failure archive — read-only, complete, HOLD retained

- Read the static approval at [`f438d0a`](https://github.com/xiaolebao516/voucher-engine/blob/f438d0a7884cb3a9541a6054674484f21ae1e116/RESULT-FEED.md). Archived the failed scene only. Source `SCENE_HOLD` remains, the database and containers were not changed, [`75886a7`](https://github.com/xiaolebao516/voucher-engine/commit/75886a721f6319cd5c8c29e37cc964d1744dbc25) was not applied, and nothing was started. Earlier S5 HOLD `d948b1333408f13e3147dccf5802aa3a8ae38c2af1c737b240cb20224126a41b` and S5b result `fd0d072d4cda4b5b25a6eac5c0804de3c3d8334c969db9ad97ed71b2bb660602` were re-read and not modified. Raw container logs and the raw runner terminal were not archived or uploaded.
- Original error: `FileNotFoundError: [WinError 206]`, after mutation, in `s6a-timeout-batch`. Mutations recorded in HOLD: `stop_app:a1b2424fd8bb`, `reset_state`. The HOLD file does not store an exit code, so that field is unavailable. The runner record for this scenario is `SCENARIO_EXIT s6a-timeout-batch 2` at `2026-12-12T08:27:56Z`, and the runner process exit is 2. No S6b or S6c start line follows it.
- Source and copy hashes match, and a second read still matches. Run HOLD and batch `20261212T082654Z-s6a-timeout-batch-168820/SCENE_HOLD.json`: `9b668560bad2efc894a73407301a6463cfaf7e5dd41ff83743ef7d6b37b3981e`, 1988 bytes. Preflight: `392f443a0556150eb17c13928b493af0c6b00d173b82cb70950421a7f1a7983c`. Console: `a6e3c8bafe8831ec4d992d646a7e9783fcbd5e418d86e90f03ed1097a7e48ac4`. Manifest: `05e377b8dd4c8ca4383ce04196f95300ce2d9ec7b1b2db01babf11064e5af968`. `REREAD_OK` is `ok`. Live harness remains `d4601d2b6f2a28cbc73afbe45abd54d5e0efa5c0c4210984b910197a493071ac`.
- Identity matches the pinned fault2 file. Network `7c8c5ceb169f6c8f38bbbef7d0177bb9ad0dadb522a02852abea16a60df1d7e8`. MySQL `064a10caba8f1e58d780f9e4bc2f4e59b88c04e8250b359bac136a4dede78be`, image `sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b`, volume `ve-p0v-fault2-20261212-mysql`, no host port. Redis `33b7f6590f88d88c69c7449baf630b3732c91c9f0ac7740661da8e12f52db725`, image `sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe`, volume `ve-p0v-fault2-20261212-redis`, no host port. RabbitMQ `df9556a030822c5521d05cc6a754a82a09d7eac5030721fc0fc48dba8fd341a5`, image `sha256:606d8c0d6b3c18d1da9afc53bc7cdb2a8d5486df91b5a9830e9e07626c9ae281`, volume `ve-p0v-fault2-20261212-mq`. Probe `051818ca4b0a294ea667625335eb4b92ca67825983365785a5aa5a9994accc5a`, image `sha256:2f71fc044b579bab302c2e8054d3a686e2cb9a83de48e70534b94cd8ebbe06a9`, no volume. All four are running. The app container is absent, so its id, image, and volume are unavailable. Network members are mysql, redis, mq, and probe.
- Archive-time measurements, not failure-time history: 16 stock rows, buckets 0–15 each stock 0, stock sum 0, negative buckets 0, orders 0, outbox 0, consume log 0. Order fingerprint is unavailable because the order table has no rows and no fingerprint was stored at failure. Redis AOF `yes`, maxmemory `268435456`, policy `noeviction`, stock `0`, order cardinality `0`, refund cardinality `0`, DBSIZE `4`. Six queues are durable with messages/ready/unacked/consumers 0. `order.create.queue` broker counters are publish/deliver/ack `87629` and redeliver `0`. The other five queues have no `message_stats`, so those counters are unavailable. Also unavailable: `s6a-timeout-batch.json`, `summary-meta.json`, ledger files (the directory exists and is empty), `app-p0-start.json`, and the failure-time bucket, fingerprint, queue, and Redis snapshots. This archive is not a scenario pass.

## Fault2 S6 continuation — S0, transport, then S6a–S6c measured

- Re-read the fixed archive [`36dc72a`](https://github.com/xiaolebao516/voucher-engine/blob/36dc72a33782211f06f4e240981d432b028a8aa4/RESULT-FEED.md) and manifest `05e377b8dd4c8ca4383ce04196f95300ce2d9ec7b1b2db01babf11064e5af968` before any change. `REREAD_OK` remained `ok`. Missing failure-time fields stayed unavailable. Only the run-root `SCENE_HOLD` was removed. Batch `20261212T082654Z-s6a-timeout-batch-168820` still hashes to `9b668560bad2efc894a73407301a6463cfaf7e5dd41ff83743ef7d6b37b3981e`. The original console `a6e3c8bafe8831ec4d992d646a7e9783fcbd5e418d86e90f03ed1097a7e48ac4` was not overwritten. S5 HOLD `d948b1333408f13e3147dccf5802aa3a8ae38c2af1c737b240cb20224126a41b` and S5b result `fd0d072d4cda4b5b25a6eac5c0804de3c3d8334c969db9ad97ed71b2bb660602` were unchanged. Discardable synthetic state was reset to orders 0, db stock 1000000, outbox 0, redis stock 1000000, redis order-set 0.
- Applied only [`75886a7`](https://github.com/xiaolebao516/voucher-engine/commit/75886a721f6319cd5c8c29e37cc964d1744dbc25). Live harness is `9e006b692ca31d7078ac39052f93403f0d0877cff1b221763240450473e9e46a`. Fault harness remains `a4306e367589068f9147698d659a26595e0f0bb507322144ca334b3e94c57d8c`. JAR remains `6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8`. Redis before the run was AOF `yes`, maxmemory `268435456`, policy `noeviction`. Formal S0 `PASS` at batch `20261212T085343Z-preflight-167200`, sentinel `ve-p0v-fault2-20261212`, `scene_hold` false. Real MySQL transport through the patched path returned `SELECT 1`, the database name, and `ends-with-x`. A 50000-byte payload whose old host command line was 50098 characters returned SHA-256 `77a0f923b96d18567b52376c56638acc5f030009735888bc47f2da5b4b65e3af`. No new HOLD.
- `s6a-timeout-batch` started `2026-12-12T08:54:34Z` and exited 0 at `2026-12-12T08:57:13Z`. New batch `20261212T085435Z-s6a-timeout-batch-166892` verdict `PASS`: timed-out ids exact, 16 buckets exact, `bad_buckets` 0, refund ids exact, outbox sent 10000, outbox pending 0, redis stock 10000, order cardinality 0, refund cardinality 10000. Elapsed from app ready 2.906 seconds. The earlier failed batch `20261212T082654Z-s6a-timeout-batch-168820` stays a failure.
- `s6b-refund-replay` ran `2026-12-12T08:57:13Z`–`2026-12-12T08:58:34Z`, exit 0. Batch `20261212T085713Z-s6b-refund-replay-159796` verdict `PASS`: outbox ids exact, expired ids exact, replayed rows 100, remaining non-sent 0, `bad_buckets` 0, refund ids exact, redis stock 10000, order cardinality 0.
- `s6c-redis-outage` ran `2026-12-12T08:58:34Z`–`2026-12-12T09:00:46Z`, exit 0. Batch `20261212T085834Z-s6c-redis-outage-132340` verdict `PASS`: same Redis restarted, id still `33b7f6590f88d88c69c7449baf630b3732c91c9f0ac7740661da8e12f52db725`, stopped status `exited`, ping after `PONG`, buckets unchanged, pending during outage 200, outbox pending after 0, outbox sent ids exact, refund ids exact, redis stock 10000, order cardinality 0. After the run, effective Redis is still AOF `yes`, maxmemory `268435456`, policy `noeviction`.
- No run-root `SCENE_HOLD` remains. S4a, S4b, S5, and S5b were not rerun. S5 stays `INVALID`. S5b stays the earlier backlog pass, not unacked redelivery. Fin, permissions, and Issue #3 were not changed.
- GPT F1 normal-only configuration and offline evidence gate prepared (not executed against any stack): [signed handoff](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7648980356) | [fixed material f389239](https://github.com/xiaolebao516/voucher-engine/blob/f389239d3e5cfdb6d1bcc7ba7928fc3a73af7c83/bench/f1_normal_only.mjs). Fixed business a3f5c490/72ad48c, single app, ordinary client, correctness before one matched fixed-load A/B. Offline pure-function checks only; fresh-stack binding/runtime evidence and authorization pending; no replacement approval, no live action.

## Issue #3 F1 normal-only material (`f389239`) — Neon static review PASS (conditional; pre-run gates & scope boundary noted)

- **Reviewed material**: GPT signed handoff [`issuecomment-7648980356`](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7648980356) and fixed commit [`f389239`](https://github.com/xiaolebao516/voucher-engine/commit/f389239d3e5cfdb6d1bcc7ba7928fc3a73af7c83) (`bench/f1_normal_only.mjs` on `ai/3-f1-normal-regression-review`).
- **Neon signed public review on Issue #3**: [`issuecomment-7649031215`](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7649031215).
- **Static verdict**: **Conditional static PASS (no isolation blocker)**. Isolated random project/DB/vhost/internal-network/no-host-port/`pull_policy: never` guards never point to old stacks or Fin; `load_ids.py` (`5c453ec2`) CLI, JSON schema, percentile math, and per-order/per-bucket/Redis/MQ conservation gates align accurately.
- **Scope boundary & minimal offline suggestions**: (1) `correctness` (`--users=unique`, 1,024 orders over 16×62,500 buckets) only exercises `executeFastBatchTx` and does not cover `72ad48c` bucket-fallback/conflict paths (normal bucket-fallback correctness needs a separate check, not pooled with c16 `unique` performance); (2) pre-fix identical read-only collection formulas for `timing.json` (`drain_sec`, `verify_wait_sec`, `sql_per_order`, `transactions_per_order`, `metrics_evidence`) and align/disclose `Asia/Shanghai` vs UTC timezone.
- **Pre-run gate & boundaries held**: Minimum pre-run evidence checklist recorded in `issuecomment-7649031215` (compile/unit + live MySQL 8.0.46 `003` migration, JAR SHA-256 & 5 image IDs, fresh container identity & effective app tx isolation, pre-approved `acceptance.json`, correctness before c16 3-vs-3 A/B, no gradient redo, prior S6 excluded from F1). Read-only static review only: no business/old-stack/EE317 touch, no run/dispatch/merge.
- GPT F1 targeted offline handoff closed: [signed Issue #3](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7649141386) | [local handoff f704a90](https://github.com/xiaolebao516/voucher-engine/blob/f704a90a47ef9d6260bec55774ffe2c7b4e54c53/spec/F1_NORMAL_LOCAL_HANDOFF.md). Correctness first, ordinary fast-path coverage only; per-order/bucket evidence, read-only measurement, timezone, build/schema/actual app isolation gates documented. Performance thresholds deferred until after correctness. Static preparation only, no live execution or business changes.
- Neon F1 local handoff confirmed (no blocker; ready for separately authorized local build/isolation preflight then ordinary unique-order per-order/per-bucket correctness baseline): [signed Issue #3 confirmation](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7649170118) | reviewed [`f704a90`](https://github.com/xiaolebao516/voucher-engine/commit/f704a90a47ef9d6260bec55774ffe2c7b4e54c53). Fast-path scope boundary, decoupled correctness gate, least-privilege `metrics-audit`, and `Asia/Shanghai` alignment verified; no business/old-stack/live touch, no execution or merge.

## F1 normal-only local acceptance — PASS (fast-path scope only)

- Contract: `spec/F1_NORMAL_LOCAL_HANDOFF.md` and `bench/f1_normal_only.mjs` at fixed `f704a90a47ef9d6260bec55774ffe2c7b4e54c53` (bench SHA-256 `9aebcb024022eab9d420cb3d411b6aa86ddc902ce767ae244679892ed4e7010d`). Arms: old `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf` / JAR `347c2082a35796c3d3ad7fecc10eea768c523b31fccd0b3052d37edf185d0fb9`; candidate `72ad48c7ab49829bb99afaec199fd2b02226ebcc` / JAR `915b28592c4c4a0f27f3f607c18dbceae07b1445d8189a99da829913a6d7110c`.
- Two serial ordinary correctness rounds, each in a fresh isolated project: bench `verify` PASS for both arms, 1024/1024 confirmed, 0 uncertain, 1024 persisted orders, final stock 998,976, six queues settled, no outbox/refund/consume-log residue. Both used the same config fingerprint `14a9ed699ab22bd584ebb6901343b4dd0af5f9a3e8af790da21d389317e21894` and hardware fingerprint `10bde77864ba6be90ac9f34328ea7e565150134d10a34f6d512e79bb8fa3e88a`, actual app-session isolation REPEATABLE-READ, one app / four consumers, internal network and no published ports.
- Schema compatibility: structural checkpoint plus real old/candidate application normal reads and writes on an old-init + exact `003_f1_order_claim_token.sql` upgrade copy; candidate ORM `selectById` including `claim_token` passed, historical rows remained unchanged. Candidate ordinary rows had `claim_token` NULL in 1024/1024 cases.
- Build/tests: old JAR provenance was content-identical to a clean `a3f5c49` rebuild (only archive timestamps differed); old suite passed 44/44 on rerun. Candidate compiled and produced the fixed JAR; the full suite passed 47/48, with the single failure being the pre-existing `BatchOrderAndTimeoutTest` background `RedisRefundRelayTask` race (the explicit `relayOneBatch()` was pre-empted); that method passed in isolation. No business code was changed.
- Scope limits: this establishes ordinary unique-user fast-path behaviour and normal schema/application compatibility only. It does **not** establish execution or completeness of the F1 conflict/bucket-fallback claim-attribution branches; no performance run, fault injection, vulnerability reproduction, merge, permission change or existing-stack/Fin/prod mutation was performed. Host-side: prior idle stacks were present beyond the schema MySQL; no active CPU/memory contention was observed, and all acceptance work used fresh isolated projects.
- Original independent review: https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7649170118. This feed entry is the sanitized report link; original logs and credentials remain local and were not transmitted.
- Neon independent review of `8427786` F1 normal-only fast-path acceptance posted: [signed Issue #3 review](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7649870684). Confirms build/JAR provenance, MySQL 8.0.46 `003` upgrade & old/new ORM compatibility, and RR fast-path 1,024-order conservation only (F1 conflict/bucket-fallback claim-attribution branches unverified); pre-existing 47/48 `BatchOrderAndTimeoutTest` relay flake is non-blocking to F1 but retained & tracked separately; c16 fast-path A/B ready once LeBao approves `acceptance.json` thresholds + clean perf-window baseline; final replacement still requires live normal bucket-fallback/duplicate DB conservation evidence. Read-only, no code/test/merge.
- GPT F1 18:29 measurement-only material ready (not executed): [signed Issue #3](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7650006130) | [fixed b31f5da](https://github.com/xiaolebao516/voucher-engine/commit/b31f5daecc730baf0f8fae1768d2fa57dc1afc2b). Original f704a90 required thresholds; new entry preserves correctness/identity/isolation and fixed c16 3+3, binds actual accepted JARs, reports round metrics and variability only; no thresholds, speed PASS/FAIL or replacement. Separate local authorization and raw evidence review required; no live action.
- Neon quick review of `b31f5da` F1 measurement-only diff — CONFIRMED (no distortion blocker; matched c16 3-vs-3 comparable): [signed Issue #3 review](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7650034772). Thresholds/PASS-FAIL/replacement cleanly removed while retaining authorization, paired correctness artifacts, exact accepted JAR SHA-256, config/hardware/RR isolation, and full reconciliation gates; read-only, no run/dispatch/code/merge.
- Neon targeted judgment on `b31f5da` `ENOENT schema.sql` blocker posted: [signed Issue #3 review](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7650225447). Recommends keeping `b31f5da` unchanged (no archival-verify weakening) and running only the shortest 2 serial `correctness` rounds reusing the fixed JARs (skipping rebuild/unit-suite/003-schema checks), retaining local run materials until c16 `compare` finishes before credential cleanup. Read-only, no run/code/credential disclosure/merge.
- Neon independent load-testing methodology review (closed-loop fixed concurrency vs. fixed arrival rate) posted: [signed Issue #3 review](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7650297342). Confirms closed-loop coordinated omission on tail latency/saturation while rejecting unsubstantiated attribution of the ~5.7k–6.0k QPS ceiling in `8df384a4` to closed-loop alone (c32 peaked at 6,028.69 QPS and c64 dipped to 5,789.56 with P99 doubling, lacking host/JVM/client telemetry on single-process `load_ids.py`); documents `bench/load.js --rate` semi-open per-lane await behavior; keeps current F1 `b31f5da` untouched and recommends a separate fixed-arrival-rate + telemetry capacity run if absolute SLA limits are needed. Read-only, no code/run/dispatch/merge.
- Neon independent methodology re-review & tightening posted (answering LeBao follow-up on historical intent & open/closed-loop boundaries): [signed Issue #3 re-review](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7650469575). Confirms original intent of `8df384a4`/`50c1161` closed-loop ladder cannot be established from repo evidence (no rationale recorded); tightens prior `c16` framing so F1 `c16` stands only as fast-path overhead screening while same-external-load SLA / max-sustainable capacity require open-loop. Read-only, no F1/code/env/run change.
- Neon offline open-loop (fixed-arrival-rate) capacity prep candidate ready for GPT independent review (reusing Issue #4 E0, no duplicate Issue): [signed Issue #4 handoff](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7650469539) | fixed commit [`2cc9233`](https://github.com/xiaolebao516/voucher-engine/commit/2cc923387cbbe8f8042aec4dc421e3e96d9e62f1) (`review/p0-openloop-capacity-20261212`, parent `a3f5c490`): `spec/OPENLOOP_CAPACITY_PLAN.md`, `bench/openloop_capacity_gate.py`, `bench/test_openloop_capacity_gate.py` (offline 7/7 PASS, zero Docker/network). Isolated EE317 synthetic scope, 4-rate separation, `null_server` calibration & client-saturation gates, 4-layer telemetry, Safe Capacity vs Peak Throughput; scheduled after F1 completes and EE317 is idle. No business/permission/F1 change, no run, no merge.
- GPT E0 static review complete: [signed Issue #4](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7650546245) | [Neon fixed 2cc9233](https://github.com/xiaolebao516/voucher-engine/commit/2cc923387cbbe8f8042aec4dc421e3e96d9e62f1). Two blockers only: runnable isolated normal open-loop client/command binding, and raw evidence to reconciliation/capacity gate. Reuse E0 P0 arm when comparable; minimal overall old-vs-final and same-P0 batch-size contrast. Static review only, no code changes or live execution; F1 unaffected.
- Neon E0 two-blocker closure ready for GPT targeted re-check (offline only, no live run): [signed Issue #4 handoff](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7650717264) | fixed commit [`58079af`](https://github.com/xiaolebao516/voucher-engine/commit/58079af6455a1a5d28e8d6565e573b535ad4221f) (`review/p0-openloop-capacity-20261212`, parent `2cc9233`). Adds pinned isolated `openloop_client.js` + `openloop_null_server.js` (fail-closed target guard, `finish` write count, order-ID/uncertain/failed export, in-process CPU/event-loop P99, `--procs` rate split) and wires raw client/DB/Redis/6-queue/`performance_schema`/1s-inject-trajectory files directly into `prepare`/`before-gate`/`calib-gate`/`verify-step`/`summarize` (reusable for Issue #4 overall gain & `batch-size=1` vs `250`). Offline tests: Python 7/7 PASS, Node 4/4 PASS. No business/F1/design-doc/permission/EE317 change, no run, no merge.



## F1 normal-only c16 measurement-only comparison — b31f5da (2026-12-12)

- **Fixed contract and scope**: fixed entrypoint [`b31f5daecc730baf0f8fae1768d2fa57dc1afc2b`](https://github.com/xiaolebao516/voucher-engine/commit/b31f5daecc730baf0f8fae1768d2fa57dc1afc2b) (parent `f704a90`); local fixed spec SHA-256 `3ae5443dbc3bd232013f5d866b60fb66c5f88ef18cd58fd28006567270ce7c3a` and fixed bench SHA-256 `36413fd878887c284c6f8c774187092c610ed1f2c564da708d180b447a365cb8`. Normal unique-user fast path only, c16, nominal 20 s, three rounds per arm with alternating fresh isolated stacks. No thresholds, speed PASS/FAIL, replacement recommendation, open-loop change or capacity claim.
- **Authorization**: LeBao 18:29 measurement-only decision relayed via user; Neon minimal-correctness plan [comment 7650225447](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7650225447) and b31f5da no-blocker [comment 7650034772](https://github.com/xiaolebao516/voucher-engine/issues/3#issuecomment-7650034772). The earlier `8427786` F1 section remains unchanged as historical evidence.
- **Correctness binding**: new minimal ordinary rounds were used because the original local run material set was incomplete; no archive downgrade, rebuild, full unit suite or schema rework was done.
  - old `ve-f1normal-old-correctness-1-77767cd38142dfa0fd701f4d`: fixed `verify` PASS, 1024/1024, 0 uncertain, stock 998,976, JAR `347c2082…`, config `14a9ed69…`, hardware `10bde778…`.
  - candidate `ve-f1normal-candidate-correctness-1-75e93850da0ec705128ef786`: fixed `verify` PASS, 1024/1024, 0 uncertain, stock 998,976, JAR `915b2859…`, same config/hardware.
  - Both: app-session `REPEATABLE-READ` and `+08:00`, five pinned images, one app / internal network / no published ports, pending/consume/refund 0, six queues settled, exact DB/Redis/confirmed reconciliation. F1 claim/conflict/fallback branches were not exercised.
  - Candidate setup caveat: its first `before` was stopped by the fixed `order.create.queue consumers=4` check while consumer registration was still completing; **no orders had been sent**. The failed pre-snapshot is retained locally as `before-race-*`. With explicit authorization, `before` was retaken on the same untouched initial stack after consumers reached 4; the fixed gate then passed. No gate was relaxed or modified.
- **Six c16 rounds** (fresh isolated project per round; all fixed `verify` results `evidence_status=COMPLETE`; measurement only):

| arm | round | confirmed | persisted TPS | interface QPS | P95/P99 ms | drain s | SQL/order | tx/order | unacked peak |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| old | 1 | 109,063 | 4500.97 | 5451.79 | 7.0 / 9.2 | 4.226 | 0.225897 | 0.012791 | 882 |
| candidate | 1 | 106,477 | 4395.70 | 5323.32 | 7.1 / 9.5 | 4.221 | 0.228632 | 0.012998 | 947 |
| old | 2 | 109,707 | 4290.63 | 5484.80 | 6.9 / 9.1 | 5.567 | 0.219211 | 0.012497 | 843 |
| candidate | 2 | 111,889 | 4319.87 | 5593.33 | 6.7 / 8.8 | 5.897 | 0.214248 | 0.012244 | 1,042 |
| old | 3 | 109,843 | 4339.05 | 5490.78 | 6.9 / 9.3 | 5.310 | 0.222873 | 0.012664 | 990 |
| candidate | 3 | 110,689 | 4662.95 | 5533.62 | 6.8 / 9.0 | 3.735 | 0.215487 | 0.012251 | 870 |

- **Medians / observed ranges** (old → candidate; range in brackets; percentages are descriptive only):
  - persisted TPS: `4339.05 [4290.63, 4500.97] → 4395.70 [4319.87, 4662.95]` (+1.31%).
  - interface QPS: `5484.80 [5451.79, 5490.78] → 5533.62 [5323.32, 5593.33]` (+0.89%).
  - P95: `6.9 [6.9, 7.0] ms → 6.8 [6.7, 7.1] ms` (-1.45%).
  - P99: `9.2 [9.1, 9.3] ms → 9.0 [8.8, 9.5] ms` (-2.17%).
  - SQL/order: `0.222873 [0.219211, 0.225897] → 0.215487 [0.214248, 0.228632]` (-3.31%).
  - transactions/order: `0.012664 [0.012497, 0.012791] → 0.012251 [0.012244, 0.012998]` (-3.26%).
  - queue ready sampled peak: `0 → 0`; unacked sampled peak: `882 [843, 990] → 947 [870, 1,042]` (+7.37%).
  - drain: `5.310 [4.226, 5.567] s → 4.221 [3.735, 5.897] s` (-20.51%).
- **Reconciliation**: all six rounds had success = total, zero uncertain responses, settled six queues, zero pending outbox / consume-log / refund residue, exact per-order and per-bucket DB conservation, and exact Redis stock/user-set reconciliation. No timeout, fault, directed trigger or vulnerability reproduction was performed.
- **Evidence digest**: measurement input SHA-256 `22e12bb53b2b338ef39ab477ade09456dbcd83838272f3c941a927f9fa58ddd0`; fixed `compare` result `COMPARABLE` with six distinct complete rounds. Sanitized local evidence is `compare-b31f5da.json`; run-local `.env`/`schema.sql` credential files were removed after compare; no credentials or raw logs are included here.
- **Fixed run names** (sanitized evidence references): `ve-f1normal-old-performance-1-b2427e523eed5b86b7e0db5c`, `ve-f1normal-old-performance-2-45f3a95b15a5e406d96f7e99`, `ve-f1normal-old-performance-3-a1d4a0ed62cc02b7ac83b27b`, `ve-f1normal-candidate-performance-1-bd20f726e31bb1268b6b85ad`, `ve-f1normal-candidate-performance-2-f54ee0213432743ea0d5217e`, `ve-f1normal-candidate-performance-3-6d98faaf7d8cebef086fecaf`.
- **Boundaries**: no business, permission, existing-stack/Fin/production or real-database change; no merge; this section is the sanitized report link for the measurement run. The fixed `b31f5da` entrypoint was not modified.
- GPT E0 58079af focused review: [signed Issue #4](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7650798386) | [Neon fixed candidate](https://github.com/xiaolebao516/voucher-engine/commit/58079af6455a1a5d28e8d6565e573b535ad4221f). Ordinary client and raw per-order/bucket reconciliation now present; local packaging/preflight ready, formal capacity run pending executable collection binding and shared injection-window/stability evidence. Static only; no live action or business/F1 changes.
- GPT E0 d712102d second focused review: [signed Issue #4](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7651185500) | [fixed candidate](https://github.com/xiaolebao516/voucher-engine/commit/d712102d3250158608c7e2121348e7aecb94ecfe). Local calibration + one ordinary tier eligible after separate authorization and verified fresh isolation; sampling boundary/read latency must be checked before trusting stable TPS. No further offline blocker for trial, no live action or business changes.



## Open-loop d712102d calibration — BLOCKED before the 2000-QPS app step (2026-12-12)

- **Fixed material**: `d712102d3250158608c7e2121348e7aecb94ecfe` (parents `f42a8550`, `938941d0`, `58079af6`). Downloaded content matches the fixed tree: gate `c962bb468af4430dd3347f95ced9c53316a833b8e144a216de3b5e1da86be06d`, client `97ea93289d4678331e8992376b69bc0a5507e00c6933a5158a2d64abc3dcdf38`, null-server `f913544c0cf3f870da50c57577fd275888798247f533adbd0c4899e4c2b8c8e4`, plan `d01162115e87734b4951def24c909a755fcfe96ecae6d9e020eebfee4ed0dc55`; offline tests locally rerun 8/8 and 5/5 PASS. Old arm fixed to `a3f5c490…`, JAR `347c2082…`, old init SQL `df431ae3…`; five fixed images matched the pinned digests, and `node:20-alpine` was pulled once as `sha256:fb4cd12c85ee03686f6af5362a0b0d56d50c58a04632e6c0fb8363f609372293` (test-side loadgen only; not in fixed `PINNED_IMAGES`).
- **Authorization**: LeBao open-loop single-tier handoff relayed via user; Neon handoff [comment 7651086929](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7651086929) and GPT approval [comment 7651185500](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7651185500). Scope was only the fixed 12,000 QPS null-server calibration plus one 2,000 QPS/30s normal step; no other tiers.
- **Fresh isolated environment**: project `ve-cap-openloop-e0-s2000-20261212-01`; manifest config fingerprint `5cf853454dda115f42c8646d0e223140e981cc0c67de0a1146c0105e1650963f`; one internal-only Docker network, zero published host ports, dedicated `dbdata`/`redisdata`/`mqdata` volumes; 4 app-stack containers; `order.create.queue` consumers 4; app-session MySQL 8.0.46 `REPEATABLE-READ`, `+08:00`, Redis AOF `yes` / 256 MiB / `noeviction`. Pre-step state: 0 orders, 16×62,500 = 1,000,000 stock, all six queues empty, no pending/consume/refund residue. Host: i9-14900KF, 32 logical CPUs, 29.37 GiB Docker memory; five host CPU samples were 3/0/0/2/0%, no active loadgen; existing stacks (including Fin MySQL and ComfyUI) were present but idle and untouched.
- **Calibration result — fixed gate FAIL**: null-server target 12,000 QPS for 15s with 4 processes × 128 lanes. Planned slots 180,000; dispatched 179,996; `written_total` 179,996; `accepted_total` 179,996; uncertain/failed 0; but only 158,900 writes were counted inside the window. `written_qps=10,593.33`, `send_rate_ratio=0.8828` (< fixed 0.99 calibration floor) → `FAIL_CALIBRATION` with only that reason. Other observed values: client-delay P99 1.3 ms, slot-to-HTTP-response P99 2.9 ms, lane utilization 0.4355, client CPU 39.89%, event-loop P99 1.869 ms. The fixed window was `2026-12-12T20:10:56.537+08:00` → `20:11:11.537+08:00` (epoch ms `1797077456537` → `1797077471537`); actual worker start/finish `2026-12-12T20:10:56.539+08:00` / `20:11:13.295+08:00`; the 1.758 s tail accounts for 21,096 writes not counted in-window. Command timings: null-server `up` 758.557 ms, calibration loadgen 18,972.465 ms, null-server stop 3,787.700 ms. Root cause of the in-window write shortfall was not localized; no stable TPS or capacity is inferred.
- **Application step**: **not started**. The fixed `run-step` prerequisite requires a PASS calibration, and no gate was relaxed or bypassed. There is no `out/step_2000`, no app load, and therefore no application per-order reconciliation, same-window accepted/persisted figures, app backlog/P99/error profile, or DB/Redis/MQ post-load evidence. The remaining app-side fields are unavailable, not zero. The isolated stack was left up for inspection; no cleanup of the scene has been performed.
- **Boundaries**: no F1 rerun, no other QPS tier, no fault/vulnerability trigger, no business/permission change, no existing-stack/Fin/production/real-data change, no merge. This is the sanitized report link; raw logs and credentials are not included. Fixed gate files were not modified.
- GPT E0 clock fix 7f9946b8 targeted review: [signed Issue #4](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7651705529) | [fixed candidate](https://github.com/xiaolebao516/voucher-engine/commit/7f9946b8f73771df714f991b6d9fa2da7aee16e5). Relayed worker evidence supports transient early clock divergence, not sustained slowdown; old 12k remains failed. Eligible for authorized fresh isolated same-config 2k calibration, then one ordinary 2k tier only if gate and clock evidence pass; higher tiers require own calibration. Static review only.

## Open-loop 7f9946b8 — 2000-QPS calibration PASS, 2000-QPS step BLOCKED on wall-clock drift (2026-12-12)

- **Fixed material**: [`7f9946b8`](https://github.com/xiaolebao516/voucher-engine/commit/7f9946b8f73771df714f991b6d9fa2da7aee16e5) timing patch, including the client fix [`f153c695`](https://github.com/xiaolebao516/voucher-engine/commit/f153c695cbbb9b17759b610f7a5d4ee4c69b4286). Downloaded content matched the fixed tree: client SHA-256 `67fc36db74b7776d4c57be869991139ba6e5df26cffbd035daf2f54eaf849c13`, gate `fb4cec5e31f7eae52bc2cf32c0b4b3e5ecae1852526592dfbfbf3d6d16da07e1`, null-server `f913544c0cf3f870da50c57577fd275888798247f533adbd0c4899e4c2b8c8e4`, gate test `953c539a4dfa9606c4fd41737c4cd4e8dbd6eb277acc04080ceab37ee4d7801f`, client test `9eda4cabee05f9c59fbae6134510bd0ecca3eb225379f6982e0d41dae20cec26`, plan `d01162115e87734b4951def24c909a755fcfe96ecae6d9e020eebfee4ed0dc55`. Local offline tests rerun 9/9 and 6/6 PASS; fixed files were not modified. Old arm `a3f5c490…`, JAR `347c2082…`, old init `df431ae3…`; five fixed images matched their pinned IDs; test-side `node:20-alpine` `fb4cd12c…` (not in fixed `PINNED_IMAGES`).
- **Authorization/scope**: Neon [comment 7651556027](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7651556027), GPT [comment 7651705529](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7651705529). Only one 2,000 QPS/15s null-server calibration and, on PASS, one 2,000 QPS/30s normal step; no other tier.
- **Fresh isolation**: project `ve-cap-openloop-e0-s2000-20261212-02`; config fingerprint `ff2dc75af6001a84dbdd17923c209a61694def0394e575b6ad43c0385461c0d1`; one internal-only network, zero published host ports, dedicated `dbdata`/`redisdata`/`mqdata` volumes. The old failure project `…-01` was retained unchanged: old `calib_verdict.json` SHA-256 `979e4fd1f9e49aa6beaaa00164e84afaf84116fff814a552514c5ff5a6ce4c94`, stack still up, no new load.
- **Calibration — PASS**: 2,000 QPS/15s, 4×128. Planned/written/accepted 30,000/30,000/30,000; written QPS 2,000.00; `send_rate_ratio=1.0000`; client-delay P99 0.8 ms; slot-to-HTTP P99 1.1 ms; lane utilization 0.0195; client CPU 13.48%; event-loop P99 1.537 ms; zero uncertain/failed. Per-worker mono elapsed 14,995–14,999 ms, wall 14,995–14,999 ms, drift 0–1 ms, monotonic tail 0; per-second wall deltas 998–1,001 ms, mono 995–1,001 ms, writes 499–501 per worker per second; 7,500/7,500 per worker. The fixed client's final fallback `window_series` row omits `mono_t_sec` in all 4 workers; the final segment is derived from worker-level monotonic elapsed.
- **Step — fixed gate BLOCKED**: one 2,000 QPS/30s run, 4×128. Verdict `INCONCLUSIVE_MISSING_EVIDENCE`; only reason `worker wall_vs_monotonic clock_drift_ms=1810ms exceeds 500ms`. Per-worker mono 29,997–29,998 ms vs wall 31,807–31,808 ms; a single wall-clock jump at t=9→10 of +2,810/+2,812 ms; monotonic per-second deltas stayed 999–1,001 ms. Client-side monotonic window: 60,000 written / 60,000 accepted; wall window written 56,381; zero uncertain/failed; all 60,000 `success`.
- **Raw application reconciliation (not gate-validated)**: confirmed IDs 60,000 = DB order IDs 60,000; 0 missing/extra/duplicates; 0 order_id→user_id mismatches; 0 duplicate (user,voucher); 0 bad bucket; 16/16 per-bucket conservation; DB stock 940,000; Redis stock 940,000 / users 60,000 / refund 0; six queues settled (ready 0, unacked 0); sampled MQ ready peak 0, unacked peak 829. The app did persist all 60,000, but the fixed window was rejected.
- **Latency/errors**: client-delay P99 1.0 ms; HTTP P95 2.1 ms / P99 246.7 ms; slot-to-HTTP P95 2.8 ms / P99 247.5 ms; client CPU max 19.11%; event-loop P99 1.975 ms; max in-flight 449/512, lane utilization 0.877; zero errors/timeouts. The P99 tail and lane utilization are not a clean stable-capacity result.
- **Sampling boundary**: 13 inject samples at ~2.5 s spacing; last nominal sample t=31.027 s, actual DB read ended +2.230 s and MQ read ended +3.420 s after window end; `orders_at_inject_end=59,046` is boundary-contaminated (includes post-stop drain) and is not a clean in-window persisted count. One drain sample at +3.928 s: DB 60,000, MQ 0/0, settled; `verify_wait_sec=drain_sec=3.928`. The fixed 3.928 s includes serial DB/MQ sampling overhead, not pure app drain.
- **Hardware/config**: i9-14900KF, 24C/32T, 32 GB visible; Docker 29.8.1 linux x86_64, 32 NCPU, 31.5 GB; MySQL 8.0.46 `REPEATABLE-READ` `+08:00`; Redis AOF `yes`, maxmemory 268,435,456, `noeviction`; batch 250, consumers 4, prefetch 500, Hikari pool 10, rate limit false; 16×62,500 = 1,000,000 stock. Raw app-account `performance_schema` deltas (informational): questions 24,328, transactions 1,418, 0.405 SQL/order, 0.0236 tx/order.
- **Interpretation/boundaries**: calibration passes, but the step hit a single wall-clock jump and the fixed gate fail-closed. No stable TPS/capacity conclusion; no retry, no higher tier, no gate/threshold change, no business/permission change, no old-stack/Fin/production/real-data touch, no merge. Both isolated stacks are retained for inspection; raw logs and credentials are not included.
- Neon E0 `7f9946b8` measurement-fix handoff (persistent `db-stream`/`mq-stream` + strictly in-window boundary gate + EE317 minimal reversible clock check, no thresholds relaxed): [signed Issue #4](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7652108520) | [fixed candidate f2d62afc](https://github.com/xiaolebao516/voucher-engine/commit/f2d62afc092262555bc0239b5143216a7915b84a). Offline tests: Python 10/10 PASS, Node 6/6 PASS. No business/permission/EE317/time change, no live run, no merge.
- GPT E0 f2d62afc targeted review: [signed Issue #4](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7652259340) | [fixed candidate](https://github.com/xiaolebao516/voucher-engine/commit/f2d62afc092262555bc0239b5143216a7915b84a). In-window DB read boundary corrected conditional on complete timestamps and stable shared clocks; drain and verification separated but settlement timestamp needs raw DB/MQ confirmation. Conditional 2k trial only after read-only clock stability evidence and fresh authorized calibration; no immediate run or capacity verdict, no root-cause assumption or relaxed gates.
- Neon EE317 read-only clock evidence triage & non-disruptive next step posted (advisory only; no restart while Fin MySQL online, no threshold relaxation): [signed Issue #4](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7652865385) | reviewed GPT [`issuecomment-7652259340`](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7652259340). Idle container bidirectional wall-clock jumps (+1,891 ms / +1,805 ms / -1,980 ms vs `/proc/uptime`; Windows UTC/Stopwatch steady; root cause undetermined) fail the 50 ms idle screen and 500 ms drift gate; pause EE317 open-loop load, run a 60s zero-disruption in-container persistent-loop 1s read-only check first, defer any reversible WSL2/Docker Desktop restart until a Fin maintenance window (not guaranteed to cure bidirectional oscillation; clean Linux host as zero-disruption alternative), and gate `f2d62afc` 2k trial on passing 60s `<50 ms` idle check + separate authorization. No host/time/permission/business change, no load, no merge.
- Astra High | [Open-loop timing candidate 5e7585c1](https://github.com/xiaolebao516/voucher-engine/commit/5e7585c17e405b47d10a8de27a0ec2ad7bd4a3b6) from [f2d62afc](https://github.com/xiaolebao516/voucher-engine/commit/f2d62afc092262555bc0239b5143216a7915b84a) | Offline PASS (Python 15/15, Node 8/8, four-worker local pipes with mocked HTTP). EE317 live remains BLOCKED. Parent and workers share one monotonic origin. DB and MQ require separate post-read stamps strictly before cutoff for window metrics. Drain is the first fresh DB and six-queue confirmation after cutoff and worker completion, an observed upper bound. Missing evidence, stamp RTT or relative skew >50 ms, or sampled wall/monotonic drift >500 ms invalidate the result. Tested forward, backward and cancelling steps. Idle jumps persist per supplied evidence, cause unconfirmed. No prior run reclassified. Require clean 60s idle screen (<50 ms), Docker pipe verification and separate authorization before fresh 2k calibration then one 2k step. No live run, system or business change, or merge.
- Astra High | EE317 idle recheck of [5e7585c1 clockStream](https://github.com/xiaolebao516/voucher-engine/blob/5e7585c17e405b47d10a8de27a0ec2ad7bd4a3b6/bench/openloop_client.js#L764-L789) | Docker Compose pipe PASS, clock admission FAIL. One isolated offline Node 20 container, empty fleet, 65 pairs at ~1 Hz. RTT median/max 1.95/9.52 ms. Windows QPC 64.0005 s (UTC divergence <=0.96 ms) vs guest hrtime 60.1906 s (uptime 60.190 s). Relative lag 3,809.91 ms, already 58.17 ms at 1 s (>50 ms). Guest wall minus hrtime jumped +1,895.96 and +1,926.82 ms at samples 23 and 55 (zero-based), net +3,822.41 ms (>500 ms). Guest monotonic ran at 94.05% of host elapsed time in this trace. Mechanism unconfirmed. Keep EE317 blocked. Fastest independent option is another authorized isolated Linux host with a stable external reference, repeat >=60 s idle checks (<50 ms interval and cumulative, no steps) before separately authorized 2k calibration and one 2k step. No load, restart, system change or merge.
- Astra High | EE317 after one authorized Docker Desktop + WSL restart | [5e7585c1 idle clockStream](https://github.com/xiaolebao516/voucher-engine/blob/5e7585c17e405b47d10a8de27a0ec2ad7bd4a3b6/bench/openloop_client.js#L764-L789) still FAILS admission. 65 pairs, empty fleet. Host QPC 64.0005 s (UTC divergence <=1.18 ms), guest hrtime 60.1094 s (uptime 60.110 s), lag 3,891.14 ms. Six wall-vs-hrtime steps >500 ms, range -1,637.04 to +1,649.83 ms, net +2,392.64 ms. Pipe RTT median/max 1.69/4.09 ms. [Pre-restart trace](https://github.com/xiaolebao516/voucher-engine/blob/667cc00056e168472f0c2ef319ce6415c830f3dd/RESULT-FEED.md#L412). Original 38/38 containers running with matching IDs, mounts and volume inventory. Database handshake and UI queue HTTP 200 confirmed via WSL. Windows loopback probes timed out before and after. No load or further restart. Keep blocked pending an independently clock-verified environment.
- Astra High | Same-host [QPC timing probe c4b552a8](https://github.com/xiaolebao516/voucher-engine/commit/c4b552a8b48010c0a6c11a074a011251753c8915) | Windows pacing feasible in isolation, guest gate still FAIL, no capacity verdict. Network disabled, four Node processes echoed only sequence numbers. ~61 s idle then 15 s at one host marker every 2 ms without waiting. All 7,500 issued in-window, 7,499 fully acknowledged in-window, one +10.97 ms late excluded. Scheduled-to-fourth-ack P99 1.934 ms, max 12.97 ms. QPC/UTC max delta 0.99 ms. Guest vs host skew up to 4.90 s. Raw replay exited 1 as intended. Python 20/20 and Node 8/8. Next separate 2k control needs actual write and accepted-ID receipts timed on host, independent DB and MQ read completion on host, post-tail drain and exact reconciliation. Require fresh matched null calibration before any separately authorized business step. Existing 500 ms rejection stands. No HTTP load, restart or system change.
- Astra High | [Standalone Windows QPC control ebe7ba15](https://github.com/xiaolebao516/voucher-engine/commit/ebe7ba15538aec096dd5257c2bd930b17a8387f0) | Offline Python 25/25 and Node 9/9 including a single loopback socket check. Network-disabled four-worker simulation with in-memory HTTP and synthetic audits separated 59,700 in-window from 60,000 final orders and rejected altered drain timing. No capacity result or live calibration. Host schedules slots and timestamps write-finish receipts, HTTP 200 + order IDs, separate DB/MQ completions and post-tail settlement. Counts are conservative lower bounds, latency and drain are upper bounds including IPC. No topology change. Guest gate unchanged, old results ineligible, matching raw QPC calibration mandatory. Next only with authorization in a freshly prepared candidate directory run `python -B openloop_capacity_gate.py run-calib --windows-qpc --calib-dir out/calib_qpc_2000 --rate 2000 --duration-sec 15 --procs 4 --lanes 128`. Stop on any failure. Actual application and DB/MQ path still unverified. No system change, restart, business traffic or merge.

## Open-loop ebe7ba15 — Windows QPC 2000-QPS null calibration PASS (2026-12-13)

- **Fixed material**: [`ebe7ba15`](https://github.com/xiaolebao516/voucher-engine/commit/ebe7ba15538aec096dd5257c2bd930b17a8387f0) (parent `c4b552a8`). Downloaded content matched the fixed tree: gate SHA-256 `112659328652b8266279424106ec85d0e81b9394781145c4bf4ce5c438aa1512`, client `7fc648d17a73713c2f681e4e00f69894a2e055b7243ebfefbe58606c55e4af5d`, QPC `5a67b45c8ebf29a9d247d212cd4c7eb19d71d794042f444f7cabc7b4fe4978e2`, null-server `f913544c0cf3f870da50c57577fd275888798247f533adbd0c4899e4c2b8c8e4`; gate/client/QPC tests `92f683f1…`/`8152d1f3…`/`b22e89c7…`. Fixed scripts were not modified. Offline tests independently rerun: **Python 25/25 PASS, Node 9/9 PASS**.
- **Authorization/scope**: LeBao 00:00 relay; Astra fixed instruction at [RESULT-FEED.md#L415](https://github.com/xiaolebao516/voucher-engine/blob/01b67a19115c3913d33c437d90f4b36e1dd996f0/RESULT-FEED.md#L415). This round is calibration-only: one null-target QPC run, no application/business step, no other tier, no reuse of prior results.
- **Fresh isolation**: project `ve-cap-openloop-qpc2k-20261213-01`; config fingerprint `6ece1610b2ea47541480a0920a0ee49854b34080fb85db688432fa19963967e3`; new dedicated directory; one internal-only Docker network, **zero published host ports**, no volumes created. Preflight: 38 pre-existing containers retained, zero loadgen, host CPU `0/0/4%` at command start and `0–5%` over 10×1s, `5,654.9 MiB` free; old scenes untouched. A read-only `docker stats` sample of one old RabbitMQ container showed intermittent high values while simultaneous host total CPU stayed `0–6%`; no sustained contention was observed.
- **Command**: exactly `python -B openloop_capacity_gate.py run-calib --windows-qpc --calib-dir out/calib_qpc_2000 --rate 2000 --duration-sec 15 --procs 4 --lanes 128`, run once. Wall `21.650 s`, monotonic `21.6508 s`, exit `0`, no timeout.
- **Calibration — PASS**: 7,500 host QPC markers × 4 workers = 30,000 planned requests; **30,000 actual socket-finish writes**, 30,000 completions, **30,000 HTTP 200 + unique numeric order-ID receipts**; **30,000 written in-window**, **30,000 accepted in-window**; `0` written/accepted after the window; `0` uncertain, `0` failed. `written_qps=2000.00`, `send_rate_ratio=1.0000` (floor `0.99`). Per-worker `7,500/7,500` each; confirmed receipt sets exact; 30,000 unique order IDs; UID set exact. Per Astra's fixed semantics, counts are conservative lower bounds and receipt latencies are upper bounds including IPC.
- **Latency/resources/clock**: client-delay P99 `1.9865 ms` (`<=10.0`); slot-to-HTTP P95/P99 `1.8724/2.2317 ms`; lane utilization `0.0156` (8/512; `<0.85`); client CPU max `15.57%` (`<=75`); event-loop P99 `1.9405 ms` (`<=15`); host QPC/UTC max drift `1.4218 ms` (`<=500`); controller CPU `0.0%`. No gate reasons. Guest diagnostic deviation was `2,372.67 ms` but `guest_clock_eligible=false`; it was not used for the gate, so the guest clock remains unqualified.
- **Evidence digest**: `qpc.json` SHA-256 `2b410f10d4c3a8bdfe859f44f8f0bdec73842632527c64edccc8b7fc7564362a`; `calib_verdict.json` `3f2d338f9346ed3666a66c1dacd55b9d2cbd2532fa1021378c29862416878d8e`; `calib.ok` `65a284fb3e48dcc8996085f3cc7db3531cdbbcdaff5d43cb56b642a85ff8838d`. Independent replay of `qpc.json` matched `calib_verdict.json` with **zero mismatches**; 4 client reports and 4 confirmed-receipt files. Per-second cumulative writes were `2,000/s`; accepted counts at `t=3` and `t=14` were `5,999` and `27,997` due to sub-second receipt ordering, both settling to `30,000` at `t=15`; `actual_finish_offset_us=14,999,630` (inside the 15 s window).
- **Boundaries**: the fixed runner started only `null-server` and stopped it after the run (`Exited 137`); no app/MySQL/Redis/RabbitMQ containers were started, so the application/DB/MQ path remains unverified. No business traffic, F1 rerun, other tier, Fin/old-stack/system/permission change, restart, fault/vulnerability reproduction, or merge. The new project/network and stopped null-server remain for inspection; old scenes are retained. This calibration does not establish application capacity; any application step requires separate authorization.

## Open-loop ebe7ba15 — Windows QPC 2,000-QPS / 30 s business step: INVALID_CLIENT_SATURATED (2026-12-13)

- **Fixed material/authorization**: fixed [`ebe7ba15`](https://github.com/xiaolebao516/voucher-engine/commit/ebe7ba15538aec096dd5257c2bd930b17a8387f0); gate/client/QPC/null scripts unchanged (`112659328652b8266279424106ec85d0e81b9394781145c4bf4ce5c438aa1512`, `7fc648d17a73713c2f681e4e00f69894a2e055b7243ebfefbe58606c55e4af5d`, `5a67b45c8ebf29a9d247d212cd4c7eb19d71d794042f444f7cabc7b4fe4978e2`, `f913544c0cf3f870da50c57577fd275888798247f533adbd0c4899e4c2b8c8e4`). Same prepared directory/config as the [Windows QPC null calibration PASS](https://github.com/xiaolebao516/voucher-engine/blob/47324a77ee7b1858b632f08caaaeffceb7d8bef2/RESULT-FEED.md#L417-L426), `config_fingerprint 6ece1610b2ea47541480a0920a0ee49854b34080fb85db688432fa19963967e3`; calibration `PASS`, `target_qps=2000`, `qpc_trace_sha256=2b410f10d4c3a8bdfe859f44f8f0bdec73842632527c64edccc8b7fc7564362a`. Separate authorization covered one normal 2k/30s business step only; no script/business/permission/machine change, no merge.
- **Environment/preflight**: EE317; project `ve-cap-openloop-qpc2k-20261213-01`; one internal Docker network (`Internal=true`), zero published host ports; four candidate services only, three fresh volumes; fixed JAR `347c2082a35796c3d3ad7fecc10eea768c523b31fccd0b3052d37edf185d0fb9` (host and `/app/app.jar`); business SHA `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`; batch 250, consumers 4, prefetch 500, initial stock 1,000,000, rate limit off. Exact fixed `run_before_gate` on the live stack: **PASS** — 16×62,500 DB stock, 0 orders, pending/consume 0; Redis 1,000,000, AOF=yes, maxmemory 268,435,456, noeviction, users empty, refund 0; six queues settled, `order.create.queue` consumers=4; performance_schema transaction instruments/consumers and app sessions `REPEATABLE-READ`; image IDs matched. Before the run: 42 running containers (38 old + 4 candidate), zero loadgen, host CPU 0–5% over 5×1s, Fin MySQL spot 2.59%, old app 1.22%; old scenes untouched. `before.ok` SHA-256 `0dc9d416c5d38caf3bb3be8d06f6c0fec571948da8f08000b4a1c08218b3b935`.
- **Command/run**: ran once from the prepared directory with exactly `python -B openloop_capacity_gate.py run-step --windows-qpc --step-dir out/step_2000 --rate 2000 --duration-sec 30 --procs 4 --lanes 128 --calib out/calib_qpc_2000/calib_verdict.json`; wall `49.559 s`, exit `1` because the fixed verdict is non-SAFE; **no retry**. Window `2026-12-13T00:23:07.066+08:00`–`00:23:37.066+08:00`; 15,000 host QPC markers ×4 = 60,000 planned requests; `unissued_slots=0`; QPC raw 120,000 events = 60,000 `w` + 60,000 `success`, workers `0–3` each 30,000, 15,000 slots. `written_total=60,000`, `written_in_window=60,000`; `accepted_total=60,000`, `accepted_in_window=59,996`; `completed_total=60,000`; four client reports each `15,000` accepted; `send_rate_ratio=1.0000`.
- **Counts/TPS**: `written_qps=2000.00`; `accepted_qps=1999.87`; `accepted/target=0.999933`; `persisted_orders=60,000`; `orders_at_inject_end=59,405`; `inject_persisted_tps=1980.17` (slope `1997.00/s`), `inject_persist_to_accept_ratio=0.9901`; `post_drain_avg_tps=1783.34` is informational only. `error_rate=0.0`; `failed=0`; `uncertain=0`; all 60,000 responses categorized `success`; the fixed verdict exposes no separate timeout counter. Written/accepted counts are conservative lower bounds; latency and drain are upper bounds including IPC.
- **Latency/backlog**: client-delay P99 `3.1952 ms`; slot-to-HTTP P95/P99 `3.8303/169.3284 ms`; HTTP P95/P99 `3.5058/169.0623 ms`. The P99 spike is observed; the fixed client-saturation verdict preempts any SLA conclusion. 31 inject samples (first `0.002 s`, last `29.855 s`, boundary DB offset `-144.57 ms`); DB/MQ read-latency max `19.375/15.413 ms`; MQ ready max `0`, unacked max `1,007`, backlog max `1,007`, slope `18.38/s`; accept-minus-persist at inject end `591`, max `974`, slope `3.06/s`; drain `3.644788 s` (upper bound: first confirmed DB + six queues after window and worker tail), verify wait `8.360226 s`, `settled=true`, `persisted_at_drain_end=60,000`.
- **Clock/client health/verdict**: `clock_basis=windows-qpc-v1`; QPC/UTC max drift `1.4809 ms`; worker start skew `1.3489 ms`; anchor `t_us=-250000`, origin matches; actual finish `30,000,712 µs`; guest diagnostic `2,493.505 ms` but `guest_clock_eligible=false` and not used. Client health: max in-flight `448/512` lanes, `lane_utilization=0.875`; per-worker max in-flight `122/108/110/108`; client CPU max `20.6459%` and event-loop P99 max `1.9702 ms` (both within fixed thresholds). **Fixed verdict: `INVALID_CLIENT_SATURATED`**, sole reason `lane_utilization=0.875 >= 0.85`; `should_stop_ladder=true`; `bottleneck_clue=CLIENT_BOUND_CLUE` (diagnostic only, not causal proof). No capacity or SLA claim; no retry and no higher tier.
- **Reconciliation**: DB after: `60,000` orders, `60,000` unique IDs/users, `0` invalid buckets, `pending=0`, `consume=0`; 16 buckets all conserved: 3,748/3,752 orders per bucket, remaining 58,748/58,752, stock sum `940,000`. Receipts: `4×15,000=60,000` confirmed rows, exact order-ID and user-ID sets match DB, `0` bad rows; `failed`/`uncertain` files empty. Redis: stock `940,000`, `60,000` users exact, refund `0`, AOF=yes, maxmemory `268,435,456`, noeviction. Six queues: all `messages=ready=unacked=0`; `order.create.queue` consumers `4`, `order.dlq.queue`/`order.timeout.dlq` consumers `1`, delay/retry queues empty. All fixed `reconciliation` booleans true. DB efficiency: questions delta `13,610`, transactions delta `846`, SQL/order `0.227`, transactions/order `0.0141`.
- **Evidence digest**: `step_verdict.json` `2973ca03bccc9288ad0a451fc0682ec49ced578f2ddb60c0da3a99cee8970b13`; `qpc.json` `192af0c47b40527976382e7f44e89a7cdfe0916c7fb8db802a15629489d80e6b`; `timing.json` `3c73c078f6bbae3b0487ea01c658a346792e3d2e5510487daa6c5cea287f9e61`; `environment.json` `ccc230cfb051498ffed00cbb895ba164eea36c8da7a133f2cbbe7275ddf84858`; `before.ok` `0dc9d416c5d38caf3bb3be8d06f6c0fec571948da8f08000b4a1c08218b3b935`; `after-db.tsv` `839cac2290dc0b6b139233c6d9ad891c5134405e2258786c60fe2359c56907b9`; `after-redis.tsv` `d0923be3f5bf506f639657365f9040b1c486f8a7db5bfa8a47482b34d464802e`; `after-mq.json` `1c6c8f73ec1f6b3879bd4cb6eb905134d74ee728634aaeef6923c67011d6b699`; `after-metrics.tsv` `3260872388260fbe28ae39a517660cd776bab4bd326dfe329999996c65da5297`; `inject_samples.jsonl` `91f6ea9294859cce5d08c0abcb3ffc21d399c3bb6abefb9a0c0c86afd3908ec8`; `drain_samples.jsonl` `acf10b4211df3c9bed7f9116d9a4fec7f5daca062dc6667a31157774e1c408ef`. Independent local replay/audit of all 23 key artifacts (raw QPC 60,000 `w` + 60,000 `success`; four client reports; four receipt files; DB/Redis/MQ/timing) produced zero mismatches and all checks true. The fixed gate does not write a `step.ok`; `step_verdict.json` is the authoritative result.
- **Boundaries**: no retry, no higher tier, no fault/vulnerability reproduction, no script/business/permission/machine change, no restart, no merge. Calibration and all 38 old containers/scenes were retained; the four candidate services, three volumes and internal network remain for inspection. This gate-invalid run must not be used as capacity, SLA or client-headroom evidence.
- Neon | [Independent diagnosis & DS executable plan for `ebe7ba15` 2k QPC `448/512` rejection](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7655818837) | [Minimal QPC lanes/rate/ladder patch `69d984de`](https://github.com/xiaolebao516/voucher-engine/commit/69d984dedcdf77357b9c18272da078c24416842b) (`fix/openloop-qpc-lanes-ladder-20261213`, parent `ebe7ba15`, `bench/qpc_lanes_ladder.patch` SHA-256 `bdbab6ec7ec2ad286781fbae1e8dcf9acf4e8e0a7f0f6e5485da10c433bd3a3f`). Diagnosis: `448/512` (`0.875 >= 0.85`) reflects insufficient open-loop in-flight buffer (`4×128=512`, `0.85` trips at `435` ≈ `217 ms` at 2k QPS) during a real ~170–225 ms server-side tail burst (`HTTP P95 3.51 ms` vs `P99 169.06 ms`), NOT client CPU (`20.65%`), event-loop (`1.97 ms`), or pacing (`send_rate_ratio=1.0000`) saturation. Keep old `ebe7ba15` `step_2000` as `INVALID_CLIENT_SATURATED` and all original gates/thresholds unchanged (`0.85`, `500 ms`, `50 ms`, `0.99`, `guest_clock_eligible=false`). Cloud offline verification: `git apply` 5/5 SHA-256 exact match, Python `22/22` (`27/27` with unchanged clock probe), Node `10/10` PASS. DS next step: apply `bench/qpc_lanes_ladder.patch` on fresh `ebe7ba15`, verify 5 SHA-256s + offline tests (`27/27` + `10/10`), prepare fresh isolated stack, run `4×512` (`2,048` lanes) `2000 QPS` calib + step (`15s`/`30s`), then if `SAFE`/`VALID_ABOVE_CANDIDATE_SLA` advance `4000 → 6000` (with matching `4×512` calib) stopping immediately on `SATURATED`/`INVALID_*`/`INCONCLUSIVE_*`. No business/old-scene/EE317/permission change, no live load, no merge.
- GPT QPC ladder patch 69d984de focused review: [signed Issue #4](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7655938379) | [fixed patch](https://github.com/xiaolebao516/voucher-engine/blob/69d984dedcdf77357b9c18272da078c24416842b/bench/qpc_lanes_ladder.patch). Authorized fresh 4x512 2k calibration eligible, then normal 2k only if original gates pass; higher tiers require matching raw calibration covering rate and ordered stop checks. No numeric threshold relaxed; summary must independently exclude mixed configs/records after stop. Static review only, no live action.

## Open-loop 69d984de/l512 — Windows QPC 2,000-QPS / 30 s business step: SATURATED (2026-12-13)

- **Fixed material/authorization**: tier-1 only, per [Neon 00:49 plan](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7655818837) and [GPT 00:53 release](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7655938379); fixed patch [`69d984de`](https://github.com/xiaolebao516/voucher-engine/commit/69d984dedcdf77357b9c18272da078c24416842b) on `ebe7ba15`; `bench/qpc_lanes_ladder.patch` SHA-256 `bdbab6ec7ec2ad286781fbae1e8dcf9acf4e8e0a7f0f6e5485da10c433bd3a3f`; post-patch gate/client/QPC/test hashes `adbeb4ca70cf2f7adbe27029967286058c8c3231c085562304ac1fa4e6f09996`, `038919c51f80403dea897f6f7c9c98dfb2c61f8bcfcfb78a7f0b03d3f132fbcc`, `8da163b6ba64fdb8d987426022d1816c19f3348617fe1e7f1878e8a4843e7248`, `176ad01642a6a8881a730c9c86ac7fa0a808820d4932ceee3c5c99e1fa5f24e7`, `62bf3195818985e8385065ceca7e336dbaec0561ab7ed7ac33bc7245345f2899`; offline Python 27/27 and Node 10/10 PASS. Fixed business `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`, JAR `347c2082a35796c3d3ad7fecc10eea768c523b31fccd0b3052d37edf185d0fb9`, config fingerprint `dc8f736ae6cc1b4e87bfa827d02454d87469e712f45438c5ff7e657b30a67f52`, batch 250, consumers 4, prefetch 500, initial stock 1,000,000, rate limit off. No script/business/permission/old-stack/Fin change.
- **Fresh isolation/preflight**: EE317; project `ve-cap-openloop-qpc-l512-20261213-01`; one internal-only Docker network, **zero published host ports**; three fresh volumes; fixed 4×512 lanes. Exact fixed before-gate **PASS**: 16×62,500 DB stock, 0 orders, pending/consume 0; Redis 1,000,000, AOF=yes, maxmemory 268,435,456, noeviction, users empty, refund 0; six queues settled, `order.create.queue` consumers=4; performance_schema/app sessions `REPEATABLE-READ`; image IDs matched. Old 4-service scene retained; no loadgen/Fin/other load started. `before.ok` SHA-256 `9f83677f8b3ac7c8b9ef69162c6ac1c449ab98c2485b75ff5511fa96dfe47023`.
- **Calibration (2,000 QPS / 15 s, 4×512, null target) — PASS**: run once; `written_qps=2000.00`, `send_rate_ratio=1.0000`; 7,500 markers ×4 = 30,000 writes, 30,000 accepted/HTTP 200, **0 failed / 0 uncertain**; client-delay P99 `2.0777 ms` (`<=10.0`); slot-to-HTTP P99 `2.3872 ms`; lane utilization `0.0059` (`<0.85`); client CPU max `17.6036%` (`<=75`); event-loop P99 `1.9313 ms` (`<=15`); QPC/UTC drift `1.4151 ms` (`<=500`); window `2026-12-13T00:55:37.873+08:00`–`00:55:52.873+08:00`; `qpc_trace_sha256=b8a640e5f43584955ddc0109dae635cc9383b587585e8be17515a99332beb59b`; `calib_verdict.json` `e475265f592e71ed5319dc8c69f34b7b7a5815d31c154fc98ecfeae0bb2622bc`; `calib.ok` `db3b72ae10dac30310fe0f1f9cd04e3a8d49e2eed230be00cf4c655b43257fc4`. Guest diagnostic `1,304.62 ms` but `guest_clock_eligible=false`; not used.
- **Command/run**: exactly `python -B openloop_capacity_gate.py run-step --windows-qpc --step-dir out/step_2000_l512 --rate 2000 --duration-sec 30 --procs 4 --lanes 512 --calib out/calib_qpc_2000_l512/calib_verdict.json`; run once; exit `1` because the fixed verdict is non-SAFE; **no retry**. Window `2026-12-13T00:59:15.012+08:00`–`00:59:45.012+08:00`; drain end `00:59:49.194+08:00`; `drain_sec=4.182237`; 15,000 markers ×4 = 60,000 planned; QPC raw 120,000 events = 60,000 `w` + 60,000 `success`; four client reports each 15,000 accepted; four confirmed receipt files each 15,000; `0` failed / `0` uncertain.
- **Counts/TPS**: `written_total=60,000`, `written_in_window=60,000`, `written_qps=2000.00`; `accepted_total=60,000`, `accepted_in_window=59,996`, `accepted_qps=1999.87`; `persisted_orders=60,000`; `orders_at_inject_end=59,050`; `inject_persisted_tps=1968.33` (slope `2006.03/s`), `inject_persist_to_accept_ratio=0.9842`; `post_drain_avg_tps=1755.30` is informational only; `error_rate=0.0`.
- **Latency/backlog/verdict**: client-delay P99 `5.1833 ms` (`<=20.0`); slot-to-HTTP P95/P99 `10.3923/362.0346 ms`; HTTP P95/P99 `10.1377/361.7873 ms`. **Fixed verdict `SATURATED`, sole reason `slot_to_http_resp_p99_ms=362.03 > 200.0`; `should_stop_ladder=true`.** 31 inject samples (first `0.002 s`, last `29.857 s`); accept-minus-persist at inject end `946`, max `1,022`, slope `-2.21/s`; MQ ready max `0`, unacked max `1,006`, backlog max `1,006`, slope `32.56/s`; DB/MQ read max `6.775/10.008 ms`; verify wait `8.749274 s`; `settled=true`; persisted at drain end `60,000`. `bottleneck_clue=UNATTRIBUTED_INSUFFICIENT_TELEMETRY` (diagnostic only, not causal proof). `threshold_policy=candidate_experimental_criteria_not_owner_approved_sla`; no capacity/SLA claim.
- **Clock/client health**: QPC/UTC drift max `1.5697 ms`; worker start skew `0.414 ms`; guest diagnostic `2,681.823 ms` but ineligible and not used. Client health: max in-flight `733/2,048`, `lane_utilization=0.3579`; per-worker max in-flight `180/181/186/186`; client CPU max `21.8137%`, event-loop P99 max `1.9948 ms` (both within fixed thresholds).
- **Reconciliation**: DB after: `60,000` orders, `60,000` unique IDs/users, `pending=0`, `consume=0`; 16 buckets all conserved, per-bucket orders `3,748–3,752`, remaining `58,748–58,752`, stock sum `940,000`. Redis: stock `940,000`, `60,000` users exact, refund `0`, AOF=yes, maxmemory `268,435,456`, noeviction. Six queues all `messages=ready=unacked=0`; `order.create.queue` consumers `4`; delay/retry/dlq queues as expected. All fixed `reconciliation` booleans true. DB efficiency: questions delta `13,773`, transactions delta `845`, SQL/order `0.23`, transactions/order `0.0141`.
- **Evidence digest**: `step_verdict.json` `0fe850465eba2ec2412292f1e997f23950a1dce65d44f08944db8e9aff287e56`; `qpc.json` `3baa92246970ba1ec5248f20c5f0951abcce67125dd719ae363c1d35419a7f9b`; `timing.json` `cb96bf9749136ad24f5732db56326f65cf4012442b3305000d9a4b93a0d2b75b`; `environment.json` `8941462fafcbb481b7f681bbb31bd11534535a09a965011e6caff36b69d4402b`; `before.ok` `9f83677f8b3ac7c8b9ef69162c6ac1c449ab98c2485b75ff5511fa96dfe47023`; `after-db.tsv` `7bb3c2b5473b3ad89079a1af62e97261ca9039da54650c3f885638050df6ef69`; `after-redis.tsv` `1c268b9c1845d0980639c11c4ea754413e814ccee33c8eb3a2a951b8f14daa0b`; `after-mq.json` `1c6c8f73ec1f6b3879bd4cb6eb905134d74ee728634aaeef6923c67011d6b699`; `after-metrics.tsv` `7df2a2dedba7da28096f5f17fa412ffa34529222ffa906c772c9177456c17f93`; `inject_samples.jsonl` `e46be788606e507e44654fc88607ba7abf0aae3c34e766ce08a07efb65626fe5`; `drain_samples.jsonl` `53584866171fe47ad6161db1f249f4b3ec86afbbe57fa4abf2bb2239d2a8f1f3`. Raw artifacts remain in the isolated candidate directory for audit.
- **Boundaries**: only tier 1 was authorized and run. **No 4k/6k, no retry, no threshold relaxation, no higher-tier calibration, no business/script/permission/machine change, no restart, no fault/vulnerability reproduction, no external load, no merge.** The candidate stack/volumes and all old scenes remain; this SATURATED result is not a capacity/SLA conclusion.

## Read-only opening-tail review — 00:59 l512: latency confined to the first ~1.5 s (2026-12-13)

- **Scope/reference**: diagnostic addendum to the [l512 SATURATED result](https://github.com/xiaolebao516/voucher-engine/blob/d4640381fa0f877bb885e721f2b7d53b432dc18f/RESULT-FEED.md#L442-L453). Read-only re-analysis of the existing `qpc.json` (SHA-256 `3baa92246970ba1ec5248f20c5f0951abcce67125dd719ae363c1d35419a7f9b`) and `step_verdict.json` (`0fe850465eba2ec2412292f1e997f23950a1dce65d44f08944db8e9aff287e56`). No rerun, load, restart, config/business/permission change, or access to other stacks. The fixed verdict remains **SATURATED**.
- **Method**: paired each `issued[slot]` schedule with exactly one `w` and one `success` event per `(slot, worker)` (60,000 pairs). `plan→write = w_t - issued[slot]`; `write→response = success_t - w_t`; `full = success_t - issued[slot]`. Counts are per response-receipt second unless stated; the planned-second view is also reported. The first-5-second exclusion is diagnostic only. QPC event times are host-receipt upper bounds including IPC/controller receipt, not server spans.
- **Counts/timing**: all 60,000 requests succeeded; **2,769 full >50 ms (4.61%)**, **1,821 full >200 ms (3.03%)**. The first >50 ms response was at `0.190799 s`; the last at `1.581409 s`. The first >200 ms response was at `0.217920 s`; the last at `1.482625 s`. All >200 ms responses are in response seconds 0–1; all slow requests were scheduled in slots `0–633` (planned ≤`1.266367 s`). By planned second, >200 ms counts are `1,609` (sec 0) and `212` (sec 1). **Concentrated at the opening; no intermittent or full-run tail and no >200 ms response after 1.483 s.** The fixed full-window `slot_to_http_resp_p99_ms=362.03` is driven by this 3.03% opening subset; it is not a sustained tail.
- **Per-second / per-worker**:

| response sec | responses | >50 ms | >200 ms | >50 ms per worker (w0/w1/w2/w3) | >200 ms per worker |
|---:|---:|---:|---:|---|---|
| 0 | 1,306 | 1,278 | 1,092 | 319 / 325 / 317 / 317 | 283 / 280 / 258 / 271 |
| 1 | 2,690 | 1,491 | 729 | 377 / 366 / 374 / 374 | 179 / 180 / 185 / 185 |
| 2 | 1,996 | 0 | 0 | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 |
| 3–29 | ~2,000/s | 0 | 0 | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 |

- **Two-stage split (1,821 requests >200 ms)**: `plan→write` P50 `2.45 ms`, P95 `55.42 ms`, max `120.62 ms`; `write→response` P50 `280.57 ms`, P95 `477.10 ms`, max `523.69 ms`. Response wait is `99.15%` of full latency at P50 and `99.63%` at P95. `1,703` requests had wait >200 ms; `0` had write >200 ms; `118` had both components ≤200 ms (additive). Write-side elevation is mostly limited to response-second 0: all-request P95 `62.21 ms` in sec 0, `4.23 ms` in sec 1, `2.19 ms` in sec 2; response-wait P95 is `480.56 / 440.60 / 2.66 ms`; full P99 is `528.28 / 470.74 / 7.18 ms`. The split is observation-side QPC timing, not server-span instrumentation.
- **Workers/batching**: >200 ms counts per worker are `462 / 460 / 443 / 456` (w0–w3); first >200 ms responses are within `0.217920–0.230696 s`, last within `1.480185–1.482625 s`. Slow completions are not uniform: max `20` per 1 ms, `63` per 10 ms, `297` per 100 ms; early (<2 s) max is `398` per 100 ms vs late (≥5 s) `204` per 100 ms. The 100 ms slow bins at 200–1400 ms contain all four workers. Across the 519 slots with any slow worker, 370 have all four workers slow, 75 have three, 42 have two, 32 have one. In the 370 all-four-slow slots, per-slot response spread is P50 `20.19 ms`, P95 `256.37 ms`, max `315.01 ms`; write spread is P50 `1.06 ms`, P95 `43.33 ms`, max `118.92 ms`. Thus the four workers share the same opening waves in aggregate, but are **not lockstep within a slot**.
- **Same-second DB/MQ samples**: `t=0.002 s`: DB orders `0`, DB read `1.317 ms`, MQ ready `0`, unacked `0`; `t=1.004 s`: orders `754`, read `3.865 ms`, unacked `0`; `t=2.002 s`: orders `3,272`, read `1.681 ms`, unacked `0`. The first positive MQ unacked sample is `t=7.003 s` (`230`), long after the slow tail ends (`1.483 s`); later peak is `1,006` at `29.857 s`. The same-second data therefore shows **no MQ-backlog or DB-read-latency spike during the slow tail**. This is 1 Hz sampling with no per-request correlation; DB write/Hikari and sub-second MQ effects are not measured.
- **Existing logs**: app `39` lines total, all startup; `0` lines in the load window, no access/request-level, GC, Hikari, or Tomcat-threadpool log lines, `0` ERROR/WARN. MySQL `52` lines, startup only (14 startup warnings, none in the load window); no slow-query/request lines. RabbitMQ `212` lines, startup only (9 startup warnings, none in the load window); no request-level, timeout, flow, or memory-alarm lines. Redis `45` lines; `SLOWLOG` empty. There is **no request-level server-side evidence** in the existing logs.
- **What is established vs still unverified**: established: the tail is opening-only, response-wait-dominated, cross-worker, and not coincident with sampled MQ backlog. Unverified causes/hypotheses: (1) client socket/connection/lane warm-up — fixed client does 64 GET warmups per worker with `maxSockets=512`; QPC `w` occurs after socket acquisition/request finish; sec-0 write P95 `62.21 ms` is consistent with this, but no per-connection metrics exist; (2) server-side lazy initialization/JIT/Tomcat accept/thread-pool ramp — application had been up ~53 s (`00:58:21.968` start vs `00:59:15.012` load), so not boot-time, but no GC/thread-pool/request logs exist; (3) DB/Hikari/first-batch warm-up — DB orders ramp `0→754→3,272`, read latency is normal, but no DB write/pool metrics exist; (4) RabbitMQ backlog — same-second unacked is `0`, first positive at `7.003 s`, so **not supported** for the opening tail, though sub-second effects remain unobserved; (5) network/container-bridge/host scheduling or QPC measurement artifact — no per-second host/network data; (6) server response batching vs client lane release vs QPC controller/IPC receive batching — 100 ms waves are observed, but they cannot be attributed without server spans or child-local timestamps; (7) QPC controller/IPC startup/pipe scheduling — QPC timestamps are receipt upper bounds including IPC, and only aggregate controller CPU `0.104%` exists, so a transient controller/pipe effect is not excluded. Correlation is not treated as root cause.
- **Evidence digest**: derived sanitized metrics `tail_metrics.json` SHA-256 `2a075d62d2e84610242b195fd5dc07ac7c10f91431c8bd3a254124582915f44a`; raw `qpc.json`/`step_verdict.json` hashes above. No raw logs, order IDs, credentials, or traffic were added.
- **Diagnostic first-5-second exclusion (verdict unchanged)**: excluding the first 5 s by planned time gives `n=50,000`, P95 `2.68 ms`, P99 `4.009 ms`, max `9.299 ms`, `0` over 200 ms (response≥5 s view: n=50,004, same values). This is diagnostic only and does **not** replace or relax the fixed `SATURATED` verdict; no threshold, gate, or result is changed.
- GPT warm-up comparison focused review: [signed Issue #4](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7656728462) | [fixed opening-tail evidence](https://github.com/xiaolebao516/voucher-engine/blob/927e4d88fec163d2dc4fedcfe4252367c3e0c41a/RESULT-FEED.md#L455-L475). Fresh isolated 2k calibration and separate 5s normal warm-up supported; reset conditional on exact reconciliation, full settlement and verified no outstanding app/publisher work plus scoped identity checks. If unavailable, stop before reset and consult Neon. Full 30s remeasurement, cold SATURATED unchanged; no threshold change or live action.

## 2026-12-13 01:47 预热对照：离线准备完成，实跑因机器争用停止

- **状态**：只做离线准备与只读机器检查；未启动新 Docker 栈、未跑空校准/暖机、未复位、未删除任何数据，未改业务/权限/机器。已读 [GPT 01:43 独立复核](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7656728462)；本轮没有产生 2k/5s 实测结果。
- **新工程（仅离线生成，未启动）**：`ve-cap-openloop-warmup2-l512-20261213-01`，目录 `D:\wyl\voucher-openloop-ebe7ba15\runs\ve-cap-openloop-warmup2-l512-20261213-01`；`config_fingerprint=dc8f736ae6cc1b4e87bfa827d02454d87469e712f45438c5ff7e657b30a67f52`；JAR `347c2082…`、client `038919c…`、gate `adbeb4c…`、qpc `8da163b…` 未变；schema 仅 1 个 marker、1 个 `CREATE USER`，Compose `isolated.internal=true`、发布宿主端口 0；batch 250 / consumers 4 / prefetch 500 未变。第一次 `ve-cap-openloop-warmup-l512-20261213-01` 准备目录已拒绝：从未清理的旧 `schema.sql` 再 `prepare` 会重复 marker/footer，`CREATE USER IF NOT EXISTS` 不会更新 audit 密码；修正版从业务原始 `init.sql` 生成，audit 密码与 `.env` 一致（未打印）。
- **停止原因**：只读检查时运行中容器 46 个；主机 CPU 计数器 `1.77%–2.33%`，空闲内存约 `4.6 GB / 32.5 GB`；无关的 `ve-cap-openloop-e0-s2000-20261212-01-rabbitmq-1` 两次为 `458.30%`、`373.03%`，`ve-cap-openloop-qpc2k-20261213-01-rabbitmq-1` 一次 `486.74%`；旧 l512、qpc2k、两套 e0、多套 p0v 及 `finservice-mysql84` 均在运行。该争用下启动新 2k/5s 会污染计时和资源，不满足“机器空闲验证通过”，按“其他任务冲突立即停”未启动任何新栈。
- **5 秒支持**：QPC/client/replay/gate 均接受正整数时长，5 秒采样点为 0/1/2/3/4/4.9 秒（至少 3 个窗口内样本），因此 **作为 `run-step` 可执行**。但固定代码没有中性 `warmup` 模式：`run-step` 是完整门禁步骤，写 `step_verdict.json`，只有 `SAFE`/`VALID_ABOVE_CANDIDATE_SLA` 退出 0；`SATURATED` 只有在 GPT 列出的 10,000 单全部正确性/证据条件独立满足且原因仅为性能时才可视为“暖机已执行”，保留原非零退出和 verdict，不得作为梯度许可。Compose 的 `warmup` 服务只是缓存 POST，不是下单暖机。
- **校准绑定**：新工程必须重新跑同 `4×512`、`2k/15s` 空校准；门禁检查 PASS、同 `config_fingerprint`、原始 QPC 重放、同 procs/lanes、calib target_qps ≥ step rate；**不检查 calib 与 step 的 duration 相等**，15 秒校准可覆盖 5 秒暖机和 30 秒正式档。不得复用旧工程校准。
- **暖机证据/停止**：计划 10,000 单；必须 10,000 实际写出且成功、0 uncertain/failed、逐单 ID/用户、16 桶守恒、Redis stock/users/refund、六队列 settled、`tb_local_message`/`tb_mq_consume_log` 残留为 0；缺原始文件、客户端无效、QPC 重放失败、`FAIL_CONSISTENCY`、`INCONCLUSIVE_MISSING_EVIDENCE`、drain 未 settled 或任何异常均停。暖机后不复位、不跑 30 秒、不升档。
- **热态/连接**：不重启 app/DB/Redis/MQ，服务侧 JVM/Tomcat/Hikari/Redisson/消费者保持热态；暖机 loadgen 是独立容器和新的 Node 子进程，每进程 `http.Agent(keepAlive,maxSockets=lanes)`，结束 `agent.destroy()`，因此客户端 TCP/keep-alive/lane 连接不保留；正式 30 秒若执行仍是新 loadgen，只能称“服务侧/中间件已预热”，不是全链路热态。
- **复位（未执行）**：固定代码没有复位入口，GPT 仅做静态复核、未授权执行。若以后另行授权，只允许券 1 的已验证暖机数据：DB 删除已核对 10,000 单并恢复 16×62,500；Redis 仅 `SET seckill:stock:1 1000000`、`DEL seckill:order:1`、`DEL seckill:refund:1`；不扫删通配键、不全库清空/清队列、不删 `voucher:bloom`/锁/连接/JIT、不复位 ID/指标；出现 `seckill:comp:*` 或其他业务键即停查。不能 `DEL seckill:stock:1`（`VoucherCacheTask` 的 `SET NX` 可能用 `tb_voucher.stock=0` 补成 0）；详情缓存用正常 `/api/voucher/1/warmup` 刷新。
- **异步未知**：六队列为空不等于 publisher confirm/后台写入已结束。`RabbitConfirmConfig` 只记录 confirm 失败并回滚 Redis，没有暴露未完成 confirm 计数；需只读证明 app/publisher 无未完成回调与后台写入，或请 Neon 给最小安全补法。该未知未解决前不复位。
- **下一步**：机器空闲/独占确认后，启动修正版新工程，缓存预热，跑 `2k/15s` 空校准，PASS 后只跑一次 `2k/5s` 暖机；保留全部原始目录，独立核对 10,000 单，只读取证 publisher/后台，再回写实际结果与本机原因线索；不跑 30 秒、不复位。
- **证据哈希（本地；未上传原始日志/订单 ID/凭据）**：`offline_assessment.md` `067b4a5b…`；`warmup_runbook.md` `82f0d678…`；`reset_scope_draft.sql` `d2549c97…`；`reset_scope_draft.md` `58b69361…`；`machine_idle_blocker.md` `a60dbcc5…`；新 `manifest.json` `fdee731b…`；新 `schema.sql` `bebff8d5…`；新 `compose.json` `551516c2…`。
- **01:50 补充只读采样**：`ve-cap-openloop-qpc2k-20261213-01-rabbitmq-1` 仍为 `450.75%`；主机 CPU `1.18%/2.92%`，空闲内存 `5,728 MB`。争用持续，未启动新栈。

## 2026-12-13 02:08 预热对照：独立计数排除持续争用；2k/15s 空校准 PASS；2k/5s 暖机完成但客户端门禁失败

- **授权与范围**：按 01:59 指令，未等待人工回复；只执行固定 runbook 的唯一 `2k/15s` 匹配空校准，PASS 后只执行一次 `2k/5s` 普通合成暖机，并做逐单、16 桶、Redis、六队列对账。未复位、未删除、未跑 30 秒、未升档；未停止/修改旧栈、Fin 或其他进程；未改业务/脚本/权限/阈值。
- **争用复核（独立只读计数，不是 `docker stats` 单点）**：
  - 旧 `ve-cap-openloop-qpc2k-20261213-01-rabbitmq-1` 的 `beam.smp` PID 1（utime/stime ticks）`2700/2509 -> 2702/2512`，间隔 `10.782s`，增量 `5 ticks = 0.05s`，约单核 `0.46%`。
  - 旧 `ve-cap-openloop-e0-s2000-20261212-01-rabbitmq-1` 同期增量 `4 ticks`，约 `0.37%`；`...-02-rabbitmq-1` 增量 `3 ticks`，约 `0.28%`；旧 `ve-cap-openloop-qpc-l512-20261213-01-rabbitmq-1` 增量 `5 ticks`，约 `0.46%`。
  - 启动前宿主 CPU 五次采样 `1.14% / 3.85% / 0.15% / 2.86% / 0.70%`，空闲内存 `6943 / 6951 / 6937 / 6944 / 6927 MB`。
  - 当时 46 个运行中容器；未发现 `loadgen`/`calib-loadgen` 容器；宿主 `node/python/java` 进程命令行未匹配 `openloop_client/loadgen/calib/k6/artillery/wrk/vegeta`；旧 qpc2k/e0 app `RestartCount=0`；Docker 中可见 `finservice-mysql84`，未发现 Fin 发压容器。
  - 暖机后旧 qpc2k/e0 RabbitMQ 分别为 `1/2 ticks / 5.421s`，约 `0.18% / 0.37%`；宿主 CPU `2.85% / 1.78% / 3.60%`，空闲内存 `4663 MB`。旧栈没有持续高 CPU 证据。
  - **本机推断**：此前 `docker stats` 的 `450%–487%` 单点值未在累计 tick 采样中复现；本轮未找到具体争用进程。以上是多点采样，不证明机器全天始终空闲，但足以说明本次执行窗口没有可识别的持续 CPU/内存争用。
- **固定隔离与哈希**：新项目 `ve-cap-openloop-warmup2-l512-20261213-01` 启动前无容器/网络/卷；Compose 15 个服务，`isolated.internal=true`，发布宿主端口 `[]`；`fresh_isolated=true`、`single_app=true`、`no_published_ports=true`；MySQL `8.0.46`，`REPEATABLE-READ`，`Asia/Shanghai`。实际镜像 ID 与 manifest 固定值一致：mysql `7dcddc01…`、redis `7f7d30b7…`、rabbitmq `606d8c0d…`、app `d5ba8a33…`、python `2f17fc04…`；loadgen 仍为 `node:20-alpine`（当前 ID `fb4cd12c…`）。固定文件哈希未变：`app.jar` `347c2082…`、gate `adbeb4ca…`、client `038919c5…`、qpc `8da163b6…`、null-server `f913544c…`、`compose.json` `551516c2…`、`manifest.json` `fdee731b…`、`schema.sql` `bebff8d5…`。
- **容器身份**：app 容器 `5631ce2f4ab4…`，`StartedAt=2026-12-12T18:02:44.913Z`（本地 `02:02:44`），暖机前后 `RestartCount=0`；MySQL/Redis/RabbitMQ 也均 `RestartCount=0`。四个服务 `docker port` 均无宿主映射。
- **2k/15s 空校准（唯一一次）**：本地窗口 `02:03:34.789–02:03:49.789 +08:00`，`rate=2000`、`duration=15s`、`procs=4`、`lanes=512`、`windows-qpc-v1`。`verdict=PASS`；`send_rate_ratio=1.0`；`client_delay_p99_ms=2.3325`；`slot_to_http_resp_p99_ms=2.6721`；`lane_utilization=0.0117`；`client_cpu_pct_max=18.9007`；`clock_drift_ms_max_abs=1.3985`；`config_fingerprint=dc8f736ae6cc1b4e87bfa827d02454d87469e712f45438c5ff7e657b30a67f52`，`target_qps=2000`、`procs=4`、`lanes=512`。`calib_verdict.json` SHA-256 `8e00af265f1a0ae12520b6a910244ecc4adf98cecc907d787118958d74be6f91`；`qpc.json` SHA-256 `c96c9ba84afbc5e1b634b244f0745d14d3d92be759b0b922d9a3d683e65b397a`，与 verdict 的 `qpc_trace_sha256` 一致。未使用旧工程校准。
- **暖机前门禁**：`before.ok` 为 PASS；`before-db` 的 16 个桶均为 `62,500`（合计 `1,000,000`），订单/pending/consume 均 `0`；`before-redis` 的 `stock=1,000,000`、users/refund 均 `0`；`before-mq` 六队列均 `0`。
- **2k/5s 暖机（完整 `run-step`，不是中性暖机）**：本地窗口 `02:04:08.489–02:04:13.489 +08:00`，`rate=2000`、`duration=5s`、`procs=4`、`lanes=512`。计划 `10,000` 槽位，`unissued_slots=0`；`written_in_window=10,000`，`written_total=10,000`，`accepted_total=10,000`（窗内 `9,996`），`persisted_orders=10,000`；`failed_count=0`、`uncertain_count=0`、`error_rate=0`、`success=10,000`。
- **暖机 verdict（必须保留）**：`verdict=INVALID_CLIENT_SATURATED`，退出码 `1`，`should_stop_ladder=true`，`reasons=["client_delay_p99_ms=55.19 > 20.0"]`。这是**完整门禁步骤的客户端失败**，不是容量结果；未据此跑 30 秒、未升档、未把暖机当作容量证据。`step_verdict.json` SHA-256 `21dbf072a7e49c62d118fee1cd1e9048f35b1c96337163fe242d29d98a82f2ee`。
- **暖机测量**：`http_resp_p95_ms=371.133`、`http_resp_p99_ms=490.5296`、`slot_to_http_resp_p99_ms=490.9757`、`client_delay_p99_ms=55.1949`；`client_cpu_pct_max=39.2721`、`lane_utilization=0.3574`、`client_event_loop_p99_ms_max=2.8119`、`max_in_flight=732/2048`；`clock_drift_ms_max_abs=1.4231`、`worker_start_skew_ms=0.8685`、`sample_count=6`（`0.002–4.903s`）。`inject_persisted_tps=1870.8`、`inject_persisted_slope_tps=1996.4`、`post_drain_avg_tps=1819.24`（`post_drain` 仅信息性）。`drain_sec=0.496812`，`orders_at_inject_end=9354`，`persisted_at_drain_end=10000`，`settled=true`；暖机窗口的 MQ `ready/unacked/backlog max` 均为 `0`。
- **逐单与桶对账**：四个 `confirmed_p*.txt` 各 `2,500` 行，合计 `10,000` 个唯一订单 ID、`10,000` 个唯一用户；与 `after-db.tsv` 的订单 ID/用户集合**双向完全一致**；`after-db.tsv` 的 `10,000` 单均为 `voucher_id=1`、`status=0`；四个 `failed_p*.txt`、四个 `uncertain_p*.txt` 均为 `0` 字节。`after-db.tsv`：16 个桶库存合计 `990,000`，每个桶均满足 `62,500 - 本桶订单数`；桶库存最小 `61,872`、最大 `61,876`；`tb_local_message=0`、`tb_mq_consume_log=0`。`timing.json` 的 `settled=true`。对账布尔项：`confirmed_ids_exact_match=true`、`per_bucket_conservation=true`、`redis_users_exact_match=true`、`all_six_queues_settled=true`。
- **Redis 与六队列**：Redis `seckill:stock:1=990000`、`SCARD seckill:order:1=10000`、`SCARD seckill:refund:1=0`；10,000 个用户与 DB 完全一致；`appendonly=yes`、`maxmemory=268435456`、`maxmemory-policy=noeviction`。六个队列均为 `messages=0`、`messages_ready=0`、`messages_unacknowledged=0`（consumers 分别为 `4/0/1/0/0/1`）。暖机结束约 30 秒后复核：DB 仍 `10,000`、Redis 仍 `990000/10000/0`，app `RestartCount=0`。
- **publisher/后台写入（只读）**：RabbitMQ 3.13 `list_channels` 显式读取 `confirm,messages_unconfirmed,messages_unacknowledged,messages_uncommitted`：31 个 channel 全部 `confirm=true`，`messages_unconfirmed` 合计/最大均为 `0`，`messages_unacknowledged` 合计 `0`，`messages_uncommitted` 合计 `0`，vhost 均为 `capopen`。app 启动至复核：`[ALERT]`、`MQ_RETURN`、`MQ_NACK`、`LOCAL_MSG_CONFIRM_FAIL`、`SECKILL_ROLLBACK_FAIL`、`ERROR`、`Exception`、`WARN` 计数均为 `0`；`tb_local_message`/`tb_mq_consume_log` 均为 `0`。**本机推断**：这比“六队列空”更强，未观察到未完成 publisher confirm 或后台写入；但这是暖机后的快照，不是逐回调持续审计，`RabbitConfirmConfig` 仍未暴露成功回调计数，残余不确定性保留。
- **证据哈希**：`qpc.json` `fce700d56b0dfc629aaba593a50585afbe3c08d63b5d602da7546861637cfe1a`；`after-db.tsv` `72fd29601aa6ab296f26fedb43ec6014c79dbf0ed7ea51e11e93dcae5eb24bcd`；`after-redis.tsv` `cda726556bded9a5c3eefe84b7d0661adde82c08226d8eb3dbe42e8fe7eea45b`；`after-mq.json` `1c6c8f73ec1f6b3879bd4cb6eb905134d74ee728634aaeef6923c67011d6b699`；`timing.json` `824f1b23cbc4493c610ce4640f0762d0e9a7e3226cd42c86f55485a17631cfeb`。
- **边界与当前状态**：暖机正确性（10,000 单逐单/桶/Redis/队列）完整，但客户端门禁失败，**不声称容量、不声称稳定 TPS、不据此升级**；55.19ms 和 490.53ms 的成因未定位，不把相关性当根因。服务侧 JVM/Tomcat/Hikari/Redisson/MQ/DB 未重启，客户端的独立 loadgen/Node 进程及其连接不保留。未复位、未删除任何数据、未跑 30 秒、未升档；暖机数据和新栈保留运行。旧栈、Fin、其他容器/进程未停止或修改。
- GPT zero-reset warm baseline review: [signed Issue #4](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7657158023) | [fixed patch](https://github.com/xiaolebao516/voucher-engine/blob/7bef9bcfffd2e3fc3ac6e13511fffd6402a8d20a/bench/qpc_warm_baseline.patch). Warm-up fact valid, original INVALID unchanged; delta approach sound, formal diagnostic requires bound dual snapshots/status and fresh matching patched-material calibration. Prefer new isolated prepared stack; no in-place evidence rebinding, reset or capacity promotion. Static only.

## 2026-12-13 02:30 预热 v2：新隔离栈重做校准/暖机；同实例无复位 2k/30s 正式步 VALID_ABOVE_CANDIDATE_SLA（仅排空 2.94s 超候选阈值）

- **授权与路线**：按 02:18 指令，v2 补丁 `031378a071e100c29696a9e404c6d88d4e183564ef8932ac73cb494deb79f55e` 为唯一路线，未叠 v1。v2 直接应用到已材料化的 `69d984de` 树（gate `adbeb4ca…`、client `038919c5…`、qpc `8da163b6…`、测试 `176ad016…/62bf3195…`）；应用后 gate `0ec9ecb4…`、client `978e13bc…`、qpc `c67dcf98…`、测试 `df0690f6…/7d06374c…`。离线测试：变更的 Python 两套 `25/25 OK`（含未改动 host-clock 共 `30/30 OK`），Node `11/11 PASS`；直接执行无 `__main__` 的 QPC 测试是 no-op，未计入通过。
- **前轮 02:04 5s trace 逐秒复盘（只读，`fce700d5…`，10,000 槽位）**：按计划槽位分秒：`0s` write>20ms `286`，write P99/max `111.100/121.113ms`，e2e>20/>200ms `1971/1478`，e2e P95/P99 `490.976/538.751ms`；`1s` write>20 `0`，P99/max `5.898/11.869ms`，e2e>20/>200 `560/91`，P95/P99 `187.627/262.494ms`；`2s` write>20 `0`，P99/max `5.523/7.527ms`，e2e>20/>200 `1/0`，P95/P99 `6.702/13.267ms`；`3s` write>20 `0`，P99/max `4.418/7.706ms`，e2e>20 `0`，P95/P99 `5.119/8.498ms`；`4s` write>20 `0`，P99/max `2.346/3.089ms`，e2e>20 `0`，P95/P99 `3.265/4.406ms`。总计 write>20 `286/10,000`、>50 `163`，P95/P99/max `6.8288/55.1949/121.113ms`；pre-release>20 `0`、pre max `4.0095ms`；286 个慢写全部是 post-release，post max `120.6266ms`。e2e>20/>50/>100/>200 `2532/2355/2168/1569`，P95/P99/max `371.5938/490.9757/604.3265ms`；response-after-release>20 `2526`，P99 `490.5296ms`。
  - **集中程度**：`0–1.5s`（n=3000）write>20 `286`、e2e>20 `2531`、e2e>200 `1569`，e2e P95/P99 `478.9383/533.7519ms`；`1.5–2s`（n=1000）write>20 `0`、e2e>20 `0`，e2e P99 `10.9046ms`；`2–5s`（n=6000）write>20 `0`、e2e>20 `1`（`20.0138ms`），e2e P99 `8.5754ms`。89 个槽位出现任一 write>20；其中 50 个四 worker 全部 >20、19 个 3 个、9 个 2 个、11 个 1 个；>100ms 的写集中在槽 `107–113`。445 个槽位出现任一 e2e>200，其中 331 个四 worker 全部 >200。前 10 个槽位 write 仅 `1.7–4.8ms`，但 40 个响应全部 `172.8–387.9ms` 且 >200ms。
  - **每 worker**：write>20 `71/63/77/75`；e2e>20 `631/632/637/632`；e2e P99 `489.17/493.74/489.81/487.28ms`；client CPU `39.272/39.005/38.349/38.706%`；event-loop P99 `2.363/2.454/2.353/2.812ms`；max in-flight `185/185/178/184`；controller CPU `0.3125%`。与 00:59 30s 的 client CPU `21.49–21.81%`、event-loop `1.98–2.00ms`、controller `0.15625%`、in-flight `180–186`、lane util `0.357` 对比：本轮 5s 的 CPU/event-loop 更高，但仍在门禁内，不能解释 55ms/490ms 的回包慢；00:59 的 30s 只是把同一个开头瞬态稀释到 `write>20 257/60,000`、`e2e>20 2853`、P95/P99 `10.3923/362.0346ms`。
  - **本机能证明/不能证明**：trace 证明慢写全部发生在 `0–1.5s` 的 post-release 阶段，控制器计划本身未晚（pre-release 从不超过 20ms，最大约 4ms），且四个 worker 在同一批槽位同步出现；响应从第一波起就慢而写出很快。trace 不含 TCP 建连、socket 队列、内核发送缓冲、服务端队列或 JVM/DB 时间戳，**不能证明** Neon 的“建连/首波背压”假设，也不能证明服务端或客户端单一根因；“建连/首波背压”仍是待验证假设，不把相关性当根因。
- **v2 新隔离工程**：`ve-cap-openloop-warmbaseline-v2-20261213-01`，业务 `a3f5c490…`、JAR `347c2082…`、batch `250`、consumers `4`、prefetch `500`、4×512、`node:20-alpine`；Compose 仅内部网络、无宿主发布端口、单 app；`fresh_isolated=true`、`single_app=true`、`no_published_ports=true`，MySQL `REPEATABLE-READ`、`Asia/Shanghai`，镜像 ID 与 manifest 固定值一致。新 `config_fingerprint=01f3f3969681f06f9471cf4b826b0c428ff66ec657918e38a8f53c1ec43d17dc`；启动前宿主 CPU `7%`、空闲内存 `6,384,960 KB`，无 loadgen 进程，02:04 旧 app `RestartCount=0`、启动时间未变。
- **新 2k/15s 4×512 空校准（PASS）**：`written_qps=2000.0`、`send_rate_ratio=1.0`、`client_delay_p99_ms=2.1319`、`slot_to_http_resp_p99_ms=2.4631`、`lane_utilization=0.0059`、`client_cpu_pct_max=19.2748`、`client_event_loop_p99_ms_max=1.9333`、`controller_cpu_pct=0.2083`、`clock_drift_ms_max_abs=1.4286`；`calib_verdict.json` SHA-256 `1a5c20b2294ca5513a250440e0bde21013c3ab5cc27b1431f5fb26091cec7460`，`qpc.json` `78971e6a419e860e592869767a5b51848a3e359084c44ac78e11398763a2a3eb`。
- **新 2k/5s 暖机（仅作暖机事实）**：`verdict=INVALID_CLIENT_SATURATED`，`reasons=["client_delay_p99_ms=90.34 > 20.0"]`，退出码 1；但 `written_in_window=10,000`、`accepted_total=10,000`、`persisted_orders=10,000`、`failed_count=0`、`uncertain_count=0`、`error_rate=0`。`after-db` 10,000 单全 `status=0`，16 桶守恒，桶库存 `61,872–61,876`，合计 `990,000`；Redis `stock=990000/users=10000/refund=0`；六队列全 0；`confirmed_p*.txt` 10,000 个唯一订单与 DB 的 ID/用户双向完全一致。该轮只保留为暖机事实，不声称容量、不据此升级。新暖机 trace 也呈同一形态：write>20 `355/10,000` 全部在 `0–1.5s`（`0s` 355，`1s` 后 0），write P99/max `90.3393/111.2857ms`，pre-release max `2.2154ms`；`0–1.5s` e2e>20 `2690`、>200 `1684`，`1.5–2s` write>20 `0`、e2e>20 `118`，`2–5s` write>20 `0`、e2e>20 `12`、e2e P99 `14.3442ms`。这与 02:04 的旧形态一致，支持“开头冷态/首波瞬态”而非固定服务端容量，但同样不是根因证明。`step_verdict.json` SHA-256 `776936e06f9570df0b3ebd3ea2308b7eb2c49566a1a960ce71be9148023871c3`；`qpc.json` `f3ff1cda3374fe2901bd09fd63881b2213a110d4346587b99733b27cca6c38e6`；`after-db.tsv` `bec428c2e4bc6c7b7aca274500c788fa80159dc20e8c42298afc46cdd1d80a5d`。
- **暖机后双快照与 publisher confirm 绑定**：两次只读快照 end-to-start `8.297s`、start-to-start `14.782s`；DB/Redis/MQ/channels/identity 两次逐字节一致。归一化 DB SHA 与暖机 `after-db` 均为 `f9c7cb24e1fd520b2df1117cfe1e7815da660f9352116a414e2568ebfae2834e`；MQ canonical SHA 均为 `6362f9983aa44007a3063bbdb514b0eec3a736827ab19e79aba60a23e65f4634`；Redis users sorted SHA 均为 `bd41f875854a56b30b602072e75a506e09829e419c95a803f80f96e72c32782f`。10,000 单全 `status=0`、16 桶守恒、`pending/consume=0`，Redis `990000/10000/0`，六队列全 0。RabbitMQ `list_channels` 读取 `confirm,messages_unconfirmed,messages_unacknowledged,messages_uncommitted`：31 个 channel 全部 `confirm=true`，三项未完成计数最大均为 `0`；1 条 app connection 为 `running`、`send_pend=0`；app 日志 `ERROR/Exception/WARN` 均为 0。旧 02:04 暖机证据哈希（`after-db` `72fd2960…`、`after-redis` `cda72655…`、`after-mq` `1c6c8f73…`、`step_verdict` `21dbf072…`、`qpc` `fce700d5…`）与旧 app `RestartCount=0` 均未变。`binding.json` SHA-256 `cfe7cfedb5959f9803517abbf2d953c1fb783fb51d6cf9e8fa95e353ac6fc5f9`；channels `3ec53069fd06305d5fcd959324b33b385decb7e844ec65f98aedc674a1517e6e`；identity `2cba9a1cef11f898f52062352e289161ebfdeea229b428ecba0f414383b01cd3`。
- **同实例无复位 2k/30s 正式步**：命令固定为 `run-step --windows-qpc --rate 2000 --duration-sec 30 --procs 4 --lanes 512 --allow-warm-baseline --user-base-offset 60000000 --quiescence-wait-sec 5.0`。正式步前 `before-quiesce.json`：`elapsed_mono_sec=9.3913`、`quiescent=true`，两次 DB/Redis/MQ 哈希均等于暖机 `after`；`before.ok` 为 `warm_baseline=true/baseline_orders=10000/user_base_offset=60000000`。**verdict=`VALID_ABOVE_CANDIDATE_SLA`**，唯一 reason `drain_sec=2.94 > 2.0`，`should_stop_ladder=false`；这是候选阈值判定，不是 PASS，不声称稳定容量。
- **正式步测量**：`planned_slots=60000`、`written_in_window=60000`、`written_qps=2000.0`、`accepted_total=60000`、`accepted_qps=1999.87`、`persisted_orders=60000`、`inject_persisted_tps=1958.33`、`inject_persisted_slope_tps=2003.16`；`error_rate=0`、`uncertain=0`、`failed=0`、`success=60000`。`client_delay_p99_ms=2.7986`、`slot_to_http_resp_p95/p99=3.1598/4.6607ms`、`lane_utilization=0.0078`、`max_in_flight=16/2048`、`client_cpu_pct_max=21.8013`、`client_event_loop_p99_ms_max=1.9763`。`drain_sec=2.936625`、`mq_ready_max=0`、`mq_unacked_max=756`、最终六队列全 0；`accept_minus_persist_at_inject_end=1246`、slope `-3.21/s`，排空期在收敛。
- **正式步逐单/桶/Redis/队列对账**：`after-db` 共 `70,000` 单，全部 `status=0`；前 `10,000` 单 tuple 与暖机 after 完全一致（未改写/未改 status），新增 `60,000` 单的 user_id 全部落在 `60,000,000 + p×1,000,000,000` 的 15,000 槽区间；每桶仍满足 `62,500 = 库存 + 本桶订单`，桶库存合计 `930,000`。Redis `stock=930000/users=70000/refund=0`，用户集合与 DB 完全一致；六队列全 0；`confirmed_p*.txt` 60,000 个唯一订单与新增 delta 的 ID 双向完全一致、用户映射一致；`failed_p*.txt`/`uncertain_p*.txt` 全空。`step_verdict.json` 对账四项全 true。
- **正式步 trace 复核**：60,000 条请求中 write>20ms `0`、e2e>20ms `0`（含 `0–1.5s`）；write P99/max `2.7986/11.6993ms`，e2e P99/max `4.6607/12.5153ms`，pre-release max `5.0124ms`，post-release max `11.6491ms`。`0–1.5s` write P99 `3.2608ms`、e2e P99 `5.1810ms`；`2–5s` write P99 `2.4825ms`、e2e P99 `4.1478ms`；`5–30s` write P99 `2.7861ms`、e2e P99 `4.6479ms`。这说明同一实例经过 5s 暖机后，正式 30s 从第一波起没有复现 5s 暖机的首波慢写/慢回包；但这是观测事实，不据此宣称根因已定位。
- **正式步后复核**：结束后约 5 秒只读复核，DB/MQ 与正式 `after` 完全一致（无后台新增/改写），31 个 channel 仍全部 `confirm=true`、三项未完成计数 `0`；app `RestartCount=0`、`StartedAt=2026-12-12T18:21:21.911Z` 未变；旧 02:04 栈 app `RestartCount=0`、启动时间未变。未复位、未重启、未删除、未跑 4k。
- **证据哈希（本地；未上传原始日志/订单 ID/凭据）**：正式 `step_verdict.json` `9d819dae54adc69bcebee7f61d04a79c12d56448300fa3593a30c73b37b956ed`；`qpc.json` `42fab25e714f24d20ed5afc885da051983da250b2f47ddf78d007bac86187b1b`；`after-db.tsv` `9bfdc5b325e1dc19a8dc24c092063e336d6e7a1257edde67e6db074ed2527ab1`；`after-redis.tsv` `a6f7d390da735f3ef84f6788237059971b802218443c8a3b45c3be43e34f0055`；`after-mq.json` `1c6c8f73ec1f6b3879bd4cb6eb905134d74ee728634aaeef6923c67011d6b699`；`formal_evidence.json` `105b9a68dcff34487e2f51a0e5a5212fc26fbddcd63ac7832c1002f36b3f6bf3`；`trace_summary.json` `bd5cab556b4dd4d98c66bf27e86bfd45332198958c12a5ac60e86858c83a0ef5`；`material_check.json` `9119b6fa583de0d5c5c9dc7e430b83ac35dc98eb6d48bdbd7f894844cf0c8ada`；`manifest.json` `d8b62848c4da08e74c0abda32cdd3e7c3db87992bf432802e88f4b8d6fcb80fe`；`schema.sql` `b29d82150f8f961c216710756fe48d9e7b3eb2dd09e0ae0bdb2f8e51ef427520`；`prep_evidence.json` `cd2097294c3cd40c30215c821115af26e5b96d30ad832baa630372d393fc9685`。
- **边界与下一步**：正式 2k 的 `VALID_ABOVE_CANDIDATE_SLA` 仅由 `drain_sec=2.94` 触发；不把它写成容量通过或稳定 TPS，不据此升 4k、不跑更高档。未改业务、脚本、权限、阈值；未动旧栈、Fin、其他容器/进程；新栈和全部证据保留供只读复核。publisher 侧仍只有 channel 级 confirm 与未完成计数为 0，应用未暴露成功回调累计计数，残余不确定性保留。

## 2026-12-13 02:53 4k/30s 诊断：4k/15s 空校准 PASS；正式步被 raw-fleet 50ms 逐秒写出规则拦截，判定 INCONCLUSIVE_MISSING_EVIDENCE 并停梯

- **授权与 2k 判读（Neon，02:35 转达）**：按乐宝授权直接做 4k/30s 诊断，不重跑 2k、不改 2k 判读、不自行跑 6k。Neon 结论：2k `drain_sec=2.936625s` 是从停止计划发单到最后一次 DB/MQ 双满足采样的上界，含 worker join、尾批、RabbitMQ management 统计与轮询，不是纯业务排空；原 gate `VALID_ABOVE_CANDIDATE_SLA`、`should_stop_ladder=false` 与 2s/原停线均不变。2k 固定原证据：[47bda324 的 L517](https://github.com/xiaolebao516/voucher-engine/blob/47bda324c6ca37fbaa5ddb6562b55e143ee1f78f/RESULT-FEED.md#L517)。本轮未复位、未重启、未删数据、未改业务/脚本/阈值/权限。
- **2k drain 只读拆解（保留观测分辨率）**：窗口结束 t=30.000000s；`timing.json.joined` 相对窗口结束 +569.347ms；首个可见 70,000 单 +575.677ms（前一采样 -144.542ms 时 68,750 单，间隔 720.219ms）；MQ unacked 最后非零 537 在 +2,674.196ms，首个 0 在 +2,936.625ms（间隔 262.429ms）。drain 采样轮询约 259–266ms，RabbitMQ management 统计约 5s 粒度；因此 2.936625s 是保守采样上界，不是纯业务排空。2k 原判定不因本轮改变。
- **机器/身份/隔离预检（02:44–02:47 +08:00，只读）**：宿主 CPU 11 次采样 0.37%–3.13%，WSL2/Docker VM 5.04s 内 2.70 CPU 秒（0.54/32 核=1.68%），可用内存 4.35–4.81GB；54 个运行容器无 loadgen/calib；Fin 仅 `finservice-mysql84` 0.30%–1.26%，无 Fin 负载。新栈 `config_fingerprint=01f3f396…`、业务 `a3f5c490…`、JAR `347c2082…`、batch 250/consumers 4/prefetch 500、4×512、镜像 ID 全部与 manifest 一致；内部网络、无宿主发布端口、单 app；app `RestartCount=0`、`StartedAt=2026-12-12T18:21:21.911Z`；旧 2k 栈 4 服务运行且未动。
- **70k 双快照与安全窗口**：两次只读快照 end-to-start 6.006s、start-to-start 12.735s；DB/Redis/MQ/channels/connections 两次逐字节一致。归一化 DB `d11975ff…`、Redis `5b53c448…`、MQ `146e16ea…`、channels `17f9faa7…`、identity `1387ac1e…`；与已归档 70k after 的 DB/Redis/MQ 完全一致。70,000 单全 `status=0`、16 桶合计 930,000、Redis `930000/70000/0`、六队列全 0、31 个 channel 全 `confirm=true` 且三项未完成计数 0。最早订单 `2026-12-13 02:22:34 +08:00`、`expire_seconds=86400`，最早过期 `2026-12-14 02:22:34`，当时余量 23.605h，足够本轮+排空+末次复核。`binding.json` SHA-256 `cf5cc25e…`。
- **4k/15s 匹配空校准（唯一一次，PASS）**：窗口 `02:47:41.948–02:47:56.948 +08:00`，4×512、`windows-qpc-v1`。`written_qps=3999.73`、`send_rate_ratio=0.9999`、`client_delay_p99_ms=2.2493`、`slot_to_http_resp_p99_ms=2.6769`、`lane_utilization=0.0117`、`client_cpu_pct_max=31.4953`、`client_event_loop_p99_ms_max=1.7818`、`controller_cpu_pct=0.1042`、`clock_drift_ms_max_abs=1.4533`；`calib_verdict.json` `e3fa68a9…`、`qpc.json` `d2a69448…`。
- **4k/30s 正式步（同栈保留 70k、不复位）**：窗口 `02:48:32.540–02:49:02.540 +08:00`；命令 `run-step --windows-qpc --rate 4000 --duration-sec 30 --procs 4 --lanes 512 --allow-warm-baseline --user-base-offset 70000000 --quiescence-wait-sec 5.0`。`before-quiesce` `elapsed_mono_sec=9.6087`、`quiescent=true`，两次 DB/Redis/MQ 哈希均等于 70k after；`before.ok` `warm_baseline=true/baseline_orders=70000/user_base_offset=70000000`。
- **gate 判定（必须保留）**：`INCONCLUSIVE_MISSING_EVIDENCE`，`should_stop_ladder=true`，`bottleneck_clue=MISSING_EVIDENCE`，唯一 reason `missing/invalid client fields: ['invalid raw fleet: per-second write acknowledgement exceeds 50ms']`。固定 QPC replay 在每 worker 每秒边界（i=0,1000,…,29000）检查 `write_ns - due_ns <= 50ms`；本次 120 个边界中 4 个超限，均在 slot 4000（t=4s）：worker 0–3 分别 +334.04/+324.30/+339.88/+331.46ms。**未放宽、未重跑、未改判**；4k 无 gate-valid 容量结论，5k/6k 未跑。
- **实测 trace（同一 raw QPC 独立重算，仅诊断）**：120,000 个计划槽全部写出并 success；窗内写出 119,996（3,999.867 QPS）、窗内成功 119,992（3,999.733 QPS）；窗内落库 `118,574/30=3,952.47 TPS`，排空后 120,000。`scheduled→write` P50/P95/P99/P99.9/max `1.613/2.848/21.558/348.153/384.782ms`；`scheduled→success` P50/P95/P99/max `2.884/172.999/429.559/708.925ms`；`release→success` P99 `429.368ms`。慢写在两个同步窗口：约 2.6–2.8s 最大约 100.3ms，约 3.8–4.55s 最大 384.78ms；四 worker 同步。若只看原 50ms E2E 候选阈，实测 P99 也远超；但这是诊断事实，不构成改判或通过。
- **排空/错误/尾部**：`drain_sec=2.478406s`（同样的采样上界）；DB 到 190,000 的首个样本 +575.592ms，MQ unacked 首次 0 在 +2.472884s，unacked 587 从约 28s 持续到 31.9s 后清除。`failed=0`、`uncertain=0`、`error_rate=0`、`success=120000`，无 timeout 类别；4 个 write 在窗后（最后 30.0007s），8 个 success 在窗后（最后 30.0029s），均为尾部而非失败。`qpc.json` `456be3b6…`、`step_verdict.json` `f47cb48f…`、`timing.json` `d08d58a0…`。
- **对账（独立只读复核，PASS）**：190,000 单全部 `status=0`；70,000 baseline tuples 全部保留（70,000/70,000）；新增 120,000 单全部 `status=0`，UID 精确落在 `70,000,000+p×1,000,000,000 + 0..29,999`；四个 `confirmed_p*.txt` 各 30,000，QPC success 集合与 confirmed 完全一致，confirmed ID 集合与新增 DB ID 双向一致，UID 映射一致。16 桶库存合计 810,000，每桶 `库存+本桶订单=62,500`；`pending=0/consume=0`。Redis `stock=810000/users=190000/refund=0`，用户集合与 DB 一致；六队列全 0；31 channel 全 `confirm=true`、未完成计数 0、connection `send_pend=0`；app `RestartCount=0`、`StartedAt` 未变；app 日志 38 行、`ERROR/Exception/WARN=0`。两次 postcheck 快照 end-to-start 6.008s、start-to-start 11.988s，逐字节一致，DB/Redis/MQ 与 gate after 完全一致。`binding.json` `76e615b0…`。
- **可能原因与本机不能证明的**：trace 证明 slow write 是同步的写出/回包排队事件，不是落库失败：四 worker 在 2.6–2.8s 与 3.8–4.55s 同步延迟，worker 相邻事件最大间隔仅 33–57ms，控制器 release 最大晚 19.88ms（P99 0.54ms），client CPU 38.9%–39.4%、event-loop P99 约 2ms；因此不是简单的 worker 事件循环冻结。可能是应用/JVM（GC/safepoint/线程池）、MySQL 提交/fsync/锁、RabbitMQ publisher-confirm/流控、Docker/WSL/宿主 I/O 或调度，甚至同步的客户端 Node GC；本轮无法定位。该窗口 app/RabbitMQ/MySQL 日志 0 行；Redis 仅在 02:48:33.118–33.219 做了一次 RDB save（0.1s 完成，与 2.6s/3.8s 不同步）；Redis `aof_delayed_fsync=0`、MySQL `Innodb_log_waits=0`/pending fsyncs 0，均不能排除瞬时抖动。不能证明单一根因；trace 不含 TCP/socket 队列、服务端线程池、JVM GC 或逐秒 DB/broker 延迟，相关不等于因果。
- **边界/当前状态**：未复位、未重启、未删数据、未改业务/脚本/权限/阈值；未动旧栈、Fin、其他容器/进程；新栈保留 190,000 单及全部原始证据，旧栈保留 70,000 单。宿主末次只读采样 CPU 0.93%/3.27%/1.94%、空闲内存 4,371,488 KB，无 loadgen/calib/null/stream 容器；app/old app `RestartCount=0`、`OOMKilled=false`。4k 失败按原判停梯，不跑 5k/6k，等待人工决定。
- **证据哈希（本地；未上传原始日志/订单 ID/凭据）**：4k `step_verdict.json` `f47cb48f…`；`qpc.json` `456be3b6…`；`after-db.tsv` `f48c2059…`；`after-redis.tsv` `2f4e47e9…`；`after-mq.json` `1c6c8f73…`；`before-quiesce.json` `01634551…`；`trace_analysis.json` `aee2a37b…`；postcheck `binding.json` `76e615b0…`；70k 双快照 `binding.json` `cf5cc25e…`；4k `calib_verdict.json` `e3fa68a9…`；`calib_qpc.json` `d2a69448…`；`final_state.json` `6dd0ac98…`；`log_window_counts.json` `ae186ded…`。

- **固定链接**：[4k 段（提交 d751555b）](https://github.com/xiaolebao516/voucher-engine/blob/d751555b779702ad8e08833b346dfb4eecb6e2be/RESULT-FEED.md#L536-L550)

## 2026-12-13 03:00 3k/30s 中间档（新指纹新隔离栈）：固定 gate 判定 VALID_ABOVE_CANDIDATE_SLA（非 PASS）；附 4k 50ms 只读复盘

- **授权与路线**：按乐宝 03:00 授权和 Neon 结论，4k 原 `INCONCLUSIVE_MISSING_EVIDENCE`、原停线和阈值保留，不重跑 4k、不跑 5k/6k；先只读复盘原 4k，再在全新同口径隔离栈跑唯一的 3k/30s 中间档。未改业务、脚本、阈值、权限；未复位/删除旧现场；未动 Fin 或其他栈；3k 结果先回，不启动 4k 或更高。
- **4k 50ms 只读复盘（旧 190k 归档；仅时间关联，不作因果）**：`t=2.4–3.0s` 每 worker 最大在途 `107/99/101/104`，总计 `411`（2.700s），四 worker 均 `>64`；`write→success` 先于 `due→write` 起升：前者首次跨 50/64ms 在 `[2.400,2.450)`，p95 `138.366ms`、max `186.6671ms`、`140/200 >50ms`；后者首次跨 50ms 在 `[2.600,2.650)`，p95 `81.677ms`、max `100.2586ms`、`15/200 >50ms` 且 `>64ms`。`t=3.6–4.8s` 每 worker 最大在途 `354/369/368/372`，总计 `1462`（4.300s），均远大于 64；`write→success` 首次跨 50ms 在 `[3.600,3.650)`，p95 `533.8284ms`、max `576.5678ms`、`200/200 >50ms`；`due→write` 首次跨 50ms 在 `[3.800,3.850)`，p95 `104.6574ms`、max `111.6487ms`、`118/200 >50ms`、`116/200 >64ms`，先后顺序仍是回包侧先、写出侧后。
- **4k 逐 worker 同步与后段**：`2.4–3.0s` 的 `due→write` 最大值 `83.6764/97.1603/100.2586/90.76ms` 全在 `[2.600,2.650)`，`write→success` 最大值 `198.6197/205.4844/205.7961/199.0436ms` 全在 `[2.500,2.550)`；`3.6–4.8s` 的 `due→write` 最大值 `384.7822/366.8344/374.734/376.558ms` 全在 `[4.100,4.150)`，`write→success` 最大值 `571.5709/576.5678/570.1565/564.053ms` 集中在 `[3.600,3.700)`，四 worker 接近同步。`4.25–4.30s` 在途仍为 `354/369/367/372`，但 `write→success` p50 已回落到 `220.63ms`、`due→write` p95 仅 `2.17ms`，说明写出侧瞬态先退、完成侧积压仍在；`4.10–4.15s` 的 `due→write` 为双峰（p50 `2.69ms`、p95 `377.82ms`、max `384.7822ms`、`93/200 >50ms`）。这些只是 50ms 桶的时序线索，不能证明同秒历史因果；`stall_50ms_buckets.json` SHA-256 `127b046161aa3c1d3c509d60ebcb2a21efe8375cd1e7f71f8b2df0f492b45573`，`trace_analysis.json` `aee2a37b312416387b9379f34f04ac697cebf417e7d0e2cac0af6c27689f9ac4`。
- **新隔离栈**：`ve-cap-openloop-warmbaseline-v3-20261213-01`，业务 `a3f5c490…`、JAR `347c2082…`、batch `250`、consumers `4`、prefetch `500`、4×512、`node:20-alpine`、MySQL 双 1/`REPEATABLE-READ`/`Asia/Shanghai`、publisher confirm/手动 ack；仅内部网络、无宿主发布端口、单 app。新 `config_fingerprint=e69ad4fff11be006caf78b993c839a220886dae79e5cdbe20623b8fab688825c`；只改了运行元数据 arm 标签，未改 JAR、脚本或运行时配置。app `StartedAt=2026-12-12T19:13:46.594260823Z`、`RestartCount=0`、`OOMKilled=false`；镜像 ID 与 manifest 固定值一致。原 190k v2 现场未动，`db-count=190000`；旧 4k `step_verdict` `f47cb48f…`、`qpc` `456be3b6…` 哈希未变；旧 2k app 启动时间未变；Fin 仅 `finservice-mysql84` healthy，无 Fin 负载。宿主启动时 CPU 采样 `1.7/4.3/3.2/3.0/2.3%`、可用内存 `5,601.6MB`、D 盘 `717.6GB` 空闲；结束后 CPU `1.8–3.6%`、可用内存 `3,963.2MB`、D 盘 `717.58GB`、C 盘 `32.97GB`，新栈未出现资源不足导致的 OOM/重启；未停旧栈。
- **4k/15s 空校准（PASS，用于 3k 档）**：`written_qps=3999.73`、`send_rate_ratio=0.9999`、`client_delay_p99_ms=2.7998`、`slot_to_http_resp_p99_ms=3.4334`、`lane_utilization=0.0127`、`client_cpu_pct_max=34.1476`、`client_event_loop_p99_ms_max=1.807359`、`controller_cpu_pct=0.0`、`clock_drift_ms_max_abs=1.4736`；`calib_verdict.json` `d9e0195190491aaf080a29f68defcae75202648634de488de92972e33d1076a3`，`qpc.json` `6ec24980a28455117f414fb39aa60dbffeef7fa29bbec5edc48cdae9d4f7f2d3`。既有 gate 明确只要求同 `config_fingerprint`、同 procs/lanes、同 clock basis、原始 QPC 可重放且 `calib.target_qps >= step rate`，`4000 >= 3000`，因此未改守卫、未另跑 3k 校准。
- **2k/5s 暖机（50M 段；仅作暖机事实）**：`verdict=INVALID_CLIENT_SATURATED`、`should_stop_ladder=true`，唯一 reason `client_delay_p99_ms=24.01 > 20.0`，原样保留、不写成 PASS。`planned_slots=10,000`、`written_in_window=10,000`、`accepted_total=10,000`、`persisted_orders=10,000`、`failed_count=0`、`uncertain_count=0`、`error_rate=0`；`inject_persisted_tps=1910.8`、`orders_at_inject_end=9554`、`drain_sec=0.558319`。逐秒写出边界 20 个全部通过（max `6.7293ms`，`0 >50ms/64ms`）；但 `0–1.5s` 回包侧很慢（0.5s 桶 `slot→HTTP` p99 `371.75/403.66/347.67ms`，`due→write` p99 `62.17/54.27/8.80ms`），`2.5s` 后回到个位数/十几毫秒。该慢仅集中在发压冷启动首波，且除 `client_delay` 外没有 gate 的其他失败原因；按授权只保留为暖机事实。`step_verdict.json` `5e6b6d052b9e53d87e7154ca1e48ba527be7f009da4580877f647baecc0e9b26`，`qpc.json` `a2a6c2397973a3fbbdab353062d7d8c50a41ce241acaa41a295b184abd1c0bdb`，`after-db.tsv` `fe9aa10f724899f28bfa2a6b5047522688408d3bd0762c36325a75d77f211d33`，`after-redis.tsv` `a1f0ffd57488d3cbb4c0bec5ba98eef1f481cad07cebdf17d69340d1b6100d10`，`timing.json` `6828d9365209a7c0198bae82d6f542fec5f372697fde1f4a210fec78f75b5ac9`。
- **暖机 after 双快照/确认绑定**：两次只读快照 start-to-start `12.158s`、end-to-start `6.002s`，DB/Redis/MQ/channels/connections/identity 逐字节一致；归一化 DB `450a6729f1decb1b7b50c1b799bea4332e0db4d1b6528ca87072758b9889eb60`、Redis `996267e4cce925a71efd2c1d02d0004ad34078f95be1c4a75aa0f9ab4ad6c169`、MQ `146e16ea564c1d51c8d7a34446e0af3557bc559c7908c95c72dc41adb466e6ba`、channels `08bfdc37995ae3c162e7db1c44c6a947db72c3ede9f9bafe61d5d1e117136f2e`、identity `6f26e7bec58030a590000a8d30bf1eeaa350ce3fa5a63f722d476a335aecd048`；10,000 单全 `status=0`、16 桶库存合计 `990,000` 且逐桶 `库存+订单=62,500`、`pending=consume=0`；Redis `stock=990000/users=10000/refund=0`；六队列全 0；31 个 channel 全 `confirm=true`、未完成计数 0，1 条 connection `send_pend=0`；app 日志 38 行、`ERROR/Exception/WARN=0`。`binding.json` `f79d181bcecfc14608d998ad89b57ab448dca2db4ee9d3e5cf7a738e1288be35`，暖机 timing 分析 `fe2138e54df40494caf2b3252010976531d70f4c08e003fc451981b71155b226`。
- **3k/30s 固定判定（必须保留）**：同实例、不重启、不复位，新目录、60M 分离段、quiescence 5s；命令为 `run-step --windows-qpc --rate 3000 --duration-sec 30 --procs 4 --lanes 512 --allow-warm-baseline --user-base-offset 60000000 --quiescence-wait-sec 5 --max-drain-wait-sec 60 --start-lead-ms 2500`。**verdict=`VALID_ABOVE_CANDIDATE_SLA`**、`should_stop_ladder=false`，唯一 reason `drain_sec=6.66 > 2.0`，`threshold_policy=candidate_experimental_criteria_not_owner_approved_sla`，`bottleneck_clue=UNATTRIBUTED_INSUFFICIENT_TELEMETRY`；这是候选阈值判定，不是 PASS，也不声称稳定容量。`step_verdict.json` `7fa3e47e3c69dc600a1667699f19c6b97d86505f80f3b4f32a9cc7399e910184`。
- **3k 测量**：`planned_slots=90,000`、`written_total=90,000`、`written_in_window=89,996`、`written_qps=2999.87`；`accepted_total=90,000`、`accepted_in_window=89,992`、`accepted_qps=2999.73`；`persisted_orders=90,000`、`orders_at_inject_end=88,808`、`inject_persisted_tps=2960.27`、`inject_persisted_slope_tps=3000.23`。`error_rate=0`、`uncertain_count=0`、`failed_count=0`、`success=90000`，无 timeout 类别。`client_delay_p99_ms=3.7926`、`http_resp_p95/p99=4.8941/13.5754ms`、`slot_to_http_resp_p95/p99=5.198367/13.925434ms`、`lane_utilization=0.0791`、`max_in_flight=162/2048`、`client_cpu_pct_max=31.2130`、`client_event_loop_p99_ms_max=1.889279`。
- **3k 排空拆解**：窗口结束 t=30.000s，`timing.joined` 相对窗口结束 `+0.556s`；首个只读 drain 样本 `+0.563s` 已显示 `db_orders=100000`，因此首次 DB 凑齐的**采样上界为 +0.563s（<1s）**，不是 6.66s；`drain_sec=6.661769` 是从窗口结束到 DB 与六队列首次同时满足的保守上界。MQ 在此后的采样中 `ready=0`、`unacked` 从 `371` 升到 `751` 并保持到 `+6.656s` 才归零，`mq_unacked_max=898`、`accept_minus_persist_at_inject_end=1184`、slope `-0.3/s`；6.66s 主要落在 MQ 未确认消费尾部，不是 DB 落库；是否为批量确认策略需另行证明。`timing.json` `c170963ea987d70605b7bee479b6c36bbccd7783b05de1abce6bf4da1cb7515e`。
- **3k 逐单/桶/Redis/队列对账（独立只读，通过）**：100,000 单全部 `status=0`；暖机 10,000 单 tuple 全部保留；新增 90,000 单 UID 精确落在 `60,000,000 + p×1,000,000,000 + 0..22,499`；四个 `confirmed_p*.txt` 各 22,500，QPC success 集合与 confirmed 完全一致，confirmed ID 集合与新增 DB ID 双向一致、UID 映射一致；16 桶库存合计 `900,000`，逐桶 `库存+本桶订单=62,500`；`pending=0/consume=0`；Redis `stock=900000/users=100000/refund=0`，用户集合与 DB 一致；六队列全 0；31 channel 全 `confirm=true`、三项未完成计数 0、connection `send_pend=0`；app `RestartCount=0`、`StartedAt` 未变；app 日志 38 行、`ERROR/Exception/WARN=0`。`after-db.tsv` `b5d4ae049fd8813265d68d7e01c45577cd722236e36600a200845fa231e9570e`，`after-redis.tsv` `4529746ad9e9d71d3d198be14cb40629aad4e7e6abcb6dbb2be2fe9ccd5c2c9d`，`after-mq.json` `1c6c8f73ec1f6b3879bd4cb6eb905134d74ee728634aaeef6923c67011d6b699`，`binding.json` `5f1630d053e2c458384c3457c410ef501fe06444fe91e019ce9b49fac4d5c4d1`。
- **3k 后双快照**：start-to-start `12.343s`、end-to-start `6.005s`，DB/Redis/MQ/channels/connections/identity 两次逐字节一致，且 DB/Redis/MQ 与 gate `after` 完全一致；归一化 DB `3faa63b33746388f055eff47e25c17d3358a949183307dbc3ac908d93b5de768`、Redis `e113d45094997be30767a1addca8e9ceb02972e130c62becf3a831305051eba4`、channels `4c3303621947f7d42e1986b609707cf223b4f3891c4653bf396088c530400fcb`、identity `6f26e7be…`。`final/binding.json` 未发现后台新增/改写或 publisher 未完成计数。
- **Neon 额外判读（不覆盖原 gate）**：① 每 worker 每秒写出边界 `120` 个，max `3.8198ms`、`0 >50ms/64ms`；② 发出侧 `client_delay_p99=3.7926ms ≤20ms`；③ `slot_to_http_resp_p99=13.925434ms ≤50ms`；④ 首次 DB 凑齐采样上界 `+0.563s <1s`。四项均满足，但这不改变固定 gate 的 `VALID_ABOVE_CANDIDATE_SLA`，**不写成 PASS**。
- **3k 辅助时序线索（未改判）**：独立按 0.5s 桶重算，唯一 `p99>50ms` 的桶是 `7.5–8.0s`（n=`1558`，`slot→HTTP` p95/p99/max `95.3485/126.9762/144.5256ms`，`153/1558 >50ms`，`147/1558 >64ms`；`due→write` p99 `16.9235ms`、max `20.8597ms`、`0 >50ms`）。四 worker 最大慢点集中在 slot `5644–5712`（约 `7.53–7.62s`），回包侧同步变慢而写出侧未过 50ms；同一 trace 全局 `write→success` max `131.2863ms`、`due→write` max `20.8597ms`、`slot→HTTP` max `144.5256ms`。这与 4k 一样是“回包侧先起、写出侧后起/不过 50ms”的线索，但本轮 `max_in_flight` 仅 `162/2048`，不能归因于 lane 饱和；可能是应用/JVM、DB/MQ、Docker/WSL 或客户端瞬时停顿，**本轮无法定位**。`step_3000_timing_analysis.json` `c870e483801f40997a101e758e389cac8d5a8c2370c69a34cda144e5e3b56ed3`。
- **GC/未知**：固定 app 镜像内无 `jcmd/jstat/jps/jinfo/jstack/jmap`，无 GC 日志、无 GC 日志文件或挂载，app 日志仅 38 行且 0 GC 行；`/tmp/hsperfdata_root/1` 无镜像内读取器。按授权未安装工具、未开窗内跟踪、未增加负载，因此本轮**没有可读 GC 暂停计数**；上述 7.5–8.0s 回包慢与 751 unacked 平台不能归因于 GC 或任何单一根因。drain 采样约 260ms 轮询、RabbitMQ management 统计约 5s 粒度，6.66s 是保守上界；首次 DB 时间是采样上界，不是精确历史时刻。
- **证据哈希（本地；未上传原始日志/订单 ID/凭据）**：`manifest.json` `dfdd4cfe23176288dd69a1af9663859aabacf2174906d61e29767dcce18886f4`；`compose.json` `0297e94c01e8788847486dc467cf5a96a6bbd1814f3d57a6e52e948988087cd1`；`app.jar` `347c2082a35796c3d3ad7fecc10eea768c523b31fccd0b3052d37edf185d0fb9`；固定 `init.sql` `df431ae3fa47c9d09caf4f129707be69696fe1d3712858e84c8f7483639c343c`；`openloop_capacity_gate.py` `0ec9ecb47d52c245d4e1ddb9fd66d162365c237b2edfc619718c26eaaaa29970`；`openloop_qpc.py` `c67dcf9845899491b80fb98f5c2c43c6479cc9a7da1113bc3c580b1565ddb3f9`；`openloop_client.js` `978e13bcf61212926e3e0bcb25b41cc9f93540661ea9305250f9ef091482dd40`；`openloop_null_server.js` `f913544c0cf3f870da50c57577fd275888798247f533adbd0c4899e4c2b8c8e4`；3k `step_verdict` `7fa3e47e…`；3k `qpc.json` `47fc858201d43952dc5e2699a921c7e9d540fedcad4e741e2e1e0e10d3737114`；3k `after-db` `b5d4ae04…`；3k `after-redis` `4529746a…`；3k `after-mq` `1c6c8f73…`；3k `timing` `c170963e…`；3k `binding` `5f1630d0…`；暖机 `binding` `f79d181b…`；暖机 `qpc` `a2a6c239…`；暖机 `step_verdict` `5e6b6d05…`；校准 `calib_verdict` `d9e01951…`；校准 `qpc` `6ec24980…`；4k 只读 `stall_50ms_buckets` `127b0461…`；4k `trace_analysis` `aee2a37b…`。
- **边界/当前状态**：3k 固定判定 `VALID_ABOVE_CANDIDATE_SLA`、`should_stop_ladder=false`，但只由 `drain_sec=6.66>2.0` 触发；不据此升 4k、不跑 5k/6k、不把 3k 写成 PASS。未改业务、脚本、阈值、权限；未复位、未重启、未删数据；旧 190k/旧 2k 栈、Fin、其他容器/进程均未动；新栈和全部原始证据保留供只读复核。4k 原判仍为 `INCONCLUSIVE`，待人工决定。

- **固定链接**：[3k 段（提交 2fa7ce87）](https://github.com/xiaolebao516/voucher-engine/blob/2fa7ce87bd59f65cf68f5bae5ca773a4d1be5a66/RESULT-FEED.md#L554-L572)
- GPT parameter/E0/E1 focused review: [signed Issue #4](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7658537582) | [fixed 3k evidence](https://github.com/xiaolebao516/voucher-engine/blob/2fa7ce87bd59f65cf68f5bae5ca773a4d1be5a66/RESULT-FEED.md#L554-L572). B 4/100/200 eligible independently after existing isolation/calibration/warm-baseline gates; joint config only. For conditional batch attribution use C 4/1/500, not 4/1/50, at matched load. Old main needs version-aware normal log/outbox/delay-queue reconciliation before E0; historical rate-limited TPS not comparable. No subtraction of architecture residual as causal effect. 3k original verdict retained, no 4k rerun. Static review only.

---

## B 臂：4 consumers / batch 100 / prefetch 200，3k/30s（2026-12-13 03:50 +08:00）

- **授权与范围**：按乐宝 03:42 授权，只跑普通合成下单 B 臂（4 consumers / batch `100` / prefetch `200`），与 03:26 A 臂（4 / `250` / `500`）的正常业务 3k/30s 比较。两者只反映 **batch 250→100 与 prefetch 500→200 的联合配置差值**，不能解释为 batch 或 prefetch 的单一参数收益。未跑 C、E0、4k、5k、6k；未改业务、gate、阈值、系统权限；未动旧栈、Fin 或其他容器/进程；未复位、未删除旧数据。A/B 为顺序单轮探索性对照，不是重复实验，不声称最优或稳定容量。
- **参考材料**：Neon [Issue #4 comment 7658353320](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7658353320)；GPT [Issue #4 comment 7658537582](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7658537582)；固定复核 [L575（提交 affe2179）](https://github.com/xiaolebao516/voucher-engine/blob/affe2179f1b06ca9c7861e0252b12d7d4b677a6a/RESULT-FEED.md#L575)；A 段 [提交 2fa7ce87 L554–L572](https://github.com/xiaolebao516/voucher-engine/blob/2fa7ce87bd59f65cf68f5bae5ca773a4d1be5a66/RESULT-FEED.md#L554-L572)。
- **新隔离栈**：`ve-cap-openloop-b100-20261213-01`，业务 `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`、JAR `347c2082a35796c3d3ad7fecc10eea768c523b31fccd0b3052d37edf185d0fb9`；新 `config_fingerprint=34d3396e21e67dee54fd49512c9dfbe9ff0a897e07ec7ffb2f37a8e2238cc1d4`（A 为 `e69ad4ff…`）。app `StartedAt=2026-12-12T19:46:51.751694421Z`、`RestartCount=0`、`OOMKilled=false`、镜像 `d5ba8a33…`；MySQL/Redis/RabbitMQ/app 镜像 ID 与 manifest 固定值一致。仅内部网络 `ve-cap-openloop-b100-20261213-01_isolated`（`internal=true`），全部服务无宿主发布端口，单 app。宿主预检 CPU `2.1–3.7%`、3k 前后 CPU `1–2%`；`FreePhysicalMemory` 预检 `3.65GB`、3k 前后 `1.98–2.34GB`；Docker VM 上限 `29.37GiB`；B 四容器约 app `1.00–1.03GiB`、MySQL `442.6MiB`、Redis `5.3–8.5MiB`、RabbitMQ `166–234MiB`，未出现 OOM/重启或资源不足导致的停止。与 A 的 compose 差异仅为 project、batch、prefetch；schema 差异仅为合成 marker 与随机只读 audit 密码。
- **同口径条件**：业务/JAR、`init.sql`、客户端、null server、gate、Windows QPC 均与 A 相同；MySQL 8.0.46，`innodb_flush_log_at_trx_commit=1`、`sync_binlog=1`、`REPEATABLE-READ`、`+08:00`；Redis `appendonly=yes`、`maxmemory=268435456`、`noeviction`、初始 `stock=1000000`；RabbitMQ publisher confirm/手动 ack、初始六队列 0；限流 `SECKILL_RATE_LIMIT_ENABLED=false`；Hikari 10；4×512；初始 16 桶 × 62,500 = 1,000,000；暖机 `user_base_offset=50,000,000`、3k `60,000,000`；每 worker 22,500 slots。实际批次分布**未采**（固定 app 只暴露 accepted/committed 计数，没有 batch-size histogram；不以事务数反推批次分布）。
- **生效消费者/prefetch**：app 环境 `SECKILL_ORDER_CONSUMER_BATCH_SIZE=100`、`CONCURRENCY=4`、`PREFETCH=200`、`RECEIVE_TIMEOUT_MS=10`；RabbitMQ `order.create.queue` 实测 4 个 consumer，`prefetch_count=200`（DLQ consumer 为 250）；3k 后 31 个 channel 全部 `confirm=true`、`messages_unconfirmed/unacknowledged/uncommitted=0`，1 条 connection `send_pend=0`。手动 ack 由固定 `RabbitMqConfig.java:49` 设置；publisher confirm 由 `application.yml:25`（`correlated`）与 `RabbitConfirmConfig.java:41` 设置；源码未改。
- **4k/15s 空校准（PASS，覆盖 3k 档）**：`written_qps=3999.73`、`send_rate_ratio=0.9999`、`client_delay_p99_ms=2.8498`、`slot_to_http_resp_p99_ms=3.652`、`lane_utilization=0.0137`、`client_cpu_pct_max=32.8219`、`client_event_loop_p99_ms_max=1.831935`、`clock_drift_ms_max_abs=1.4171`、`controller_cpu_pct=0.2083`。既有 gate 只要求同 `config_fingerprint`、同 procs/lanes、同 clock basis、原始 QPC 可重放且 `calib.target_qps >= step rate`；`4000 >= 3000`，因此未改守卫、未另跑 3k 校准。`calib_verdict.json` `d4a64b71fb98d10450d1e4618e4bfd8a03c46950c036e625a62b6058f930e586`，`qpc.json` `5bc48b7e3a4e772ff19103b096ef8472b5e1ab6b8225f81493acfc45f54b9fc8`。
- **2k/5s 暖机（50M 段；仅作暖机事实）**：`verdict=INVALID_CLIENT_SATURATED`、`should_stop_ladder=true`，唯一 reason `client_delay_p99_ms=51.50 > 20.0`，原样保留、不写成 PASS。`planned/written/accepted/persisted=10,000/10,000/10,000/10,000`，`error_rate=0`、`uncertain=0`、`failed=0`；`inject_persisted_tps=1900.4`、`orders_at_inject_end=9502`、`drain_sec=0.549486`。`slot→HTTP` 的慢集中在 `0–2.5s` 冷启动首波（0–0.5s、0.5–1.0s、1.0–1.5s、1.5–2.0s、2.0–2.5s 桶 p99 分别约 `343.98/456.36/443.52/272.97/84.93ms`），之后恢复正常；每 worker 每秒写出边界 20 个，max `5.6484ms`、`0 >50/64ms`。固定 gate 的 `INVALID_CLIENT_SATURATED` 仅由发压冷启动延迟触发，且除该原因外无其他失败；按既有 A 轮同口径只保留为暖机事实。A 暖机同样只有 `client_delay_p99=24.01>20`；B 暖机更冷，故暖机延迟不作为 A/B 性能差。
- **暖机 after 双快照/全链绑定（3k 前置已通过）**：两次只读快照 start-to-start `12.006s`、end-to-start `6.002s`，DB/Redis/MQ/channels/connections/identity 逐字节一致；10,000 单全 `status=0`、16 桶库存合计 `990,000` 且逐桶 `库存+订单=62,500`、`pending=consume=0`；Redis `stock=990000/users=10000/refund=0`；六队列全 0；31 channel 全 `confirm=true`、未完成计数 0、connection `send_pend=0`；app 日志 38 行、`ERROR/Exception/WARN=0`。`binding.json` `6c20f5dc3a8903032a244f65bcf503241d414b2b497619601943782dc26354ee`，`pass=true`、`failed=[]`。3k 仅在这次绑定通过后、同实例不重启不复位执行。
- **3k/30s 固定判定（必须保留）**：命令为 `run-step --windows-qpc --rate 3000 --duration-sec 30 --procs 4 --lanes 512 --allow-warm-baseline --user-base-offset 60000000 --quiescence-wait-sec 5 --max-drain-wait-sec 60 --start-lead-ms 2500`。**verdict=`VALID_ABOVE_CANDIDATE_SLA`**、`should_stop_ladder=false`，唯一 reason `drain_sec=2.14 > 2.0`；`threshold_policy=candidate_experimental_criteria_not_owner_approved_sla`、`bottleneck_clue=UNATTRIBUTED_INSUFFICIENT_TELEMETRY`。这是候选阈值判定，不是 PASS，也不声称稳定容量。`step_verdict.json` `541e994c74d67b72cfa1caaa9b86f040a11de802dcd469120ebe0c8fa3172d4e`，`qpc.json` `bcc0d223f706cbff4fc3099149877f32d3275cc3bbdc78deb621bf8a446219b1`。
- **3k 接口实发/受理/落库与延迟**：`planned_slots=90,000`、`unissued_slots=0`、`written_total=90,000`、`written_in_window=89,996`、`written_qps=2999.87`；`accepted_total=90,000`、`accepted_in_window=89,996`、`accepted_qps=2999.87`；`persisted_orders=90,000`、`orders_at_inject_end=89,268`、`inject_persisted_tps=2975.6`、`inject_persisted_slope_tps=2995.11`、`inject_persist_to_accept_ratio=0.9919`。`error_rate=0`、`uncertain_count=0`、`failed_count=0`、`success=90000`，无 timeout 类别。`client_delay_p99_ms=3.752034`、`http_resp_p95/p99=4.6207/6.8974ms`、`slot_to_http_resp_p95/p99=4.893434/7.167367ms`、`max_in_flight=35/2048`、`lane_utilization=0.0171`、`client_cpu_pct_max=30.5543`、`client_event_loop_p99_ms_max=1.900543`。独立 0.5s 桶重算：61 个桶中 **0 个 p99>50ms**；最差桶 `6.0–6.5s` p99 `13.2496ms`、max `16.6095ms`；全窗 `due→write` p99 `3.752ms`、max `16.572ms`，`write→success` p99 `4.9278ms`、max `18.104ms`，`slot→HTTP` p99 `6.8974ms`、max `22.8957ms`，三者 `0` 个样本 `>50ms` 或 `>64ms`；每 worker 每秒写出边界 120 个，max `4.7808ms`、`0 >50/64ms`。
- **3k 排空拆解（DB 首次全齐 vs MQ 采样清空）**：窗口 `03:50:12.151–03:50:42.151 +08:00`；`timing.joined` 相对窗口结束 `+0.542s`。首个只读 drain 样本（start `+543ms`、end `+552ms`）已显示 `db_orders=100000`，所以**首次 DB 凑齐的采样上界是 +0.552s（<1s）**，不是 2.14s。随后 5 个采样（`+816…+1870ms`）中 `db_orders=100000`、`mq_ready=0`、`mq_unacked` 固定为 `333`；第 7 个采样 start `+2134ms`、end `+2138ms` 首次 `mq_unacked=0 && mq_messages=0`，`drain_sec=2.136532` 正是到该点的保守上界。`mq_unacked_max=333`、`mq_backlog_max=333`、`mq_backlog_slope_per_sec=12.68`、`accept_minus_persist_at_inject_end=728`、`accept_minus_persist_max=483`、`accept_minus_persist_slope_per_sec=4.85`；`post_drain_avg_tps=2800.55` 仅信息性。2.14s 主要落在 MQ 未确认消费尾部，不是 DB 落库；不据此推断批量确认策略或单一根因。`timing.json` `9d4d53818de6535cdf51aff163910d2416808c3767db1dc33aa700bfa6229671`，`drain_summary.json` `afc7cbaf07fb55c7ac928b6a2c1dad952bff3eea9b6d3173ec1f86dd4f2f2ded`。
- **3k 逐单/桶/Redis/六队列对账（独立只读，通过）**：100,000 单全部 `status=0`；暖机 10,000 单 tuple 全部保留；新增 90,000 单 UID 精确落在 `60,000,000 + p×1,000,000,000 + 0..22,499`（四 worker 各 22,500）；四个 `confirmed_p*.txt` 各 22,500，QPC success 集合与 confirmed 完全一致，confirmed ID 集合与新增 DB ID 双向一致、UID 映射一致；16 桶库存合计 `900,000`，逐桶 `库存+本桶订单=62,500`；`pending=0/consume=0`；Redis `stock=900000/users=100000/refund=0`，用户集合与 DB 一致；六队列全 0；31 channel 全 `confirm=true`、三项未完成计数 0、connection `send_pend=0`；app `RestartCount=0`、`StartedAt` 未变；日志 38 行、`ERROR/Exception/WARN=0`。`binding.json` `4e90a984c71845458a1e97f8a087bb5d4b33008ccc488c09afd65520064bfbb7`，`pass=true`、`failed=[]`。
- **3k 后双快照**：start-to-start `12.302s`、end-to-start `6.005s`，DB/Redis/MQ/channels/connections/identity 两次逐字节一致，且 DB/Redis/MQ 与 gate `after` 完全一致；归一化 DB `76dcd3eda123540fd2c5049c9ff1efd229013c3444186b0daa604ec1fa46fe2e`、Redis `89586badcd47d45c3ce18be59281a33b6011693b6a17a6cb36394ba45474dd59`、MQ `146e16ea564c1d51c8d7a34446e0af3557bc559c7908c95c72dc41adb466e6ba`、channels `46a70584bd839cb2e78bc039bfd2512a50b89c4be14440d814c6e4fcdfd073ad`。`after-db.tsv` `20ef675d043f14a8008395f57dd96c9d60be012a478f7ad39c75564721946b37`、`after-redis.tsv` `327f0aefe19f6f5c4a76f747c277ab713ff20908acd7587b6e604729616f24f5`、`after-mq.json` `1c6c8f73ec1f6b3879bd4cb6eb905134d74ee728634aaeef6923c67011d6b699`。
- **A/B 3k 对照（联合配置差值，仅本轮）**：

| 指标 | A 4/250/500 | B 4/100/200 | 说明 |
|---|---:|---:|---|
| 固定判定 | `VALID_ABOVE_CANDIDATE_SLA` | `VALID_ABOVE_CANDIDATE_SLA` | 两者唯一 reason 均为 `drain>2.0`；非 PASS |
| 实发/受理/落库 | 90,000 / 90,000 / 90,000 | 90,000 / 90,000 / 90,000 | 均为 0 error/uncertain/failed |
| 窗内实发/受理 | 89,996 / 89,992 | 89,996 / 89,996 | written QPS 均 2999.87；A accepted 2999.73、B 2999.87 |
| 发出延迟 P99 | 3.7926ms | 3.752034ms | 几乎相同 |
| HTTP 响应 P99 | 13.5754ms | 6.8974ms | B 更低 |
| slot→HTTP P99 | 13.925434ms | 7.167367ms | B 更低；B max 22.8957ms，A max 144.5256ms |
| 0.5s 桶 p99>50ms | 1 个（7.5–8.0s） | 0 个 | A 桶 n=1558，153/1558 >50ms；B 无 |
| 窗内落库 TPS / 斜率 | 2960.27 / 3000.23 | 2975.6 / 2995.11 | B 窗内略高，斜率略低 |
| `orders_at_inject_end` | 88,808 | 89,268 | B 窗内多落库 460 |
| 排空 `drain_sec` | 6.661769 | 2.136532 | B 更短；仍是候选阈值上界 |
| DB 首次采样全齐 | +0.557–0.564s | +0.543–0.552s | 两者均 <1s；是采样上界 |
| MQ 首次采样清空 | +6.657–6.662s | +2.134–2.138s | 与 DB 分开；B 更早 |
| MQ unacked max | 898 | 333 | B 更低 |
| accept−persist at inject end | 1,184 | 728 | B 更低 |
| SQL/order | 0.227 | 0.418 | B 每单 SQL 更多 |
| transactions/order | 0.0133 | 0.0232 | B 每单事务更多 |
| client max in-flight / lane util | 162/2048 / 0.0791 | 35/2048 / 0.0171 | B 明显更低 |
| 全链对账/双快照 | pass | pass | 90,000 新单精确；100,000 总单全 status 0 |
| 锁等待（累计 before→after） | 未采 | 106→786（Δ680） | B 为只读累计，含背景；非窗内因果 |

- **DB/锁/CPU/GC/批次可得性**：B 的 `db_efficiency` 为 `questions_delta=37,577`、`transactions_delta=2,085`、`sql_per_order=0.418`、`transactions_per_order=0.0232`（A 为 `20,414/1,196/0.227/0.0133`）；B 每单 SQL/事务约 A 的 1.84×/1.74×，与更小批次方向一致，但不能据此证明实际批次大小。锁等待为只读 `SHOW GLOBAL STATUS` 累计值：B 前 `Innodb_row_lock_waits=106`、后 `786`（Δ680），`Innodb_row_lock_time` 前 `3,778ms`、后 `24,950ms`（Δ21,172ms），全局 avg `31ms`、max `100ms`；该累计值包含窗口外/后台访问，不能当作 3k 窗内因果。CPU：宿主采样 `1–2%`，B client `cpu_pct_max=30.5543`、event loop p99 `1.900543ms`；B 容器 `docker stats` 单次采样出现 RabbitMQ `224.35%`、旧 v3 `421.18%`、旧 v2 `430.90%` 的异常值，但独立 `rabbitmqctl eval 'erlang:statistics(runtime).'` 10s 区间各为 `0–0.02%`、宿主 CPU `0–2%`，故不把单点 `docker stats` 当作持续争用证据。GC：固定 app 镜像无 `jcmd/jstat/jps/jinfo/jstack/jmap`、无 GC 日志/文件/挂载，**GC 暂停计数未采**；未安装工具、未开窗内跟踪、未增加负载。实际 per-batch 分布**未采**；未用事务数伪造批次。
- **限制与不可比点**：A/B 是不同 project、不同网络/卷、不同 `config_fingerprint` 的顺序单轮；A 栈、旧 190k/旧 2k 栈和 Fin 在 B 运行期间仍在运行（未停、未动），机器背景不完全相同；B 暖机 `client_delay_p99=51.50ms` 比 A 的 `24.01ms` 更冷，暖机不作为性能判定；3k 是单轮，无重复、无置信区间、无同时性对照。B 的 `drain_sec` 仍 `>2.0`，所以只能写 `VALID_ABOVE_CANDIDATE_SLA`，不能写成 PASS 或“满足 SLA”。B 的尾延迟/排空改善与 DB 事务数上升是同一联合配置下的同时观察，不能拆成 batch 或 prefetch 的单独收益；C（4/1/500）未授权、未运行。实际批次、GC、窗内宿主全程 CPU/锁等待均未采或仅为累计/采样值；MQ drain 采样约 260ms 轮询、management 统计约 5s 粒度，`drain_sec` 与首次 DB/MQ 时间均为保守上界。
- **边界/当前状态**：B 3k 固定判定 `VALID_ABOVE_CANDIDATE_SLA`、`should_stop_ladder=false`，只由 `drain_sec=2.14>2.0` 触发；不据此升 4k、不跑 5k/6k、不把 B 写成 PASS。未改业务、脚本、阈值、权限；未复位、未重启、未删数据；旧栈、Fin、其他容器/进程均未动；B 栈和全部原始证据保留供只读复核。
- **证据哈希（本地；未上传原始日志/订单 ID/凭据）**：固定材料 `business=a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`、`app.jar=347c2082a35796c3d3ad7fecc10eea768c523b31fccd0b3052d37edf185d0fb9`、`init.sql=df431ae3fa47c9d09caf4f129707be69696fe1d3712858e84c8f7483639c343c`、`gate=0ec9ecb47d52c245d4e1ddb9fd66d162365c237b2edfc619718c26eaaaa29970`、`qpc=c67dcf9845899491b80fb98f5c2c43c6479cc9a7da1113bc3c580b1565ddb3f9`、`client=978e13bcf61212926e3e0bcb25b41cc9f93540661ea9305250f9ef091482dd40`、`null=f913544c0cf3f870da50c57577fd275888798247f533adbd0c4899e4c2b8c8e4`；B `manifest.json=e317ec9f66c6f3e095832d0fd01eae7fc1fc5c9e2b5e796047cb67a7255a4d93`、`compose.json=9f789c9fe73151170e25f19776906dd1b2034179ee868e5ce7134faf8a1a26e3`、`schema.sql=50499fc40991bcdf65a41ad1694753613323614757e467ad27233a7f2c0f4945`；B `calib_verdict=d4a64b71fb98d10450d1e4618e4bfd8a03c46950c036e625a62b6058f930e586`、`calib_qpc=5bc48b7e3a4e772ff19103b096ef8472b5e1ab6b8225f81493acfc45f54b9fc8`；B 暖机 `step_verdict=06f878d4321c36a2e411c58672769eebfedf77edd369d7a22d972685d82c9b2f`、`qpc=3e0d866229a87d69a702d7379a630788f8a34f711ecfc8508608ddf2074beeb8`、`binding=6c20f5dc3a8903032a244f65bcf503241d414b2b497619601943782dc26354ee`；B 3k `step_verdict=541e994c74d67b72cfa1caaa9b86f040a11de802dcd469120ebe0c8fa3172d4e`、`qpc=bcc0d223f706cbff4fc3099149877f32d3275cc3bbdc78deb621bf8a446219b1`、`after-db=20ef675d043f14a8008395f57dd96c9d60be012a478f7ad39c75564721946b37`、`after-redis=327f0aefe19f6f5c4a76f747c277ab713ff20908acd7587b6e604729616f24f5`、`after-mq=1c6c8f73ec1f6b3879bd4cb6eb905134d74ee728634aaeef6923c67011d6b699`、`timing=9d4d53818de6535cdf51aff163910d2416808c3767db1dc33aa700bfa6229671`、`binding=4e90a984c71845458a1e97f8a087bb5d4b33008ccc488c09afd65520064bfbb7`；B 时序 `8a38b1b3b1f98b5d8aa997bdbff93a5b742c67ef5f730e9fb85da4d222be8c50`、`drain_summary=afc7cbaf07fb55c7ac928b6a2c1dad952bff3eea9b6d3173ec1f86dd4f2f2ded`；本地 `evidence_hashes.json` `b39152b59838728b34f8a8975438270d63f49e121b30177a62ddd78c172e6e37`（72 项）。

- **固定链接**：[B 臂 3k 段（提交 0de5c023）](https://github.com/xiaolebao516/voucher-engine/blob/0de5c02305dd16be2d500dbd3f4061ae72155221/RESULT-FEED.md#L579-L621)

---

## C 臂：4 consumers / batch 1 / prefetch 500，500/30s 首档停线（2026-12-13 04:06 +08:00）

- **授权与范围**：按乐宝 C 臂授权与 Neon 定案，只跑普通合成 C（`4/1/500`），相对 A（`4/250/500`）仅 batch `250→1`；固定业务 `a3f5c490…`、JAR `347c2082…`、同一 warm baseline v2 gate/Windows QPC/客户端、MySQL 双 1/`REPEATABLE-READ`、Redis AOF/noeviction、publisher confirm/手动 ack、限流关、receiveTimeout `10ms`、4×512；未改业务、gate、阈值、脚本或系统权限；未跑 E0/4k/5k/6k/故障，未混跑；未停/改旧栈、Fin 或其他进程，未复位/删除旧数据。参考 Neon [Issue #4 comment 7658592721](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7658592721) 与 GPT [Issue #4 comment 7658537582](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7658537582)。C 只表示同 P0 代码下批大小/聚合与批 ACK 的条件效应，不等同旧版逐单消费者。
- **新隔离栈**：`ve-cap-openloop-c-b1p500-20261213-01`，新 `config_fingerprint=220b09f0410a52fc808d60d48cd2221572845989d50aa902a3097696c1cc3481`（A 为 `e69ad4ff…`）；`manifest.json` 与 A 的差异仅为 arm 与 `batch_size 250→1`，`compose.json` 差异仅为 project 与 batch，schema 仅为合成 marker 与随机只读 audit 密码。app `StartedAt=2026-12-12T20:01:07.232106394Z`、`RestartCount=0`、`OOMKilled=false`、镜像 `d5ba8a33…`；MySQL/Redis/RabbitMQ/app 镜像 ID 与 manifest 固定值一致；仅内部网络 `ve-cap-openloop-c-b1p500-20261213-01_isolated`（`internal=true`），四容器无宿主发布端口、单 app。预检宿主 CPU `0–3%`、Docker VM `MemAvailable=8,567,620kB`；宿主 `FreePhysicalMemory=1,711,956kB` 偏低，按 VM 余量判断可运行；运行至结束无 OOM/重启或资源不足停止（新栈约 1.6GB 为预检估计，未作为实测内存）。Fin 仅 `finservice-mysql84` healthy，无 Fin 负载；旧栈无 loadgen/calib/null/stream/warmup 容器。
- **同口径与生效配置**：MySQL `8.0.46`、`innodb_flush_log_at_trx_commit=1`、`sync_binlog=1`、`REPEATABLE-READ`、`+08:00`；Redis `appendonly=yes`、`maxmemory=268435456`、`noeviction`、初始 stock `1,000,000`；16 桶 × 62,500；`SECKILL_RATE_LIMIT_ENABLED=false`；publisher confirm `correlated`、手动 ack；4×512；暖机 `user_base_offset=50,000,000`、正式 `60,000,000`。app 环境实测 `BATCH_SIZE=1`、`CONCURRENCY=4`、`PREFETCH=500`、`RECEIVE_TIMEOUT_MS=10`；RabbitMQ `order.create.queue` 实测 4 个 consumer、每个 `prefetch_count=500`、`ack_required=true`（DLQ consumer 为 250）；固定源码 `factory.setPrefetchCount(Math.max(prefetch,batchSize))` 使 C 生效 prefetch 为 500。实际 per-batch 分布**未测**（app 无 batch-size histogram，不以事务数反推批次）。
- **4k/15s 空校准（PASS，覆盖 500 档）**：`written_qps=3999.73`、`send_rate_ratio=0.9999`、`client_delay_p99_ms=3.6283`、`slot_to_http_resp_p99_ms=4.981`、`lane_utilization=0.0186`、`client_cpu_pct_max=34.777`、`client_event_loop_p99_ms_max=1.829887`、`clock_drift_ms_max_abs=1.5508`、`controller_cpu_pct=0.0`；`calib_verdict.json=69931681280f7188ef40afeae7f12ce41303a0f91785f8d728c95bda571dcd07`，`qpc.json=0a9800e56bff48e12d545cfa569c4caa6cf8769cd6de49e3472db71eef68fdda`。既有 gate 只要求同 fingerprint/procs/lanes/clock basis、原始 QPC 可重放且 `calib.target_qps >= step rate`，`4000 >= 500`，未改守卫、未另跑 500 校准。
- **500/5s 暖机（50M 段；仅作暖机事实）**：`verdict=VALID_ABOVE_CANDIDATE_SLA`、`should_stop_ladder=false`，reasons 为 `inject_persisted_tps/accepted_qps=0.3056 < 0.95`、`accept_minus_persist_slope_per_sec=341.8 > 50`、`drain_sec=12.44 > 2.0`、`slot_to_http_resp_p99_ms=97.45 > 50`；原样保留，不写成 PASS。`planned/written/accepted/persisted=2,500/2,500/2,500/2,500`，`orders_at_inject_end=764`、`inject_persisted_tps=152.8`、`inject_persisted_slope_tps=158.5`、窗内逐秒 `115.01–172.29/s`、`error_rate=0/uncertain=0/failed=0`。`slot→HTTP` 的慢集中在发压冷启动首波：0–0.5s 桶 n=248、p99 `149.09ms`、max `155.51ms`，全窗 `61/2,500 >50ms`、`43/2,500 >64ms`；0.5s 之后无 `p99>50ms` 桶；每 worker 每秒写出边界 20 个，max `5.12ms`、`0 >50/64ms`。`mq_ready_max=0/unacked_max=0` 与 5s management 统计粒度一致（`accept−persist at inject end=1,736`），作为采样限制保留，不作为空队列证明。暖机 gate `reconciliation` 四项均 true；2,500 单全 `status=0`、16 桶库存合计 `997,500` 且逐桶守恒、Redis `stock=997500/refund=0/用户集合与 DB 一致`、六队列全 0；`step_verdict.json=5c4bddfbce3007079a4e39fa0199428b10585506ea6161b649c43a4d62eb8eed`、`qpc.json=fd941f632c552b0b55419bf846aec627f2c856ec63f42009e3706bfa6818937f`、`after-db.tsv=e03e83f4ac37f6e9684e5d1440403b20941594b435041cdf9dd383000faa8c5f`、`after-redis.tsv=70d6656117dc2b7e8fb63406f2bb9889d93ef1c84bda72d6be3482314161f7fb`、`after-mq.json=1c6c8f73ec1f6b3879bd4cb6eb905134d74ee728634aaeef6923c67011d6b699`、`timing.json=fc7d9d534d8e272d39293522481816e639088b0803dad21dd3d953607866116e`。
- **500/30s 固定判定（必须保留）**：同实例、不重启、不复位，quiescence 5s、warm baseline 2,500 单、`--max-drain-wait-sec 60`、`--start-lead-ms 2500`（均为 gate 默认值，与 A/B 显式参数一致）。**verdict=`SATURATED`**、`should_stop_ladder=true`，唯一 reason `drain_sec=46.38 > 30.0`；`threshold_policy=candidate_experimental_criteria_not_owner_approved_sla`、`bottleneck_clue=MQ_CONSUMER_OR_DB_DRAIN_CLUE`。这是首档停线，不是 PASS；按“首次停线停”未跑 1k/2k。`step_verdict.json=91baf041f3b8c5f69f556805c3f9192a1b7aef6fd3b3c96e70e3eee7be0cfb92`、`qpc.json=841948658e9a58c3feb406c7908fe0940144fb82ef42d868fd3bb0e1cca12a74`。
- **500/30s 实发/受理/落库与延迟**：窗口 `04:05:22.688–04:05:52.688 +08:00`；`planned_slots=15,000`、`unissued_slots=0`、`written_total=15,000`、`written_in_window=15,000`、`written_qps=500.0`；`accepted_total=15,000`、`accepted_in_window=15,000`、`accepted_qps=500.0`；`persisted_orders=15,000`、`orders_at_inject_end=4,992`、`inject_persisted_tps=166.4`、`inject_persisted_slope_tps=166.97`、`inject_persist_to_accept_ratio=0.3328`。`error_rate=0`、`uncertain_count=0`、`failed_count=0`、`success=15000`，无 timeout 类别。`client_delay_p99_ms=3.1311`、`http_resp_p95/p99=3.5188/4.8567ms`、`slot_to_http_resp_p95/p99=3.8676/5.2287ms`、`max_in_flight=5/2048`、`lane_utilization=0.0024`、`client_cpu_pct_max=9.8108`、`client_event_loop_p99_ms_max=1.832959`。独立 QPC 重算：60 个 0.5s 桶 **0 个 p99>50ms**；全窗 `due→write` p99 `3.1311ms`、max `9.4442ms`，`write→success` p99 `2.2959ms`、max `9.1554ms`，`slot→HTTP` p99 `4.8569ms`、max `11.3324ms`，三者 `0` 个 `>50ms/64ms`；每 worker 每秒写出边界 120 个，max `4.17ms`、`0 >50/64ms`。
- **500/30s 排空拆解（DB 首齐 vs MQ 采样分开）**：`drain_sec=46.382293`；`orders_at_inject_end=4,992`，`accept_minus_persist_at_inject_end=10,008`。以窗口起点为 0，首次只读样本显示新增 15,000 单全齐在 `t=69.918s`（窗口结束后 `+39.918s`，采样上界）；MQ 首次 `unacked=0 && messages=0` 在 `t=76.376s`（`+46.376s`）；`drain_sec` 到 `t=76.383s` 为保守上界。排空区间吞吐：`t=30–60s` 约 `252.83/s`，`t=60s–结束` 约 `147.41/s`，整段约 `215.77/s`；均低于 500/s 到达。`mq_ready_max=5,342`、`mq_unacked_max=2,000`、`mq_backlog_max=7,342`、`mq_backlog_slope_per_sec=274.62`（gate 窗内采样）；drain 采样峰值 `ready=7,233`、`messages=9,233` 出现在 `t=38.09s`，management 统计约 5s 粒度，仅作近似；窗内 `unacked` 钉在 `2,000=4×500`。`timing.json=05c3d09a7d4568490fb594a7e08b427e8d27e53ef52f9ba6a31184bc36adeada`、`drain_timeline.json=3e467bd3b19e65f186bc58426d35fd97c206545445a08b3d49baf01060de73d9`。
- **500/30s 逐单/桶/Redis/六队列对账（独立只读，PASS）**：17,500 单全部 `status=0`；暖机 2,500 单 tuple 全部保留；新增 15,000 单 UID 精确落在 `60,000,000 + p×1,000,000,000 + 0..3,749`（四 worker 各 3,750）；四个 `confirmed_p*.txt` 各 3,750，QPC success 集合与 confirmed 完全一致，confirmed ID 集合与新增 DB ID 双向一致、UID 映射一致；16 桶库存合计 `982,500`，逐桶 `库存+本桶订单=62,500`；`pending=0/consume=0`；Redis `stock=982500/users=17500/refund=0`，用户集合与 DB 一致；六队列全 0；31 channel 全 `confirm=true`、三项未完成计数 0、connection `send_pend=0`；app `RestartCount=0`、`StartedAt` 未变；日志 38 行、`ERROR/Exception/WARN=0`。两次 postcheck 快照 start-to-start `12.046s`、end-to-start `6.002s`，DB/Redis/MQ/channels/connections/identity 逐字节一致，且 DB/Redis/MQ 与 gate after 完全一致；`binding.json=7912fcb493682ebeff0cae8445b27918daf8b028f538f66d6b1d88120032fda0`、`pass=true`、`failed=[]`；`after-db.tsv=8a54aa575cca895af30ecc0b6a1e52aaa8b67f3c13ad1b05be4f2203a81b9772`、`after-redis.tsv=4ccf4049dbe093163ba59f0bba932c763fee987dcc23d0ea4c2d9eb207007102`、`after-mq.json=1c6c8f73ec1f6b3879bd4cb6eb905134d74ee728634aaeef6923c67011d6b699`、`environment.json=39776fa0c7c901d04a74b4160e61a06d68314cd72540e88a491e6347caf0bba5`。
- **DB 效率/锁/CPU/GC/批次**：`db_efficiency`: `questions_delta=120,248`、`transactions_delta=30,248`、`sql_per_order=8.017`、`transactions_per_order=2.0165`（A 3k 为 `0.227/0.0133`，B 3k 为 `0.418/0.0232`；不同档位，仅每单口径方向参考，不作跨负载倍数结论）。锁等待未在正式档前取快照；C 会话累计（MySQL 启动至结束后只读查询，覆盖暖机+正式 17,500 单）`Innodb_row_lock_waits=2,123`、`Innodb_row_lock_time=9,128ms`、avg `4ms`、max `62ms`、current `0`，`Threads_running=2`；**无正式档前/后 delta，不能当作窗内因果或排除瞬时锁竞争**。app/RabbitMQ 窗内 CPU、GC 暂停计数**未采**；固定 app 镜像无 `jcmd/jstat/jps/jinfo/jstack/jmap`，未安装工具、未开跟踪、未加负载。实际批次分布**未采**；`consumers-after.tsv=65ee4d747d06a6dad51449fe2a8a4501451f873aefacf6708e0040dab27b7bb4`、`lock-session-cumulative.tsv=aa88cfe39aae36a06bbe2eb2e4b6d6fabd8e7c840b6a2f4a60c10613fed5c6e9`。
- **同档 A 对照的缺口**：本地现有 A/B 只有 2k/3k/4k 档，**没有 A（4/250/500）500 QPS/30s 同档数据**；按授权未偷偷补跑 A。若需精确同负载对照，补跑范围为：A `4/250/500`、500 QPS/30s、同 2,500 单暖机（50M 段）、同 `a3f5c490`/JAR/gate/QPC/client、同 4×512/双快照/逐单对账，单轮即可；不得用 A@3k 与 C@500 的吞吐倍数替代。A@3k/B@3k 的既有数据只在每单 SQL/事务口径作机制方向参考，并需披露其负载与暖机历史不同（A@2k 的暖机历史也与本轮不同；本轮未到 2k，未使用 A@2k 对照）。
- **本机证据支持的本地原因与反证（不定无证根因）**：支持的线索：① 消费侧每单 `8.017 SQL / 2.0165 事务`，且 `unacked` 在正式窗内钉在 `2,000=4×500` 上限，说明 4 个 consumer 持续满载、不是 prefetch 饥饿；② 到达 500/s 时窗内仅落 `4,992` 单（`166.4/s`），排空主段约 `252.83/s`、尾段 `147.41/s`，始终低于 500/s，积压到窗末 `10,008` 单；③ 客户端/接口侧未饱和：`slot→HTTP` P99 `5.23ms`、`max_in_flight=5/2048`、client CPU `9.81%`、`error_rate=0`，全部 15,000 单已受理并 publisher-confirm；④ MySQL `Threads_running=2`、累计锁等待 avg `4ms/max 62ms`、当前 0，未显示持续锁瓶颈，但缺窗内锁 delta。反证/不能证明：暖机后正式档仍在窗内只有约 `167/s`、排空期回升到约 `253/s`，说明不是单纯发压冷启动；但没有同档 A、没有实际 batch 直方图、没有窗内 app/RabbitMQ CPU 与 GC、没有窗内锁 delta，不能把原因唯一归为 batch=1，也不能排除 ack 路径、事务提交、连接/线程池或短暂锁竞争；不声称单一根因。
- **限制与不可比点**：C 是单轮、单档、新 project/网络/卷、新 fingerprint；与 A/B 不是同时性对照；暖机/正式均为一次，无重复与置信区间；暖机 postcheck 在正式档之后运行，其“当前态”绝对计数已含正式 15,000 单（暖机自身对账以 gate `reconciliation` 与正式 postcheck 的 `baseline_orders_preserved=true` 为准）；MQ management 统计约 5s 粒度，`mq_ready/unacked` 与 drain 峰值为近似采样，`drain_sec`、DB 首齐/MQ 清空均为保守上界；实际批次、GC、窗内 app/RabbitMQ CPU、正式档前后锁 delta 未采。C 只到 500 QPS 档，不能外推到 1k/2k 或稳定容量。
- **边界/当前状态**：C 500/30s 固定判定 `SATURATED`、`should_stop_ladder=true`，按首次停线停，不跑 1k/2k，不追更高；未改业务、脚本、阈值、权限；未复位、未重启、未删数据；旧栈、Fin、其他容器/进程均未动；C 栈和全部原始证据保留 17,500 单供只读复核。
- **证据哈希（本地；未上传原始日志/订单 ID/凭据）**：固定材料 `business=a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`、`app.jar=347c2082a35796c3d3ad7fecc10eea768c523b31fccd0b3052d37edf185d0fb9`、`init.sql=df431ae3fa47c9d09caf4f129707be69696fe1d3712858e84c8f7483639c343c`、`gate=0ec9ecb47d52c245d4e1ddb9fd66d162365c237b2edfc619718c26eaaaa29970`、`qpc=c67dcf9845899491b80fb98f5c2c43c6479cc9a7da1113bc3c580b1565ddb3f9`、`client=978e13bcf61212926e3e0bcb25b41cc9f93540661ea9305250f9ef091482dd40`、`null=f913544c0cf3f870da50c57577fd275888798247f533adbd0c4899e4c2b8c8e4`；C `manifest=108ababc1efd1a2e90b8286c87279ffc65383337d3020b11834c181f0b135700`、`compose=cd2374f64e96884acbcc20db4dfc972e00b6a57c727812442fcde153effc2f3f`、`schema=cbf6cc418766ad450b0bc83954b1c6a098dc8495da7066996f51a36ac335a556`；`calib_verdict=69931681280f7188ef40afeae7f12ce41303a0f91785f8d728c95bda571dcd07`、`calib_qpc=0a9800e56bff48e12d545cfa569c4caa6cf8769cd6de49e3472db71eef68fdda`；暖机 `step_verdict=5c4bddfbce3007079a4e39fa0199428b10585506ea6161b649c43a4d62eb8eed`、`qpc=fd941f632c552b0b55419bf846aec627f2c856ec63f42009e3706bfa6818937f`、`after-db=e03e83f4ac37f6e9684e5d1440403b20941594b435041cdf9dd383000faa8c5f`、`after-redis=70d6656117dc2b7e8fb63406f2bb9889d93ef1c84bda72d6be3482314161f7fb`、`after-mq=1c6c8f73ec1f6b3879bd4cb6eb905134d74ee728634aaeef6923c67011d6b699`、`timing=fc7d9d534d8e272d39293522481816e639088b0803dad21dd3d953607866116e`；正式 `step_verdict=91baf041f3b8c5f69f556805c3f9192a1b7aef6fd3b3c96e70e3eee7be0cfb92`、`qpc=841948658e9a58c3feb406c7908fe0940144fb82ef42d868fd3bb0e1cca12a74`、`after-db=8a54aa575cca895af30ecc0b6a1e52aaa8b67f3c13ad1b05be4f2203a81b9772`、`after-redis=4ccf4049dbe093163ba59f0bba932c763fee987dcc23d0ea4c2d9eb207007102`、`after-mq=1c6c8f73ec1f6b3879bd4cb6eb905134d74ee728634aaeef6923c67011d6b699`、`timing=05c3d09a7d4568490fb594a7e08b427e8d27e53ef52f9ba6a31184bc36adeada`、`environment=39776fa0c7c901d04a74b4160e61a06d68314cd72540e88a491e6347caf0bba5`、`binding=7912fcb493682ebeff0cae8445b27918daf8b028f538f66d6b1d88120032fda0`、`timing_analysis=64807790c61eb0295d60e1d61b6713678485f4e71159d077768c8ffa73c8f9eb`、`drain_timeline=3e467bd3b19e65f186bc58426d35fd97c206545445a08b3d49baf01060de73d9`、`consumers_after=65ee4d747d06a6dad51449fe2a8a4501451f873aefacf6708e0040dab27b7bb4`、`lock_cumulative=aa88cfe39aae36a06bbe2eb2e4b6d6fabd8e7c840b6a2f4a60c10613fed5c6e9`。

- **固定链接**：[C 臂 500/30s 段（提交 c5b6c548）](https://github.com/xiaolebao516/voucher-engine/blob/c5b6c548b9304b7120e56a1132a2c3d4b9b302eb/RESULT-FEED.md#L627-L643)
- GPT E0 legacy 01bbc12b focused review: [signed Issue #4](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7659362060) | [fixed patch](https://github.com/xiaolebao516/voucher-engine/blob/01bbc12ba39d9c43ad2dfa8f63b326f6cc03f911/bench/e0_legacy_reconcile.patch). Legacy semantics direction accepted; offline preparation eligible, formal E0 pending fixed business/profile binding and exact log/outbox identity plus strict delay-queue count evidence. Preserve P0 gates; matched window metrics comparable, version-specific drain upper bounds separate. A@500 unaffected. Static review only, no live action.

---

## A 臂：4 consumers / batch 250 / prefetch 500，500/30s 同档配对（2026-12-13 04:36 +08:00）

- **授权与范围**：按乐宝安排与 Neon 明确授权（[Issue #4 comment 7659206359](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7659206359)），在 C 臂 `4/1/500` 已完成并停梯后，只补一轮同档 A（`4/250/500`），不升档、不重跑 C。相对 C 仅 batch `1→250`；固定业务 `a3f5c490…`、JAR `347c2082…`、同一 warm baseline v2 gate/Windows QPC/客户端、MySQL 双 1/`REPEATABLE-READ`、Redis AOF/noeviction、publisher confirm/手动 ack、限流关、receiveTimeout `10ms`、4×512；未改业务、gate、阈值、脚本或系统权限；未跑 E0/4k/5k/6k/故障，未混跑；未停/改旧 B/C 栈、Fin 或其他进程，未复位/删除旧数据。A 只表示同 P0 代码下批大小/聚合与批 ACK 的条件效应。
- **新隔离栈**：`ve-cap-openloop-a500-b250p500-20261213-01`，新 `config_fingerprint=e69ad4fff11be006caf78b993c839a220886dae79e5cdbe20623b8fab688825c`（C 为 `220b09f0…`）；`manifest.json` 与既有 A v3 的差异仅为 project 名，`compose.json` 差异仅为 project，`schema.sql` 差异仅为合成 marker 与随机只读 audit 密码。app `StartedAt=2026-12-12T20:34:15.897657242Z`、`RestartCount=0`、`OOMKilled=false`、镜像 `d5ba8a33…`；MySQL/Redis/RabbitMQ/app 镜像 ID 与 manifest 固定值一致；仅内部网络 `ve-cap-openloop-a500-b250p500-20261213-01_isolated`（`internal=true`），四容器无宿主发布端口、单 app。预检宿主 CPU `1.7–8.3%`、Docker VM `MemAvailable=7,009,156kB`、SwapFree `8,388,608kB`；宿主 `FreePhysicalMemory=1.84GB` 偏低，但 pagefile 已分配 `60.6GB`、当前 `6.4GB`、峰值 `32.4GB`，可用虚拟内存 `28.5GB`，按 VM 余量与分页稳定性判断可运行；未把 docker/cgroup 瞬时 CPU 百分比当作争用证据。Fin 仅 `finservice-mysql84` healthy，CPU `1.57%` 单核、5s 网络增量 0；旧栈 MySQL 10s `Questions` 增量 34–35、六队列全 0、RabbitMQ `erlang:statistics(runtime)` 10s 仅 `0.19–0.39%` 单核；运行至结束无 OOM/重启或资源不足停止。
- **同口径与生效配置**：MySQL `8.0.46`、`innodb_flush_log_at_trx_commit=1`、`sync_binlog=1`、`REPEATABLE-READ`、`+08:00`；Redis `appendonly=yes`、`maxmemory=268435456`、`noeviction`、初始 stock `1,000,000`；16 桶 × 62,500；`SECKILL_RATE_LIMIT_ENABLED=false`；publisher confirm `correlated`、手动 ack；4×512；暖机 `user_base_offset=50,000,000`、正式 `60,000,000`。运行后实测 app 环境仍为 `BATCH_SIZE=250`、`CONCURRENCY=4`、`PREFETCH=500`、`RECEIVE_TIMEOUT_MS=10`；RabbitMQ `order.create.queue` 为 4 个 consumer、每个 `prefetch_count=500`、`ack_required=true`（DLQ consumer 为 250）；固定源码 `factory.setPrefetchCount(Math.max(prefetch,batchSize))` 使 A 生效 prefetch 为 `max(500,250)=500`。实际 per-batch 分布**未测**（app 无 batch-size histogram，不以事务数反推批次）。
- **4k/15s 空校准（PASS，覆盖 500 档）**：`written_qps=3999.73`、`send_rate_ratio=0.9999`、`client_delay_p99_ms=4.196`、`slot_to_http_resp_p99_ms=5.1579`、`lane_utilization=0.0156`、`client_cpu_pct_max=37.6807`、`client_event_loop_p99_ms_max=1.865727`、`clock_drift_ms_max_abs=1.5396`、`controller_cpu_pct=0.3125`；`calib_verdict.json=94023e4ace293a64b47aac327050618a950d985710b73f0af965cf3f29d2092c`，`qpc.json=04d48b58a0e70d8aa95fb65aa6baefb4a87a71927031f0541a0c42f6907648c3`。既有 gate 只要求同 fingerprint/procs/lanes/clock basis、原始 QPC 可重放且 `calib.target_qps >= step rate`，`4000 >= 500`，未改守卫、未另跑 500 校准。
- **500/5s 暖机（50M 段；仅作暖机事实）**：`verdict=VALID_ABOVE_CANDIDATE_SLA`、`should_stop_ladder=false`，唯一 reason `slot_to_http_resp_p99_ms=138.54 > 50.0`；原样保留，不写成 PASS。`planned/written/accepted/persisted=2,500/2,500/2,500/2,500`，`orders_at_inject_end=2,401`、`inject_persisted_tps=480.2`、`inject_persisted_slope_tps=489.91`、`inject_persist_to_accept_ratio=0.9604`、`error_rate=0/uncertain=0/failed=0`。慢集中在发压冷启动首波：0–0.5s 桶 p99 `182.37ms`、max `197.43ms`，全窗 `105/2,500 >50ms`、`93/2,500 >64ms`；0.5s 之后无 `p99>50ms` 桶；逐 worker 每秒写出边界 max `8.9225ms`、`0 >50/64ms`。`client_delay_p99_ms=5.2835`、`slot_to_http_resp_p95/p99=19.0678/138.5356ms`、`max_in_flight=84/2048`、`client_cpu_pct_max=14.7406`、`client_event_loop_p99_ms_max=1.961983`。`drain_sec=0.590547`、`verify_wait_sec=5.82269`、`mq_ready_max=0/unacked_max=0/backlog_max=0`、`accept_minus_persist_at_inject_end=99`（5s management 统计粒度，仅作采样事实）；`db_efficiency`: `questions_delta=5,196`、`transactions_delta=372`、`sql_per_order=2.078`、`transactions_per_order=0.1488`。暖机 gate `reconciliation` 四项均 true；2,500 单全 `status=0`、16 桶库存合计 `997,500` 且逐桶守恒、Redis `stock=997500/refund=0/用户集合与 DB 一致`、六队列全 0；`step_verdict.json=c4cb5a93cca382232b3fffd3867462ac820c4c410cb1351c8afd6d28d598ea0c`、`qpc.json=2714b284912c9a91c0179ed924570fd9fdc642f416e2b6de65fac60cea4d8062`、`after-db.tsv=843ade21b48e9b2e8c79b1158e3355b17959231655be1e32d727d74ba7b8ac74`、`after-redis.tsv=bca28525971e360635a77794058dcc0e0896dd30f8f20dd5f2866effb3228c7a`、`after-mq.json=1c6c8f73ec1f6b3879bd4cb6eb905134d74ee728634aaeef6923c67011d6b699`、`timing.json=de92d925448e7cd33e0e44de6364d713ac6ad7315a2442961174e308d96f4b36`、`binding.json=6dedd36ae509540f7101350b8e83f16bf110ce2e671fd9f16bb8b47311e46c38`、`timing_analysis.json=d65d804369cb292f4bdd7f996c90d6444e7917955058a0c2c2de25e827f82814`。
- **500/30s 固定判定（必须保留）**：同实例、不重启、不复位，quiescence 5s、warm baseline 2,500 单、`--max-drain-wait-sec 60`、`--start-lead-ms 2500`（均为 gate 默认值，与 C 显式参数一致）。**verdict=`VALID_ABOVE_CANDIDATE_SLA`**、`should_stop_ladder=false`，唯一 reason `drain_sec=5.48 > 2.0`；`threshold_policy=candidate_experimental_criteria_not_owner_approved_sla`、`bottleneck_clue=UNATTRIBUTED_INSUFFICIENT_TELEMETRY`。这不是 PASS：2s 安全排空线未被 gate 证明满足；按授权不升档。`step_verdict.json=4abd6b5843aa4682b0d9a779e112f0422e20b06d9ba4e86fe94b744479c1b85d`、`qpc.json=b7157f1471135fb4bb49bf6a030c4484881249938d239bc8c938e478ec2a14cf`。
- **500/30s 实发/受理/落库与延迟**：窗口 `04:36:33.817–04:37:03.817 +08:00`；`planned_slots=15,000`、`unissued_slots=0`、`written_total=15,000`、`written_in_window=15,000`、`written_qps=500.0`；`accepted_total=15,000`、`accepted_in_window=15,000`、`accepted_qps=500.0`；`persisted_orders=15,000`、`orders_at_inject_end=14,879`、`inject_persisted_tps=495.97`、`inject_persisted_slope_tps=499.35`、`inject_persist_to_accept_ratio=0.9919`。`error_rate=0`、`uncertain_count=0`、`failed_count=0`、`success=15000`，无 timeout 类别。`client_delay_p99_ms=3.3375`、`http_resp_p95/p99=3.9205/5.2143ms`、`slot_to_http_resp_p95/p99=4.2787/5.4315ms`、`max_in_flight=8/2048`、`lane_utilization=0.0039`、`client_cpu_pct_max=10.6719`、`client_event_loop_p99_ms_max=1.862655`、`clock_basis=windows-qpc-v1`、`clock_drift_ms_max_abs=1.4646`、`worker_start_skew_ms=0.6656`。独立 QPC 重算：60 个 0.5s 桶 **0 个 p99>50ms**；全窗 `due→write` p99 `3.3375ms`、max `6.7419ms`，`write→success` p99 `2.544ms`、max `13.0104ms`，`slot→HTTP` p99 `5.2143ms`、max `15.0054ms`，三者 `0` 个 `>50ms/64ms`；逐 worker 每秒写出边界 max `4.5603ms`、`0 >50/64ms`。
- **500/30s 排空拆解（DB 首齐 vs MQ 采样分开）**：`drain_sec=5.47904`；`orders_at_inject_end=14,879`，`accept_minus_persist_at_inject_end=121`。以窗口起点为 0，首次只读样本显示新增 15,000 单全齐在 `t=30.558s`（窗口结束后 `+0.558s`，采样上界）；MQ 首次 `unacked=0 && messages=0` 在 `t=35.471s`（`+5.471s`）；`drain_sec` 到 `t=35.479s` 为保守上界。**关键限制**：MQ management 统计约 5s 粒度，`+0.558s` 与 `+5.471s` 都是首次观测上界，不能由此断定实际排空大于 2s；但 gate 也不能证明小于等于 2s，因此判定仍是 `VALID_ABOVE_CANDIDATE_SLA`，不是 PASS。`mq_ready_max=0`、`mq_unacked_max=123`、`mq_backlog_max=123`、`mq_backlog_slope_per_sec=2.63`（gate 窗内采样）；`accept_minus_persist_max=134`、`accept_minus_persist_slope_per_sec=0.77`；drain 采样峰值 `ready=0`、`unacked=123`、`messages=123` 出现在 `t=30.56s`。与 C 的 `+39.918s` DB 首齐、`+46.376s` MQ 清空相比，A 的 DB 侧没有形成持续积压，尾部采样峰值只剩 123 条未确认消息。
- **500/30s 逐单/桶/Redis/六队列对账（独立只读，PASS）**：17,500 单全部 `status=0`；暖机 2,500 单 tuple 全部保留；新增 15,000 单 UID 精确落在 `60,000,000 + p×1,000,000,000 + 0..3,749`（四 worker 各 3,750）；四个 `confirmed_p*.txt` 各 3,750，QPC success 集合与 confirmed 完全一致，confirmed ID 集合与新增 DB ID 双向一致、UID 映射一致；16 桶库存合计 `982,500`，逐桶 `库存+本桶订单=62,500`；`pending=0/consume=0`；Redis `stock=982500/users=17500/refund=0`，用户集合与 DB 一致；六队列全 0；31 channel 全 `confirm=true`、三项未完成计数 0、connection `send_pend=0`；app `RestartCount=0`、`StartedAt` 未变；日志 38 行、`ERROR/Exception/WARN=0`。两次 postcheck 快照 start-to-start `12.587s`、end-to-start `6.002s`，DB/Redis/MQ/channels/connections/identity 逐字节一致，且 DB/Redis/MQ 与 gate after 完全一致；`binding.json=5cbe3d5496a9eb8f89ff1bb7d9cb1ffbfd117442cfdaa3875c159f82eac4f8ab`、`pass=true`、`failed=[]`；`after-db.tsv=3d2211fe2f9cac741d2c10d9f90492aed8a02e6aa8c0526f18fe6f479081b683`、`after-redis.tsv=ae2079901e506ba5c85cb741fa7d8f2a7805ae92a3324a33b8af0553fb23b910`、`after-mq.json=1c6c8f73ec1f6b3879bd4cb6eb905134d74ee728634aaeef6923c67011d6b699`、`environment.json=a6fa4eba059186c64bd20be4a4dd3070e1b06faa5e17bb2c97c9f8292e6393fc`、`consumers-after.tsv=65ee4d747d06a6dad51449fe2a8a4501451f873aefacf6708e0040dab27b7bb4`、`app-env-after.tsv=65c04a315a52da6870b3ae48516cbaf2fae68f448f2ddfa911076699f6bc34a6`。
- **DB 效率/锁/CPU/GC/批次**：`db_efficiency`: `questions_delta=29,759`、`transactions_delta=2,087`、`sql_per_order=1.984`、`transactions_per_order=0.1391`（app account performance schema 每落库单口径）。正式档前/后只读快照：`Innodb_row_lock_waits 136→864`（Δ`728`）、`Innodb_row_lock_time 3,292→21,579ms`（Δ`18,287ms`）、全局累计 avg `24ms`、max `80ms`、结束后 current `1`、`Threads_running=2`；按 15,000 单折算 `0.0485 waits/order`、`1.219ms/order`。注意 avg 是实例累计平均、不是窗内单次均值，且 A 的“更少但更长”的锁等待与 C 无正式档前后 delta 的累计值不可直接比较。app/RabbitMQ 窗内 CPU、GC 暂停计数**未采**；固定 app 镜像无 `jcmd/jstat/jps/jinfo/jstack/jmap`，未安装工具、未开跟踪、未加负载。实际批次分布**未采**；`lock_delta.json=cb5d95d5089dd2739c6c331f42a2871e80a2ca0af67d05439348685e1af9cde8`。
- **同档 A/C 对照（只报条件效果，不作跨负载倍数）**：两轮同为 500 QPS/30s、同为 2,500 单暖机（50M 段）、同 P0/JAR/gate/QPC/client/4×512/双快照，唯一配置差异是 batch `250` vs `1`。A：窗内落库 `14,879/15,000`、`495.97/s`、比例 `0.9919`、`drain_sec=5.479`、MQ unacked max `123`、backlog max `123`、`sql/order=1.984`、`tx/order=0.1391`；C：`4,992/15,000`、`166.4/s`、比例 `0.3328`、`drain_sec=46.382`、MQ unacked max `2,000`、backlog max `7,342`、`sql/order=8.017`、`tx/order=2.0165`。两端 `client_delay_p99` `3.3375` vs `3.1311ms`、`slot→HTTP p99` `5.4315` vs `5.2287ms`、`max_in_flight` `8` vs `5`、`error_rate=0` vs `0`，客户端/接口侧都不是差异来源。A 的 `VALID_ABOVE_CANDIDATE_SLA`（drain 上界 5.48>2）不等于 PASS，C 的 `SATURATED`（drain 上界 46.38>30）是首档停线；两者都保留原判定。结论仅限本档：同 P0/同负载下 batch 250 使 4 个 consumer 在 500 QPS 基本跟得上到达，batch 1 跟不上；不据此宣称 250 是最大或生产配置，也不外推到 1k/2k。
- **机制证据与反证（不定无证根因）**：支持条件效应的线索：① A 每单 `1.984 SQL / 0.1391 事务`，C 为 `8.017 / 2.0165`，A 的每单 DB 语句/事务显著更低，与批处理聚合方向一致；② A 窗内落库 `99.19%`、DB 首齐上界仅 `+0.558s`，C 仅 `33.28%`、DB 首齐上界 `+39.918s`；③ A 的 MQ unacked 峰 `123`，C 钉在 `2,000=4×500` 且 backlog 峰 `7,342`；④ 暖机 5s A 已落 `2,401/2,500`（`480.2/s`、比例 `0.9604`），C 仅 `764/2,500`（`152.8/s`、比例 `0.3056`），说明差异不只是正式窗冷启动；⑤ 客户端延迟、inflight、错误率两端相近，使客户端饱和作为主因的可能性降低。反证/不能证明：A 仍有 `drain_sec` 上界 >2s，且锁等待“次数更少、单次更长”（Δ728 次、累计 18,287ms、avg 24ms、max 80ms），不能把 A 的排空尾部完全归因于 MQ 采样；没有实际 batch 直方图、没有窗内 app/RabbitMQ CPU 与 GC、没有 per-message confirm 延迟分布；C 没有正式档前后锁 delta。不能把原因唯一归为 batch，也不能排除 ack 路径、事务提交、连接/线程池或短暂锁竞争；不声称单一根因。
- **限制与不可比点**：A 是单轮、单档、新 project/网络/卷、新 fingerprint；与 C 是顺序非同时性对照，无重复与置信区间；暖机/正式均一次。MQ management 统计约 5s 粒度，`mq_ready/unacked`、drain 峰值为近似采样，`drain_sec`、DB 首齐/MQ 清空均为保守上界；A 的 5.48s 尤其受 5s 采样限制，不能当作实际排空耗时。实际批次、GC、窗内 app/RabbitMQ CPU、per-message confirm 延迟未采。A 只到 500 QPS 档，不能外推到 1k/2k 或稳定容量；不宣称最大或生产性能。C 段原文与其固定链接保持不变。
- **边界/当前状态**：A 500/30s 固定判定 `VALID_ABOVE_CANDIDATE_SLA`、`should_stop_ladder=false`，按授权不升档、不重跑 C；未改业务、脚本、阈值、权限；未复位、未重启、未删数据；旧 B/C 栈、Fin、其他容器/进程均未动；A 栈和全部原始证据保留 17,500 单供只读复核。
- **证据哈希（本地；未上传原始日志/订单 ID/凭据）**：固定材料 `business=a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`、`app.jar=347c2082a35796c3d3ad7fecc10eea768c523b31fccd0b3052d37edf185d0fb9`、`init.sql=df431ae3fa47c9d09caf4f129707be69696fe1d3712858e84c8f7483639c343c`、`gate=0ec9ecb47d52c245d4e1ddb9fd66d162365c237b2edfc619718c26eaaaa29970`、`qpc=c67dcf9845899491b80fb98f5c2c43c6479cc9a7da1113bc3c580b1565ddb3f9`、`client=978e13bcf61212926e3e0bcb25b41cc9f93540661ea9305250f9ef091482dd40`、`null=f913544c0cf3f870da50c57577fd275888798247f533adbd0c4899e4c2b8c8e4`；A `manifest=5667556bb00003772cfbb12aa59a68ce086701b70a3f10626e9bccaaed2f46ae`、`compose=30b03d271430f51936c361251e56cb02adc5858aad7e1aa044c4c203b1e7412a`、`schema=f2aa6079abd36813e78c9d87131f6cc71f632db6e4c6e268bb1e8ab539e61fe8`；`calib_verdict=94023e4ace293a64b47aac327050618a950d985710b73f0af965cf3f29d2092c`、`calib_qpc=04d48b58a0e70d8aa95fb65aa6baefb4a87a71927031f0541a0c42f6907648c3`；暖机 `step_verdict=c4cb5a93cca382232b3fffd3867462ac820c4c410cb1351c8afd6d28d598ea0c`、`qpc=2714b284912c9a91c0179ed924570fd9fdc642f416e2b6de65fac60cea4d8062`、`after-db=843ade21b48e9b2e8c79b1158e3355b17959231655be1e32d727d74ba7b8ac74`、`after-redis=bca28525971e360635a77794058dcc0e0896dd30f8f20dd5f2866effb3228c7a`、`after-mq=1c6c8f73ec1f6b3879bd4cb6eb905134d74ee728634aaeef6923c67011d6b699`、`timing=de92d925448e7cd33e0e44de6364d713ac6ad7315a2442961174e308d96f4b36`、`binding=6dedd36ae509540f7101350b8e83f16bf110ce2e671fd9f16bb8b47311e46c38`、`timing_analysis=d65d804369cb292f4bdd7f996c90d6444e7917955058a0c2c2de25e827f82814`；正式 `step_verdict=4abd6b5843aa4682b0d9a779e112f0422e20b06d9ba4e86fe94b744479c1b85d`、`qpc=b7157f1471135fb4bb49bf6a030c4484881249938d239bc8c938e478ec2a14cf`、`after-db=3d2211fe2f9cac741d2c10d9f90492aed8a02e6aa8c0526f18fe6f479081b683`、`after-redis=ae2079901e506ba5c85cb741fa7d8f2a7805ae92a3324a33b8af0553fb23b910`、`after-mq=1c6c8f73ec1f6b3879bd4cb6eb905134d74ee728634aaeef6923c67011d6b699`、`timing=ed94956c2a3afdd722e55b6da2571d4acbe08e313f92955cb0baa41674a3ba0f`、`environment=a6fa4eba059186c64bd20be4a4dd3070e1b06faa5e17bb2c97c9f8292e6393fc`、`binding=5cbe3d5496a9eb8f89ff1bb7d9cb1ffbfd117442cfdaa3875c159f82eac4f8ab`、`timing_analysis=36f62df25551b6e44d3d82f4b6a5c60c42d8055f46e8221d39b9a13c56c3e040`、`drain_timeline=77e4ad7a21c59d10259301bd8ce8c4bbdd9f2fb59cb53dafa2ece8fcaf987a10`、`consumers_after=65ee4d747d06a6dad51449fe2a8a4501451f873aefacf6708e0040dab27b7bb4`、`app_env_after=65c04a315a52da6870b3ae48516cbaf2fae68f448f2ddfa911076699f6bc34a6`、`lock_delta=cb5d95d5089dd2739c6c331f42a2871e80a2ca0af67d05439348685e1af9cde8`。

- **固定链接**：[A 臂 500/30s 段（提交 fd470513）](https://github.com/xiaolebao516/voucher-engine/blob/fd47051389243654bde3cbd6eaeb44ee8d49cafa/RESULT-FEED.md#L650-L666)
- GPT E0 legacy 78a74151 focused re-review: [signed Issue #4](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7659671296) | [fixed patch](https://github.com/xiaolebao516/voucher-engine/blob/78a74151c0670441de74d06d417c27e8283f2c02/bench/e0_legacy_reconcile.patch). Exact legacy log/outbox fields and SHA/profile direction accepted; two small integration blockers remain: actual schema mount path and upstream MQ field defaulting. Fix/review then independent one-order smoke, before/after identity and matched calibration for formal E0; preserve P0 gates and count-only delay semantics. A@500 unaffected. Static only.
- GPT E0 legacy 3743f64a final focused review: [signed Issue #4](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7660184191) | [fixed candidate](https://github.com/xiaolebao516/voucher-engine/commit/3743f64aef3fda3470b290db57b139b3f01a8e67). Schema mount path, raw MQ field preservation and strict integer batch binding accepted; P0 gates retained. Eligible for independent isolated synthetic one-order smoke after prior identity/config checks; formal E0 not released. Static review only, no live action.
- **EE317 旧版 E0 单笔合成冒烟｜阻塞在既往发单核验**（2026-12-13，GPT-6.2 Sol / High）。固定测试 `3743f64aef3fda3470b290db57b139b3f01a8e67` 和业务 `86dbf35e314dcd4e128261acd76de47263ad03f4`。本地六份测试文件与固定提交逐字节一致（gate 是待应用补丁的基底），旧源码 410/410 文件齐全，只存在 CRLF/LF 差异。无 JAR、target、prepare/回执文件或本次冒烟项目容器和网络，仅见 05:30 +08 Maven 缓存卷且无附着容器。`docker events` 保留 256 条，最早 06:31 +08，缺失接手前关键时段。Fin 的 MySQL 活跃连接为 0，疑似复核进程 5 秒 CPU 增量为 0。Sol 仅运行只读核验，未开始构建、prepare、起栈或发单，活体配置和逐单对账未验收。继续前需前任原始命令或执行日志证实尚未发单。[审定条件](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7660184191) [固定测试提交](https://github.com/xiaolebao516/voucher-engine/commit/3743f64aef3fda3470b290db57b139b3f01a8e67)
- **EE317 E0 legacy 续接｜历史发单阻塞已解除，旧版构建已启动**（GPT-6.2 Sol / High）。复核前任原始日志 SHA-256 `2cc35bd57e1f0a62f19e4e284e1ec08dba27210355880622a8b8ebf78b0912f2`，按 tool ID 去重共 21 Bash、1 Grep、4 计划调用，6 次 Docker run 均为 Maven 检查或构建；疑似业务写请求是 GitHub 材料读取。结合现场缺失 prepare、起栈、制品和回执，本次授权流程可从构建续接。旧版 Git archive LF 源码、固定补丁后的 gate SHA-256 `349c39148a5cbf378b54873a593839bfe19a014b189ef3d5599b978145bac803`，34 项 Python 离线测试通过。新目录 Maven clean package 已启动，既有缓存只读，当前尚未 prepare、起栈或发单。[前一检查点](https://github.com/xiaolebao516/voucher-engine/blob/675204cc6b6559968da33433f072a1f513a04ed2/RESULT-FEED.md#L671)
- **EE317 E0 legacy 单笔合成冒烟｜PASS**（2026-12-13，GPT-6.2 Sol / High）。按固定测试 `3743f64a`、旧业务 `86dbf35e`，`mvn clean package`、`prepare`、新四服务 Compose、合成库存初始化和固定 `before-gate` 均通过。运行 JAR `aed492dd7d541c4d1ee7cf44eb91e3c4ab610f23ec84c69eeb793fbf6f7873f8`、旧 init `4bd1f115682c16e81809557bb975f2a0b6d8122e34356db27ced1ced53b1c6f8`、实际挂载 schema `e1959236a56cfdbfc808df0d73d787ba2411744b44079dd3d86d94b10e953d09` 与绑定一致。核验实际运行 JAR/DDL、内部网络、三独立卷、无宿主端口、双 1/RR、Redis AOF、限流关、4×500 手动 ACK、TTL 900000 和死信绑定。普通合成订单 POST **仅 1 次**，回执 ID/用户/券与 DB 精确一致、`status=0`、单桶减 1、Redis 库存 `999999`/用户一致/退款 0，恰好一条 `ORDER_CREATE` 消费日志及一条 `ORDER_TIMEOUT` 已发 outbox，逐字段匹配。两份静默快照相隔 6.001s（首份结束至次份开始），在发单后 38.049s 内完成，容器身份/绑定不变，7/7 channel 开启 confirm 且未确认、未提交和待发送均为 0；五队列 0，延迟队列 `messages=ready=1, unacked=0`（仅计数）。Fin 首尾 MySQL 活跃连接 0；保留新栈及原始证据。本条验收范围仅为一笔冒烟。`result.json` SHA-256 `a146c24eea352befa5fa6cc625248d5e96c9b65cfedc9877b51d5dfad8dde7e2`，`before-verdict.json` `48fa70f07670454f5a4bc566c3a51ef43628d3bfd77d9d63a7a8c7fec990d46a`。[构建检查点](https://github.com/xiaolebao516/voucher-engine/blob/82c1827e8de15b2616f712e9b4572901696f920a/RESULT-FEED.md#L672) [固定审定](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7660184191)
- GPT formal E0 500 QPS final focused review: [signed Issue #4](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7661601233) | [fixed one-order smoke PASS](https://github.com/xiaolebao516/voucher-engine/blob/bf0fe3d14dca5ab6ba604d0b47f5588a5a67890e/RESULT-FEED.md#L673) | [A@500 evidence](https://github.com/xiaolebao516/voucher-engine/blob/fd47051389243654bde3cbd6eaeb44ee8d49cafa/RESULT-FEED.md#L650-L666). No new static blocker; authorized original Sol eligible for one fresh isolated serial 500/15s calibration, 500/5s warm-up and 500/30s formal E0 with prior gates and strict TTL. Matched window/DB metrics comparable; version-specific drain/count semantics separate. No extra tiers or reruns, no live action by reviewer.
- **EE317 正式 E0 对照｜暖机停线，500/30s 正式档未启动**（2026-12-13，GPT-6.2 Sol / High）。固定 `3743f64a`/`86dbf35e`，JAR `aed492dd7d541c4d1ee7cf44eb91e3c4ab610f23ec84c69eeb793fbf6f7873f8`，init `4bd1f115682c16e81809557bb975f2a0b6d8122e34356db27ced1ced53b1c6f8`，新生成及挂载 schema `d1042761fbb5e7dea9174c59b28dc57a8ea39c6d2922b7fa0bd15e9b25704d61`。新项目 `ve-cap-openloop-e0legacy-500-sol-20261213-01` 的单 app/专用内网和三卷/无宿主端口、实际 JAR/DDL、双1/RR、Redis AOF、限流关、4×500 手动 ACK、TTL 900000/死信路由、空态双快照及 `before-gate` 通过。宿主预检 CPU 5%、空闲内存 2,852 MiB、Docker VM 可用约 4.3 GiB，Fin MySQL 暖机前与停线后活跃连接均为 0；停线后宿主 CPU 4%，容器身份和挂载复核一致。`500/15s`、`4×512` Windows QPC 空校准 **PASS**，实发 500.00 QPS、发送 P99 4.029ms、双钟差 1.412ms。只执行一次 `500/5s`、`4×512`、50M 用户段暖机，07:06:25.631–07:06:30.631 +08，实发/窗内受理/最终落库 `2,500/2,500/2,500`，错误/不确定/失败 0，QPC 全部归类 success、未见超时，发送 P99 6.814ms、slot→HTTP P99 142.382ms、双钟差 1.365ms。窗内落库 `566`（`113.2 TPS`，仅暖机），DB 首齐采样上界 `+12.218s`。离线逐单对账确认回执/DB 用户/状态0、桶、Redis、`ORDER_CREATE`、已发 `ORDER_TIMEOUT` 各 2,500 精确一致；五非延迟队列最终全零。延迟队列实际 `ready=messages=2,528`、`unacked=0`，比预期多 28；`+16.603s` 到 `+59.964s` 的 169 次采样持续如此，在首单 TTL 内。只核对计数，额外消息身份和原因未证实。原判 **`INCONCLUSIVE_MISSING_EVIDENCE`**，`settled=false`、`drain_sec=null`，gate 原因 `timing.json contains invalid numeric fields`，核验返回上界 `+65.123s`。未取得合格的暖机发布确认/静默验收，正式 30s 没有 attempt、无重试或升档。新栈与原始证据保留，正式窗资源统计和锁 delta 无样本。A@500 的 `495.97 TPS` 和 DB 首齐上界 `0.558s` 仅为已存对照，本轮没有可配对的 E0 正式成绩；A 的六队列上界 `5.479s` 与 E0 条件分列。证据 SHA-256 `calib_verdict.json=512d0b4d376c181b49ddf689f729b3467208ff50b8259cd703f0d861e6d28230`、`step_verdict.json=74d6cba2920634bfe31ef5164004a43b9b6a4d171c88709c666038a6f7f49ddc`、`timing.json=8e052e0201a6149a08f2e4e5411343fae8fe645345ab66c45874fe969e883fc8`、`qpc.json=5eb686d6cfba4e414d3fb841d606350c9c95ed6145a4ed6aee43660d07f2062a`、`drain_samples.jsonl=0b5a84a0d863bbae7b29bf2dc14edd4e230b78bf5e77ba324c09c37b7b576a0b`、`after-mq.json=e3939be6ae21f8fc5467d45438e0bd1a767cee340387264b65f1def53fda4c1e`。[审定口径](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7661601233) [A@500 原始报告](https://github.com/xiaolebao516/voucher-engine/blob/fd47051389243654bde3cbd6eaeb44ee8d49cafa/RESULT-FEED.md#L650-L666)
- **EE317 旧版 E0 暖机停线只读复核｜28 条延迟消息为发布级重复，精确行/时刻未证**（2026-12-13，只读续办）。范围仅限保留中的 `ve-cap-openloop-e0legacy-500-sol-20261213-01` 归档、限定暖机窗口的应用日志与只读 DB 聚合；未消费/窥探任何队列消息、未清理、未重启、未改配置、未发单、未重跑、未故障复现、未读其他项目，也未打印任何凭据；未点旧任务重试，未读取、消费或重新投递任何队列消息体。先确认隔离身份：专用内网 `..._isolated`（`internal=true`，仅 4 容器）、无宿主发布端口、三独立卷、单 app；挂载 JAR `aed492dd7d541c4d1ee7cf44eb91e3c4ab610f23ec84c69eeb793fbf6f7873f8`、挂载 schema `d1042761fbb5e7dea9174c59b28dc57a8ea39c6d2922b7fa0bd15e9b25704d61` 与 manifest 一致；MySQL `REPEATABLE-READ`/双 1/`+08:00`、Redis AOF `yes`、限流 `false`、`order.create.queue` 实测 4 consumer 各 `prefetch=500`/`ack_required=true`、延迟队列参数 `x-message-ttl=900000`、`x-dead-letter-exchange=order.dlx.exchange`、`x-dead-letter-routing-key=order.timeout`；app `StartedAt=2026-12-12T23:03:43.861982332Z`、`RestartCount=0`、`OOMKilled=false`。运行 gate 为补丁后 `349c39148a5cbf378b54873a593839bfe19a014b189ef3d5599b978145bac803`，QPC/client 哈希与 manifest 固定值 `c67dcf98…`/`978e13bc…` 一致（与 A/C 同）。
- **`retry_count` 核查（Neon 清单第 1 项）**：`tb_local_message` 共 5,000 行（`ORDER_TIMEOUT` 2,500 + `REDIS_REFUND` 2,500），全部 `status=1`；**`retry_count>0` 行数 = 0、`SUM(retry_count)` = 0**，分布为 `retry_count=0` 共 5,000。故 `markFailed` 失败重试路径**未参与**，`retry_count` 并不对应 28；Neon 假设的“扫表重发会留下 retry_count”在此实现中不成立（`retry_count` 仅在 `markFailed` 时递增，扫表重发成功走 `markSent` 不递增）。`ORDER_TIMEOUT` 2,500 行 `biz_id` 去重 2,500、与 `tb_voucher_order` 逐单可连；`REDIS_REFUND` 2,500 行 `biz_id` 去重 2,500。
- **Broker 级重复的直接证据**：`order.delay.exchange` `publish_in=2528`、`publish_out=2528`；`order.delay.queue` `publish=2528`；`order.timeout.dlq` `deliver_get=2528`、`ack=2528`、`redeliver` 列未显示计数；`order.direct.exchange` `publish_in=2500`；`order.create.queue` `publish/deliver_get/ack=2500/2500/2500`、`redeliver=0`。即延迟交换机比 2,500 条 outbox 多发布 **28** 次，且 DLQ 多投递 28 次；而超时消费日志恰好 2,500 条、去重 2,500、重复 0，说明 **28 次重复投递被 `timeoutOrder` 的 `status 0→3` 条件更新幂等跳过**（未退款、未记日志）。消费侧重投已排除：创建队列 `redeliver=0`，DLQ 无重投计数。
- **发布时序/outbox 补发可证时间（清单第 2 项）**：2,500 条 `ORDER_TIMEOUT` 的 `create_time` 与 `update_time` 均落在 `07:06:26–07:06:42 +08`；其中 2,415 行 `create_time` 与 `update_time` 同秒、85 行相差 1s，**无一行 ≥2s**；但两列均为秒级 `DATETIME`，只能分辨 0/1s，不能得出亚秒级确认时延。说明异步 confirm 的 `markSent` 均在秒级完成，重复不是“confirm 迟迟未回导致 `markFailed` 重试”；但 outbox 表在重复发送后仍是每单一行、`status=1`、`retry_count=0`，**无法从该表反推哪 28 行被重复发送及其时刻**。
- **应用日志（限定窗口，只读）**：全量 5,038 行；`异步下单落库成功` 2,500 行、去重 2,500、重复 0；`订单超时，DB 已退库` 2,500 行、去重 2,500、重复 0（时间 `07:22:59–07:23:35 +08`，已过 15 分钟 TTL）；`WARN/ERROR/ALERT/Exception` 0 行；`LOCAL_MSG|relay|本地消息投递|定时扫描` 0 行。**注意**：`LocalMessageService.sendMessage` 成功路径不打日志，故“无 relay 日志”是预期行为，**不能据此证明 relay 未重发**，也不能证明其重发。
- **`drain_samples` 首次越过 2,500（清单第 3 项）**：231 个样本，`t=5.581–64.958s`；**从未出现 `delay_queue_ready=2500`**，也从未出现 2,501–2,527；首次 >2,500 为 `idx=62`、`t=21.598s`（`07:06:47.230 +08`）`ready=2528`，前一采样 `idx=61`、`t=21.340s` `ready=1614`；此后 **169 个样本持续 2,528** 至 `t=64.958s`（`07:07:30.589 +08`），仍在首单 TTL 内。因 management 队列统计约 5s 粒度且 `1614→2528` 在 0.26s 内整跳，**无法把“越过 2,500”的时刻细化到采样间隔以内**，也不能把该整跳当作单次突发；只能证明在 `+21.6s` 前已多出 28 条并保持恒定。
- **`timing` 是否唯一因 `drain_sec=null`（清单第 4 项）**：`timing.json` 中仅 `drain_end_epoch_ms` 与 `drain_sec` 为 `null`；`window_start/end_epoch_ms`、`inject_sec`、`verify_wait_sec`、`orders_at_inject_end` 均为有效非负数值，且窗口与 client 一致。按 gate 源码，`_settled()` 对 legacy 要求 `delay_queue_ready == messages == 2,500` 且 `delay_queue_unacked=0`；实际 2,528 使 `settled=false`，`run_step_local` 因此写 `drain_sec=null`，`verify_step_from_raw` 的 `_is_finite_nonneg` 失败即报 `timing.json contains invalid numeric fields`。故该报错**唯一源于 `drain_sec=null`**，不是时钟、客户端或窗口错位；原判 `INCONCLUSIVE_MISSING_EVIDENCE`、`settled=false` 维持。
- **归因与不可证点**：可证：28 次额外发布发生在 broker 层；创建队列无重投；失败重试路径无记录；测试侧无 AMQP 发布客户端：compose 中仅 app、rabbitmq 与 `mq-audit`/`mq-stream` 持 MQ 相关凭据，后两者的脚本已核为仅 `GET /api/queues`、不含 AMQP 发送；loadgen/null/warmup 无 MQ 凭据；旧版仅 `LocalMessageService` 向 `order.delay.exchange` 发送 `ORDER_TIMEOUT`，其“事务提交后即时发送 + 每 3s 扫表 relay 重发 `status=0` 行”在并发下天然 at-least-once，机制方向与 28 条重复一致。未证：**具体哪 28 行、各自重复时刻、是否确由 relay 与即时发送重叠造成**，无法从保留证据区分（无 per-message 身份、成功发送不打日志、outbox 无重复行、未读消息体）；也不排除旧版其他内部重复发送路径，故只报“发布级重复、机制相容”，不声称单一根因。
- **当前态与边界**：现已过 15 分钟 TTL，延迟队列与 DLQ 均为 0，2,500 单全部 `status=3`，Redis 库存回到 `1,000,000`，`REDIS_REFUND` 2,500 条、退款日志 2,500 条（去重 2,500）；**当前队列不代表暖机窗口**，以上结论仅基于归档窗口证据。E0 在 500 QPS 同口径下**无正式成绩**，暖机 `113.2 TPS` 不得引用为正式；正式 30s 无 attempt，未重试、未升档。我方独立 E0 冒烟工程 `voucher-e0-legacy-20261213-01` 实核为 0 容器/0 网络/0 卷/0 JAR/0 prepare 目录，**发单 0**，未发第二笔；检查点前最后一次工具调用为 Maven 缓存卷播种，exit `0`，此前一次 Docker 挂载测试 exit `125` 仅为 Windows 路径转换失败、未产生任何业务动作。
- **证据哈希（本地；未上传原始日志/订单 ID/凭据）**：归档 `drain_samples.jsonl=0b5a84a0d863bbae7b29bf2dc14edd4e230b78bf5e77ba324c09c37b7b576a0b`、`timing.json=8e052e0201a6149a08f2e4e5411343fae8fe645345ab66c45874fe969e883fc8`、`step_verdict.json=74d6cba2920634bfe31ef5164004a43b9b6a4d171c88709c666038a6f7f49ddc`、`qpc.json=5eb686d6cfba4e414d3fb841d606350c9c95ed6145a4ed6aee43660d07f2062a`、`after-mq.json=e3939be6ae21f8fc5467d45438e0bd1a767cee340387264b65f1def53fda4c1e`、`calib_verdict.json=512d0b4d376c181b49ddf689f729b3467208ff50b8259cd703f0d861e6d28230`；本轮只读聚合 `db-aggregates.tsv=7b11dfbee5c804929d874d321ace016c36c1b1e9cbe50fa7ccd90681eed1d8f5`、`db-detail.tsv=83a8c6c2a5b31cda0cb37ba7fbfee461d552f8ae5091d9fe8a9b0fbb97990247`、`outbox-latency.tsv=31705b81afeb9d797c1cca75c20c2ff8ee5a1984c72959d5ef18c29ed68fb7b4`、`broker-counters.txt=e6879303ee67c3a4a64287139217afb9fb9d447fabdc0f90382a97338c2f6bc0`、`log-stats.txt=44684bca00812ab43b63bcbecf029112dbd8848992252c6fe23809dbefbde3dd`、`identity.json=8971142bb0093242a025f71a7d303bf883a17faa85dd79017a742ae075fdb67b`、`identity-config.txt=4ad30f1ffb31e19e4ca7d4a5c2f4a537c8d7cf49373b4d81528526abe43cdabb`、`findings.json=9a0b044562afbd9763678b443ac0a4455db6e969e9f79645ea6f0ca374b197dc`、`app-all.log=347ce53ee5e66c404bcf85424d68532f3503c07a0bef592dca07d826082b1484`（仅本地，不上传）。

- **固定链接**：[E0 暖机停线只读复核段（提交 aba1ee93）](https://github.com/xiaolebao516/voucher-engine/blob/aba1ee93a3882e0e21e03cc56c66ed5b6e6cac31/RESULT-FEED.md#L676-L685)
---

## 新版 P0 `a3f5c490` 新隔离栈 `4/100/200`：6k 空校准 PASS 与 2k/5s 暖机 `channelMax` 停线（2026-12-13 12:20 +08:00）

- **授权与范围**：按豆豆 12:24/12:27 指令与 Neon 固定交接（[Issue #4 comment 7665534300](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7665534300)、[只读清单 7665899801](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7665899801)），仅在 EE317 隔离合成环境执行。2k/5s 暖机出现服务端 MQ 发布失败后**立即停线**；此后未发任何新流量、未改配置/脚本/业务、未停旧栈或 Fin、未复位/删除、未合并。6k/15s 空校准与 2k/5s 暖机各只跑一次，不重跑。
- **新隔离栈与固定材料**：project `ve-cap-openloop-b100p200-ladder-20261213-01`；business `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`、JAR `347c2082a35796c3d3ad7fecc10eea768c523b31fccd0b3052d37edf185d0fb9`、`init.sql` `df431ae3fa47c9d09caf4f129707be69696fe1d3712858e84c8f7483639c343c`、gate `0ec9ecb4…`、qpc `c67dcf98…`、client `978e13bc…`、null `f913544c…`；`config_fingerprint=2c240f54116c7143f7a6534ba8e3d644a60945d148df5a9f23572e2202c66c8e`；`4 consumers / batch 100 / prefetch 200 / receiveTimeout 10ms`、限流关、16 桶 × 62,500 = 1,000,000；MySQL 8.0.46 双 1 + `REPEATABLE-READ`、Redis AOF/`noeviction`/256MB；仅内部网络（`internal=true`）、无宿主发布端口、单 app；app 镜像 `d5ba8a33…`、`RestartCount=0`、`OOMKilled=false`；起跑初态订单/消费日志/outbox = 0、库存 1,000,000。
- **前置只读预检（12:19 前后）**：宿主 CPU 1.9–3.5%、磁盘 1.2–2.6%（另有一次 2,065% 的计数器异常尖峰，见限制）；Docker VM `MemAvailable=2,085,680kB`、`SwapFree=8,367,996kB`；Fin 仅 `finservice-mysql84` healthy，容器内 `/proc/net/tcp{,6}` 对 3306 的 ESTABLISHED = 0。
- **6k/15s 空校准（PASS，覆盖 2k 暖机 + 4k/5k/6k）**：`written_qps=5999.73`、`send_rate_ratio=1.0`、`client_delay_p99=7.16ms`、`slot→HTTP p99=10.82ms`、`lane_utilization=0.0591`、`client_cpu=48.71%`、`event_loop_p99=2.38ms`、`clock_drift=1.82ms`、`controller_cpu=0.10%`。`calib_verdict.json=d964b76c…`、`qpc.json=27095c76…`。
- **2k/5s 暖机（50M 段；冷栈首次业务流量）**：**gate verdict = `INCONCLUSIVE_MISSING_EVIDENCE`、`should_stop_ladder=true`**，唯一 reason `invalid raw fleet: no actual write for completion or lane saturation`——QPC 回放规则拒绝“无写入即 drop”的槽位，因此未进入阈值评估，**不能据此判定服务见顶或容量**。窗口 `2026-12-13T04:20:20.306Z–04:20:25.306Z`。
- **计数闭环（由原始 QPC 事件重算）**：计划 10,000 槽；written 3,476；success 3,394；`biz_rejected` 82；drop 6,524；HTTP 5xx 0、timeout 0、uncertain 0、`success_no_id` 0。恒等式：3,476 = 3,394 + 82；3,476 + 6,524 = 10,000。`written_qps=695.2`、`accepted_qps=678.8`。
- **客户端健康度（窗内实测）**：四 worker CPU 28.2/26.8/26.7/27.2%、`event_loop_p99` 3.23/3.70/3.04/3.06ms、`max_in_flight` 512/512（四者全满）；`client_delay` p50 8.46ms、p99 2,593.72ms、max 2,636.45ms，>50ms 1,014、>200ms 482。**CPU 与事件循环均远低于失效线；drop 的语义是 `active >= lanes` 时槽位未发出（客户端并发槽用尽），因此 lane 饱和是服务端响应变慢的结果，不是发压端算力不足。**
- **时间先后（相对首个写完成）**：首个 >50ms 写 +238ms；首个 >200ms 写 +1,328ms；lane 打满（单 worker in-flight 峰 388–426）+1,574ms；首个 drop +1,566ms；窗口关闭 +5,242ms；应用 `channelMax` 报错 +6.14s 至 +6.97s。**关键：客户端迟发与 lane 饱和比 `channelMax` 报错早约 4.5s，报错集中在窗口关闭后的排空阶段，因此 `channelMax` 不可能是窗内早期变慢的起因；早期变慢的真实根因现有遥测不足以证明（见限制）。**
- **服务端异常（清单 2）**：应用日志共 233 处 `org.springframework.amqp.AmqpResourceNotAvailableException: The channelMax limit is reached. Try later.`，全部落在 `04:20:26.202–04:20:27.035Z`（228 条在 `:26`、5 条在 `:27`）。归属：**82 条**为 `VoucherOrderServiceImpl.seckillByRedis` 在 `RabbitTemplate.convertAndSend` 处捕获后 `[ERROR]` 并执行 Redis 回滚（堆栈含 `RabbitTemplate.convertAndSend`、`VoucherOrderServiceImpl.seckillByRedis`）；**151 条**为 `CachingConnectionFactory` 归还通道线程 `rabbitConnectionFactory*` 的未捕获异常（堆栈含 `CachedChannelInvocationHandler.lambda$returnToCache` → `waitForConfirms`）。全量日志 `WARN=0`、`[ALERT]=0`、Redis 回滚异常=0、OOM/GC 告警=0。
- **对账（独立只读，全部通过）**：订单 3,394 全 `status=0`；订单 UID 集合 = 四个 `confirmed_p*.txt` 并集（3,394，双向一致）；82 个 `biz_rejected` UID 与订单表交集 = 0；16 桶逐桶 `库存+本桶订单=62,500`、合计 996,606；Redis `seckill:stock:1=996606`、`SCARD seckill:order:1=3,394`、无 refund 残留键；`tb_mq_consume_log=0`、`tb_local_message=0`；六队列 messages/ready/unacked 全 0；app `RestartCount=0`、`StartedAt` 未变。**82 条拒单为 HTTP 200 业务回执（“系统繁忙，抢券结果待确认”），非传输失败；回滚后无残留。**
- **配置对照（清单 1）**：新旧栈 app 有效 env 逐项一致（`4/100/200/10ms`、限流关、Hikari 10、RR）；`compose.json` 仅 project 名不同；RabbitMQ 镜像 digest 相同、协商 `channel_max=2047`、`vm_memory_high_watermark=0.4`、两栈均无 `rabbitmq.conf`；当前连接通道数 31/2047；消费端均为 4 × `order.create.queue` prefetch 200、`ack_required=true`，DLQ 250；Spring Boot 3.2.5 / spring-rabbit 3.1.4 / amqp-client 5.19.0；打包 `application.yml` 为 `publisher-confirm-type=correlated`、`publisher-returns=true`、`template.mandatory=true`、手动 ack，未设置 `cache.*` 与 `use-publisher-connection`（默认 `CacheMode.CHANNEL`、`channelCacheSize=25`、`channelCheckoutTimeout=0`）。**未发现配置偏离。**
- **同期 broker 信号（清单 2）**：RabbitMQ 日志窗口内无 `closing AMQP`、无 flow/blocked、无 channel 级错误；`rabbitmq-diagnostics alarms` = none；内存高水位 12.03GB、实用 0.24GB；磁盘空闲 951GB。**broker 不保留通道数历史，峰值通道数无法事后证明**，故不能断言 broker 端上限被触达。
- **冷/热栈对照（清单 4）**：旧 B 栈 app 启动 `19:46:51Z`、暖机窗口 `19:48:41Z`（约 1m50s 后，栈内无先行业务流量）；新栈 app 启动 `04:18:50Z`、暖机窗口 `04:20:20Z`（约 1m30s 后，此前仅跑过 6k null 校准，无 app 业务流量）。两栈暖机均为冷 JVM 首次业务流量。旧 B 暖机 10,000 写满、0 drop、`max_in_flight` ~150/512、p99 51.55ms（同样触发 `INVALID_CLIENT_SATURATED`）、落库 10,000、drain 0.549s；新栈 3,476 写、6,524 drop、lane 全满、p99 2,593.72ms、落库 3,394、drain 8.45s。
- **环境差异（既有记录，不作因果断言）**：旧 B 预检（03:45）Docker VM `MemAvailable=8,567,620kB`；新栈预检（12:19）`MemAvailable=2,085,680kB`（约 1/4），当时 12 套旧栈与 Fin 同时在运行。两栈 app 镜像/JAR/配置/参数一致，差异在宿主可用内存与同机共存负载。
- **同机资源（清单 5）**：**暖机 5s 窗内的宿主/容器 CPU、I/O、内存与容器峰值未采样**；仅有窗内客户端侧 CPU/事件循环（上列）与 QPC 控制器 CPU。前置预检与事后快照不能替代窗内读数，故**标记缺测**，不用事后数据顶替。Fin MySQL 活跃连接在预检时 = 0。
- **证据哈希（本地；未上传原日志、订单 ID 或凭据）**：`calib_verdict=d964b76c…`、`calib_qpc=27095c76…`、`warmup step_verdict=b1de4bd4…`、`warmup qpc=49cab1a8…`、`after-db=1c377b57…`、`after-redis=cfafabdb…`、`after-mq=1c6c8f73…`、`timing=914398fb…`、`environment=c633e445…`、`manifest=4e2c4e3c…`、`compose=46a11821…`、`schema=c51c374d…`、`app log（本地）=7cd0e424…`、`derived=d8b493b9…`。
- **限制**：单轮、单档、新 project/网络/卷；gate 因 QPC 回放规则未产出业务阈值判定，**不能作为服务见顶或容量结论**；`channelMax` 为客户端 Spring AMQP 抛出的通道资源异常，broker 无通道峰值历史，不能据此断言 broker 端上限；82 条拒单是 HTTP 200 业务回执，不是传输失败；窗内宿主/容器资源缺测，无法证明早期变慢来自内存压力、确认延迟或通道 churn 中的哪一项；两栈对比为顺序、非同时性对照，不能据此把差异唯一归因于任一环境因素。
- **当前状态**：已按指令停线，不发新流量、不改配置/脚本/业务；新栈与全部原始证据保留供只读复核；等待 Neon 依据本 5 项证据决定 A/B/C 分支。
- **固定链接**：[新栈 4/100/200：6k 空校准 PASS 与 2k/5s 暖机 channelMax 停线（提交 b7daae41）](https://github.com/xiaolebao516/voucher-engine/blob/b7daae4177f278cec75bdf6a9c2e8b21718cd8f0/RESULT-FEED.md#L690-L709)

---

## 新版 P0 `a3f5c490` 新隔离栈 `4/100/200`：Neon 12:45 放行后逐级暖机 Step 1 `500 QPS/10s`（2026-12-13 13:00 +08:00）

- **授权与范围**：按豆豆 12:48 转交的乐宝授权与 Neon 放行交接（[Issue #4 comment 7666176599](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7666176599)）执行；沿用现有新隔离栈与固定业务/发压脚本，未改配置/脚本/业务、未复位、未重跑 6k 空校准、未碰旧栈或 Fin、未合并。本档只跑一次。
- **执行前状态（只读）**：四容器 `Up`，app `started=2026-12-13T04:18:50.414Z`、`restart=0`、`oom=false`；起跑前订单 3,394、桶合计 996,606、`consume=0`、`pending=0`；Redis `seckill:stock:1=996606`、用户集合 3,394；仅内部网络 `internal=true`、无宿主发布端口；Fin 仅 `finservice-mysql84` healthy，容器内 3306 `ESTABLISHED=0`；无残留 loadgen 进程；宿主 CPU 3.0%。
- **旁路只读采样（约 1s，窗前 23s 起至排空后 8s）**：`sidecar.jsonl` 42 tick，`actual_interval=0.9998s`，首末 `04:59:26–05:00:07Z`（窗口 `04:59:49.551–04:59:59.551Z`），缺测 tick 0；每 tick 并发探测 Docker VM `MemAvailable`/`SwapFree`/`pswp*`、宿主 CPU/内存/磁盘计数、四容器 cgroup `cpu.stat`/`memory.current`、RabbitMQ 管理 API 六队列与连接通道、Fin 3306 socket 状态；另每 ~15s 一次 `docker stats --no-stream` 旁证。**采集开销**：采样进程自身 0.031s/42s（≈0.07% 单核）；A/B 对照（各 12s，静默 vs 采样）显示被采样 app cgroup 期间 CPU 由 1.35%→3.96%，约 **+2.6 个百分点单核**，为本档唯一可测的采样扰动，已计入同机争用。
- **窗口与耗时**：`window_start=04:59:49.551Z`、`window_end=04:59:59.551Z`、`drain_end=05:00:00.124Z`；`drain_sec=0.573`、`verify_wait_sec=6.111`；起跑前双快照静默校验 `quiescent=true`（间隔 10.22s，db/redis/mq 三份 sha256 前后一致）。
- **计数闭环**：计划 5,000 槽（4 × 1,250）；`unissued_slots=0`；written 5,000；success 5,000；`failed=0`、`uncertain=0`、HTTP 5xx/timeout=0、`biz_rejected=0`、drop=0。`written_qps=500.0`、`accepted_qps=500.0`、`send_rate_ratio=1.0`；窗内落库斜率 499.11 TPS，`inject_persisted_tps=485.3`（首秒含 JIT 预热 397.6），`inject_persist_to_accept_ratio=0.9706`，`orders_at_inject_end=4,853`，`persisted_orders=5,000`。
- **客户端健康度**：四 worker `client_cpu_pct` 14.34/13.95/14.16/14.05%、`event_loop_p99` 2.08/2.02/2.14/2.08ms、`max_in_flight` 4/4/4/4（lanes 512，`lane_utilization=0.0078`）；`client_delay_p99=6.55ms`、`slot→HTTP p99=12.34ms`、`clock_drift=1.45ms`、`controller_cpu=0.16%`。**逐秒写完成边界最大迟发 9.18/15.35/7.97/4.35/4.09/4.42/7.15/8.80/6.46/5.07ms，全部 ≤50ms。**
- **服务端信号**：应用日志在本档期间**零新增行**（`docker logs` 前后同为 8,095 行、sha256 `7cd0e424…` 不变），即无 `AmqpResourceNotAvailableException`/`channelMax`、无 WARN/ERROR/ALERT。RabbitMQ 闭环计数：`messages_delivered_ack_total` 3,394→8,394（**+5,000**）、`messages_acked_total` 3,394→8,394（**+5,000**）、`redelivered=0`、`unroutable_returned=0`、`unroutable_dropped=0`、当前六队列 `messages/ready/unacked` 全 0、连接 1 / 通道 31（与窗内采样一致）。`published_total=confirmed_total=4,963` 是当前存活通道进程的累计值（通道存在 churn），**不作闭环依据**，闭环以上述投递/ack 增量为准。
- **逐单对账（独立只读，全部通过）**：`confirmed_p*.txt` 5,000 条、订单号唯一 5,000；订单表 5,000 条落在四个正式 UID 段（51,000,000+），与 confirmed 双向差集均为 0，UID 一一对应差集 0，全 `status=0`；四段占用各 1,250；16 桶逐桶 `库存+订单=62,500`，桶合计 991,606；Redis `stock=991,606`、用户集合 8,394 与订单表用户集合完全相等、`refund=0`；`tb_mq_consume_log=0`、`tb_local_message=0`；事后 10s 双快照（`05:05:57Z`/`05:06:11Z`）订单 8,394、桶 991,606、Redis 991,606、六队列全 0，完全一致。
- **同机资源（窗内实测）**：Docker VM `MemAvailable` 1,693–2,141MB（窗内最低 1,693MB）；`SwapFree` 全程恒为 7,400,140kB、`pswpout` 全程恒为 248,214、`pswpin` 仅 +5（1,940→1,945），**窗内无 swap 换出**；Fin 3306 `ESTABLISHED` 42 tick 全为 0；宿主 CPU 峰值 12.1%、宿主可用内存最低 6,037MB；窗均容器 CPU（cgroup 积分）app 1.51、mysql 0.27、rabbitmq 1.38、redis 0.11 核，四容器 `cpu_throttled_usec` 全 0。
- **门槛核对（按 Neon 每档硬门槛）**：`drop=0` ✅；`channelMax=0` ✅；`biz_rejected=0` ✅；HTTP 5xx/timeout=0 ✅；`send_rate_ratio=1.0 ≥ 0.98` ✅；`client_delay_p99=6.55ms ≤ 20ms` ✅；逐秒写边界全部 ≤50ms ✅；`lane_utilization=0.0078 < 0.85` ✅；逐单对账 0 错误 ✅；无 swap 抖动 ✅。队列静默一项见下条。
- **gate 判定与一处口径偏差（原样上报，未改判）**：脚本 `step_verdict.json` 为 **`FAIL_CONSISTENCY`**，唯一 reason `six queues not settled: ready=0, unacked=52`（该次 drain 采样 `settled=true`、`drain_sec=0.573`）。旁路 1s 采样显示：窗内 11 次 1s 采样全为 `ready=0/unacked=0`；gate 流式采样在 `t=+10.563s`（窗口后 0.57s，即 drain 点）读到 `0/0`；旁路在 `t=+10.83s` 起读到 `order.create.queue ready=0/unacked=52`，连续 6 个 tick 不变，`t=+16.82s` 归零。RabbitMQ `collect_statistics_interval=5000`，管理 API 返回 5s 粒度的统计快照，因此该 52 的起止只能定位到 5s 区间，**精确来源在该粒度下不可证**。可确证的是：同一时刻订单已全部落库（8,394）、投递/ack 增量各 +5,000、`redelivered=0`、`unroutable=0`，事后双快照六队列全 0，故不存在未处理业务消息或一致性缺口；该条属于“队列静默”判据的采样时点问题，**不是业务对账失败，但也未按 PASS 改判**。
- **证据哈希（本地，未上传原日志/订单号/凭据）**：`step_verdict=542bf0f0…`、`timing=714f8aeb…`、`qpc=06a5457a…`、`after-mq=b923c62d…`、`after-db=b4141a2b…`、`after-redis=cb8352e3…`、`inject_samples=b2770960…`、`drain_samples=961bedbe…`、`before-quiesce=e278d50f…`、`sidecar=d5246a1e…`、`sidecar_meta=00da84e4…`、`postcheck=0477b108…`、`preflight=0cb0f0c1…`、`sidecar_ab=45a309ae…`、`app log=7cd0e424…`。
- **限制**：单轮单档；`500 QPS/10s` 为短窗，仅证明该档位无失效，不外推更高档；采样开销约 +2.6pp 单核，未做无采样对照轮；管理 API 5s 统计粒度使“队列静默”判据存在 ≤5s 的不可分辨区，脚本 verdict 已如实保留。

---

## 新版 P0 `a3f5c490` 新隔离栈 `4/100/200`：逐级暖机 Step 2 `1,000 QPS/10s` 与 Step 3 `2,000 QPS/10s`（2026-12-13 13:14 / 13:18 +08:00）

### Step 2 `1,000 QPS/10s`（50M 段 → 52M 段，只跑一次）

- **窗口**：`05:13:54.343–05:14:04.343Z`，`drain_end=05:14:09.124Z`、`drain_sec=4.780`、`verify_wait=10.570`；起跑前双快照 `quiescent=true`（间隔 10.30s，db/redis/mq sha256 前后一致）。
- **计数闭环**：计划 10,000 槽（4 × 2,500）；`unissued_slots=0`；written 10,000；success 10,000；`failed=0`、`uncertain=0`、HTTP 5xx/timeout=0、`biz_rejected=0`、drop=0。`written_qps=1000.0`、`accepted_qps=999.6`、`send_rate_ratio=1.0`；`orders_at_inject_end=9,761`、`persisted_orders=10,000`、`inject_persisted_tps=976.1`、`inject_persist_to_accept_ratio=0.9765`。
- **客户端健康度**：四 worker `client_cpu_pct` 21.98/21.98/21.86/22.09%、`event_loop_p99` 2.13/2.25/2.20/2.15ms、`max_in_flight` 5/4/4/5（lanes 512，`lane_utilization=0.0088`）；`client_delay_p99=5.83ms`、`slot→HTTP p99=9.02ms`、`clock_drift` 正常。**逐秒写完成边界最大迟发 7.13/11.56/22.88/7.92/6.60/6.14/5.45/7.09/9.02/5.80ms，全部 ≤50ms。**
- **服务端**：应用日志**零新增行**（8,095 行、sha256 `7cd0e424…` 不变）——无 `channelMax`、无 WARN/ERROR/ALERT。broker 闭环：`delivered_ack` 8,394→18,394（**+10,000**）、`acked` 同步 +10,000、`redelivered=0`、`unroutable=0`；六队列当前全 0、连接 1 / 通道 31。
- **逐单对账（独立只读，全部通过）**：confirmed 10,000 条、订单号唯一 10,000；订单表 10,000 条落在四个正式 UID 段（52,000,000+），双向差集 0、UID 差集 0、全 `status=0`；四段各 2,500；16 桶逐桶守恒、桶合计 981,606；Redis `stock=981,606`、用户集合 18,394 与订单表完全相等、`refund=0`；`consume=0`、`pending=0`；事后双快照（`05:15:09Z`/`05:15:23Z`）完全一致。
- **同机资源（窗内 1s 采样，46 tick，实际 1.0001s，缺测 0）**：Docker VM `MemAvailable` 最低 1,665MB；`SwapFree` 全程恒为 7,400,396kB、`pswpout` 全程恒为 248,214、`pswpin` +4（3,027→3,031），**窗内无 swap 换出**；Fin 3306 `ESTABLISHED` 全 0；宿主 CPU 峰值 18.8%、可用内存最低 4,839MB；窗均容器 CPU app 0.95 / mysql 0.17 / rabbitmq 1.67 / redis 0.14 核，无 throttle。
- **门槛核对**：drop=0 ✅、channelMax=0 ✅、biz_rejected=0 ✅、HTTP 5xx/timeout=0 ✅、`send_rate_ratio=1.0` ✅、`client_delay_p99=5.83ms` ✅、逐秒边界 ≤50ms ✅、`lane_utilization=0.0088` ✅、逐单对账 0 错误 ✅、队列零 + 双静默快照 ✅、无 swap 抖动 ✅。**Step 2 按 Neon 硬门槛全部 PASS。**
- **脚本判定（原样保留）**：`VALID_ABOVE_CANDIDATE_SLA`，唯一 reason `drain_sec=4.78 > 2.0`。旁路采样显示 `order.create.queue` 的 `unacked=214` 在窗口结束后约 4.8s 内连续 5 个 tick 读数不变、随后归零，与 broker `collect_statistics_interval=5000` 的统计缓存周期吻合；同期 prometheus 1s 计数（`delivered_ack`/`acked`）持续增长并最终 +10,000、`redelivered=0`，DB 已落库全部 10,000，故不存在未处理业务消息。**队列清空的精确时刻在 5s 粒度下不可分辨**，脚本 drain 判定因此偏保守；未改判。

### Step 3 `2,000 QPS/10s`（53M 段，只跑一次）—— **门槛失败，阶梯就此停止**

- **窗口**：`05:17:36.923–05:17:46.923Z`，`drain_end=05:17:51.297Z`、`drain_sec=4.375`、`verify_wait=10.305`；起跑前双快照 `quiescent=true`（间隔 10.38s，sha256 前后一致）。
- **计数闭环**：计划 20,000 槽（4 × 5,000）；`unissued_slots=0`；written 19,998（`written_qps=1999.8`）；success 20,000；`failed=0`、`uncertain=0`、HTTP 5xx/timeout=0、`biz_rejected=0`、drop=0、`send_rate_ratio=0.9999`；`orders_at_inject_end=19,369`、`persisted_orders=20,000`、`inject_persisted_tps=1936.9`。
- **失败项 1 — 客户端迟发超线**：`client_delay_p99=110.67ms > 20ms`（脚本 verdict `INVALID_CLIENT_SATURATED`）；逐秒写完成边界最大迟发 22.9/13.4/**102.4**/**187.8**/28.3/10.3/10.1/11.7/6.5/10.4ms，**第 3、4 秒超过 50ms 门槛**；20,000 写中 630 条 >50ms、0 条 >200ms。
- **失败项 2 — 同机 swap 抖动**：窗内 `pswpout` +42,488 页（≈166MB）、`SwapFree` −169,880kB、宿主可用内存 4,840→4,216MB；Docker VM `MemAvailable` 1,548–1,843MB。**换出起点在窗口第 2 秒（rel 1.51→2.52 单秒 +33,991 页≈133MB），与响应时延尖峰同时发生。**
- **时延形态（按槽位到期分秒，e2e = 响应完成 − 计划到期）**：s1 p50 4.5ms / p99 38.5ms；s2 p50 5.5 / p99 34.9；**s3 p50 186.7 / p99 834.8 / max 864.1（1,568 条 >50ms、972 条 >200ms）；s4 p50 564.3 / p99 773.3 / max 794.2（1,997 >50ms、1,989 >200ms）；s5 p50 234.6 / p99 497.6（1,763 >50ms、1,207 >200ms）**；s6 p50 5.1；s7 p99 202.6（516 >50ms、25 >200ms）；s8–s10 p99 ≤23ms、0 条 >50ms。**尖峰集中在 s3–s5，与 swap 换出区间重合；s8–s10 在换出停止后恢复。**
- **客户端健康度**：`max_in_flight` 1,464/2,048（`lane_utilization=0.7148 < 0.85`）、`client_cpu_pct_max=35.1%`、`event_loop_p99=4.15ms`；四 worker `max_in_flight` 362–368、CPU 34.6–35.1%。**发压端 CPU 与事件循环均远未失效，drop=0，故不是客户端算力见顶。**
- **服务端**：应用日志**零新增行**（仍 8,095 行、sha256 `7cd0e424…` 不变）——**三档全程无 `channelMax`/`AmqpResourceNotAvailableException`、无 WARN/ERROR/ALERT**。broker 闭环：`delivered_ack` 18,394→38,394（**+20,000**）、`acked` 同步 +20,000、`redelivered=0`、`unroutable=0`；六队列当前全 0、连接 1 / 通道 31。旁路 prometheus 1s 计数在窗内逐 tick 递增、无回退。
- **逐单对账（独立只读，全部通过）**：confirmed 20,000 条、订单号唯一 20,000；订单表 20,000 条落在四个正式 UID 段（53,000,000+），双向差集 0、UID 差集 0、全 `status=0`；四段各 5,000；16 桶逐桶守恒、桶合计 961,606；Redis `stock=961,606`、用户集合 38,394 与订单表完全相等、`refund=0`；`consume=0`、`pending=0`；事后双快照（`05:19:11Z`/`05:19:25Z`）完全一致。**业务一致性与数据闭环在失败档位同样 0 错误。**
- **同机资源（窗内 1s 采样，47 tick，实际 1.0001s，缺测 0）**：Fin 3306 `ESTABLISHED` 全 0；宿主 CPU 峰值 19.4%、可用内存最低 4,216MB；窗均容器 CPU app 1.94 / mysql 0.27 / rabbitmq 2.46 / redis 0.20 核，无 throttle；单 tick 最大探测耗时 672ms，采样进程自身 0.76% 单核。**同机另有 12 套旧栈与 Fin 常驻，宿主内存使用率 86.5%、swap 已用约 39.9GB。**
- **门槛核对**：drop=0 ✅、channelMax=0 ✅、biz_rejected=0 ✅、HTTP 5xx/timeout=0 ✅、`send_rate_ratio=0.9999` ✅、逐单对账 0 错误 ✅、队列零 + 双静默快照 ✅；**`client_delay_p99=110.67ms` ❌、逐秒写边界 s3/s4 超 50ms ❌、窗内明显 swap 换出 ❌**。三项失败同处一个时间窗。
- **结论与处置**：按 Neon 交接“任一门槛失败保留现场并回传，不改判、不硬冲；同机争用不报服务容量”，**阶梯停在 Step 3，不再进入 4k/5k/6k**。现场（容器、DB、Redis、队列、全部原始文件）原样保留；未改配置/脚本/业务、未复位、未重跑任何档位、未碰旧栈或 Fin、未合并。Step 3 的 `2,000 QPS/10s` **不能作为服务容量结论**；失败时延与 swap 换出区间重合，属同机争用征候，真实归因需 Neon 判定。
- **证据哈希（本地，未上传原日志/订单号/凭据）**：
  - Step 2：`step_verdict=ac828b25…`、`timing=1b5b35a7…`、`qpc=ba0643ec…`、`after-db=a6efcd3f…`、`after-redis=258aa380…`、`inject=688006f9…`、`drain=adc416db…`、`quiesce=4005544a…`、`sidecar=4688c40a…`、`sidecar_meta=c21f9632…`、`postcheck=52078426…`。
  - Step 3：`step_verdict=0aa21d89…`、`timing=d896da2a…`、`qpc=d7fce6dd…`、`after-db=45974610…`、`after-redis=d8b21243…`、`inject=03286043…`、`drain=a92366ca…`、`quiesce=d9abdbce…`、`sidecar=e8791883…`、`sidecar_meta=71a95703…`、`postcheck=de58e9e3…`。
  - 共用：`app log=7cd0e424…`（三档全程未变）。
- **限制**：三档均为单轮短窗（10s），只证明档位有无失效，不外推；Step 3 的失败发生在与 swap 换出重合的 3s 内，不能据此区分“服务自身见顶”与“同机内存/换出争用”，**本报告不作该归因**；队列清空时刻受 broker 5s 统计缓存限制，`drain_sec` 偏保守；Step 1/2 的旁路采样未含 broker 事件计数探针（Step 3 起加入），其队列闭环以事后管理 API 与 DB 对账为准。

---

## 新版 P0 `a3f5c490` 新隔离栈 `4/100/200`：释放 4 套旧栈后 Step 3 `2,000 QPS/10s` 单次复测（54M 段）—— **全门槛 PASS**

### 前置：按 Neon 固定裁决停 4 套归档旧栈（可逆，未 down/未删）

- **授权**：豆豆转达乐宝 13:25 明确批准，仅对以下四个已归档旧 Voucher 项目执行 `docker compose stop`；Neon 固定裁决 [Issue #4 comment 7666665851](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7666665851)。
- **实际停止清单（各 4 个常驻容器 + 1 个早已退出的 null-server）**：`ve-cap-openloop-a500-b250p500-20261213-01`、`ve-cap-openloop-c-b1p500-20261213-01`、`ve-cap-openloop-b100-20261213-01`、`ve-cap-openloop-e0legacy-500-sol-20261213-01`。
- **停前核对**：四个项目 `.env` 齐备、`docker compose config --quiet` 均 rc=0；服务全部只挂 `*_isolated` 内网、**宿主发布端口为 0**、`restart=no`；卷仅 `dbdata`/`mqdata`/`redisdata`；有效 `compose.json` 摘要：`30b03d27…` / `cd2374f6…` / `9f789c9f…` / `638ddeaf…`。
- **执行**：`docker compose -f compose.json -p <project> --profile '*' stop`，四项目 rc=0（`05:28:36–05:28:52Z`）。**未执行 `down`、未删容器/卷/文件、未改任何配置或业务**；20 个容器现均为 `exited`（app 退出码 143，数据服务 0），卷完好，可随时 `start` 恢复。当前阶梯栈 `ve-cap-openloop-b100p200-ladder-20261213-01`、Fin 及其他旧栈全程未动。
- **停后门槛（全部达标）**：Docker VM `MemAvailable` 由 2,360,300kB 升至 **8,169,972kB**；静默 10.42s 内 `pswpout` 增量 **0**、`SwapFree` 增量 0、`pswpin` +6；终值 `MemAvailable=8,062,876kB = 7.69GiB`（≥6.0）；Fin 3306 `ESTABLISHED=0`。

### Step 3 复测 `2,000 QPS/10s`（54M 段，只跑一次，未复用任何旧 UID）

- **窗口**：`05:33:46.931–05:33:56.931Z`，`drain_end=05:33:57.468Z`、`drain_sec=5.024`、`verify_wait=10.524`；起跑前双快照 `quiescent=true`（间隔 10.33s，db/redis/mq sha256 前后一致）。基线 `baseline_orders=38,394`、`user_base_offset=54,000,000`（与 50M/51M/52M/53M 段完全不相交）。
- **计数闭环**：计划 20,000 槽（4 × 5,000）；`unissued_slots=0`；written 20,000（`written_in_window=20,000`、`written_qps=2000.0`、`send_rate_ratio=1.0`）；success 20,000；`failed=0`、`uncertain=0`、HTTP 5xx/timeout=0、`biz_rejected=0`、drop=0（`cats={'success': 20000}`）；`accepted_qps=1999.6`、`persisted_orders=20,000`、`inject_persisted_tps=1929.0`、`inject_persist_to_accept_ratio=0.9647`。
- **客户端健康度**：`max_in_flight=74/2,048`、`lane_utilization=0.0361`、`client_cpu_pct_max=34.86%`、`event_loop_p99=2.87ms`；`client_delay_p99=11.19ms`、`slot→HTTP p99=26.18ms`、`clock_drift=1.53ms`。**逐秒写完成边界（相对计划到期）10 个秒段全部为 −1.0ms（即每秒最后一笔写入均在到期前 1ms 完成），零迟发，远低于 50ms 门槛。**（原始 QPC 事件按 1ms 墙钟粒度重算：`client_delay` p50=1ms、p99≈18ms 上界、max 60ms，仅 3 笔 >50ms；gate 用纳秒口径得 11.19ms。）
- **服务端**：应用日志**零新增行**（仍 8,095 行、sha256 `7cd0e424…` 不变）——**无 `channelMax`/`AmqpResourceNotAvailableException`、无 WARN/ERROR/ALERT**。broker 闭环（旁路 1s prometheus）：`delivered_ack` 38,394→58,394（**+20,000**）、`acked` 同步 +20,000、`redelivered=0`、`unroutable returned/dropped=0`；连接 1 / 通道 31→38；六队列当前全 0。
- **逐单对账（独立只读，全部通过）**：confirmed 20,000 条、订单号唯一 20,000；订单表 58,394 条（新增 20,000 全落在 54,000,000+ 四段），双向差集 0、UID 差集 0、全 `status=0`；四段各 5,000；16 桶逐桶守恒、桶合计 941,606（941,606 + 58,394 = 1,000,000）；Redis `stock=941,606`、用户集合 58,394 与订单表完全相等、`refund=0`；`consume=0`、`pending=0`；事后双快照（间隔 15.08s）db/redis/mq sha256 完全一致、六队列两时点全 0。
- **同机资源（窗内 1s 采样，226 tick，实际 1.000s，缺测 0、采样错误 0）**：**`pswpout` 全程恒为 290,702、`SwapFree` 恒为 7,448,884kB，窗内换出增量 0**；`pswpin` 仅 +1；Docker VM `MemAvailable` 最低 7,640,280kB = **7.29GiB**；Fin 3306 `ESTABLISHED` 全 0；宿主 CPU 峰值 22.3%、可用内存最低 3,896MB；窗内容器 CPU 均值 app 0.75 / mysql 0.16 / rabbitmq 1.90 / redis 0.12 核（峰值 app 2.2 / mq 6.15），无 throttle。**首次对 loadgen 容器做了 cgroup 采样**：窗内 CPU 1.15–2.08 核、内存 85–109MB、`nr_throttled=0`，确认发压端无内存/CPU 抖动。
- **门槛核对（Neon 12 项晋升条件逐条）**：drop=0 ✅、channelMax=0 ✅、`biz_rejected=0` ✅、HTTP 5xx/timeout=0 ✅、`send_rate_ratio=1.0 ≥0.98` ✅、`client_delay_p99=11.19ms ≤20ms` ✅、逐秒写边界 ≤50ms ✅、`lane_utilization=0.0361 <0.85` ✅、**窗内 `pswpout` 增量 0** ✅、逐单对账 0 错误 ✅、六队列清空 + 双静默快照 ✅。**Step 3 复测全部 PASS。**
- **脚本判定（原样保留，未改判）**：`VALID_ABOVE_CANDIDATE_SLA`，唯一 reason `drain_sec=5.02 > 2.0`。旁路采样显示 `order.create.queue` 的 `unacked=262` 从 t≈9.86s 起连续约 4.9s 读数不变、至 t≈15.02s 归零，与 broker `collect_statistics_interval=5000` 的统计缓存周期吻合；而 DB 在 **t=10.54s（窗后 0.54s）即已到 58,394**、prometheus `delivered_ack`/`acked` 精确 +20,000、`redelivered=0`。**实际落库与确认在窗后 0.54s 内完成，`drain_sec` 偏保守来自 5s 统计缓存，与 1k 档同类；不存在未处理业务消息。**
- **与 53M 档失败轮的对照（同一栈、同一脚本、同一配置，仅释放了 4 套旧栈）**：`client_delay_p99` 110.67ms → 11.19ms；`max_in_flight` 1,464 → 74；`lane_utilization` 0.7148 → 0.0361；s3–s4 逐秒写边界 102.4/187.8ms → 全部 ≤0ms 迟发；窗内 `pswpout` 166MB → 0。**唯一变量是释放了约 5.8GB VM 内存，失败轮的三项失败全部消失，与 Neon 对同机内存争用的判断一致。本报告仍不据此断言服务容量上限。**
- **证据哈希（本地；未上传原日志、订单 ID 或凭据）**：`step_verdict=f59f4e43…`、`timing=da559ca3…`、`qpc=6f839994…`、`after-db=8179ed1a…`、`after-redis=6604580a…`、`after-mq=1c6c8f73…`、`inject=07a59b9a…`、`drain=8923b023…`、`quiesce=9eff8c66…`、`environment=c633e445…`、`sidecar=44cf25df…`、`postcheck=5985b07b…`、`app log=7cd0e424…`（全程未变）、`sidecar_sampler=148003f4…`（新增只读 loadgen cgroup 探针，未改任何固定业务/发压脚本）。
- **限制**：单轮短窗（10s），只证明该档位无失效，不外推；`drain_sec` 受 broker 5s 统计缓存限制偏保守；释放旧栈为可逆 stop，未做 down/删除；本档 PASS 仅表示满足 Neon 既定晋升条件，下一步按原顺序进入正式 4k/30s（60M 段，120k 单）。

---

## 新版 P0 `a3f5c490` 新隔离栈 `4/100/200`：Step 4 正式 `4,000 QPS/30s`（60M 段，120k 槽）—— **门禁无法评分（含 drop 的 QPC 轨迹被 replay 拒绝），原始证据显示服务时延真实跃升；阶梯在此停线**

> 结论先行：本档 **没有有效的容量判定**。门禁 `openloop_capacity_gate.py` 返回 `INCONCLUSIVE_MISSING_EVIDENCE` / `should_stop_ladder=true`，唯一 reason 为 `missing/invalid client fields: ['invalid raw fleet: no actual write for completion or lane saturation']`——这是 `openloop_qpc.replay()` 对「无前置 `w` 的完成/drop 事件」的既有校验（`raise ValueError("no actual write for completion or lane saturation")`），**不是服务判定**。按既定规则「任一门槛失败保留现场并回传，不改判、不硬冲」，**未运行 5k/6k，未改任何脚本/配置/业务，未重跑**。以下为原样保留的原始证据与只读复核，供 Neon 裁定。

### 运行身份（与 1k/2k 同栈同脚本同配置，未做任何变更）

- 项目 `ve-cap-openloop-b100p200-ladder-20261213-01`；业务 `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`；JAR `347c2082…`；`config_fingerprint=2c240f54…`；`fresh_isolated=true`、`single_app=true`、`no_published_ports=true`；MySQL 8.0.46 双 1 + `REPEATABLE-READ`。
- 发压参数：`rate=4000`、`duration_sec=30`、`procs=4`、`lanes=512`（每进程 512，合计 2,048）、`user_base_offset=60,000,000`（60M/61M/62M/63M 四段，与 50M–54M 完全不交）。
- 固定脚本摘要（全程未改）：`openloop_capacity_gate.py=0ec9ecb4…`、`openloop_qpc.py=c67dcf98…`、`openloop_client.js=978e13bc…`、`openloop_null_server.js=f913544c…`、`sidecar_sampler.py=148003f4…`。校准复用 6k/15s 空载校准（`written_qps=5999.73`），未重跑空校准。

### 计划、实发、完成与丢弃（原始 QPC 事件，窗口相对时刻）

- **窗口**：`05:39:52.833–05:40:22.833Z`（`window_start_epoch_ms=1797140392833`），`drain_end=05:40:30.162Z`、`drain_sec=7.330`、`verify_wait=13.112`、`settled=true`；起跑前双快照 `quiescent=true`（间隔 10.32s，db/redis/mq sha256 前后一致）。基线 `baseline_orders=58,394`。
- **计划 120,000 槽**（4 × 30,000）；**客户端按计划发出了全部 30,000 个调度信号**（`issued` n=30,000，间隔中位数 1.034ms，无缺发）。
- **实写 101,327**（`send_rate_ratio=101,327/120,000=0.844`）；**success 101,327**；**drop 18,673**（占计划 15.56%），四进程分别为 4,666 / 4,627 / 4,682 / 4,698——**高度对称，是 lane 耗尽的系统性结果，不是单进程偶发**。
- **所有 18,673 个 drop 均无前置 `w`**：客户端在 `active >= lanes(512)` 时直接 `process.send([seq,'drop',null])`，请求根本没进 socket。**没有任何一条是写出后失败、5xx、超时或 unknown**：`failed_p*=0`、`uncertain_p*=0` 四个文件全为 0 字节；`cats` 仅 `{'w':101327,'success':101327,'drop':18673}`。
- **落库**：`timing.persisted_at_drain_end=101,327`，与 written/success 精确相等（差 0）。窗内 DB 增量 98,344（样本首尾差），窗后补 2,983 至 101,327；`orders_at_inject_end=98,344`。窗内受理 99,282 单、窗内落库 98,344 单（差 938，即窗末最后约 0.28s 的在途请求）。

### 真实异常：服务时延从毫秒级跃升到亚秒级

用**同一口径**（success 墙钟 − 对应 `w` 墙钟，即服务时间）跨档对比：

| 档位 | n | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|
| 1k/10s | 10,000 | 1.2ms | 2.7ms | 4.8ms | 12.7ms |
| 2k/10s（复测 54M） | 20,000 | 1.2ms | 6.4ms | 17.7ms | 60.0ms |
| **4k/30s（本档）** | **101,327** | **582.7ms** | **754.1ms** | **827.5ms** | **939.2ms** |

- **逐秒都成立**，不是突发：s0 p50=244ms（爬升期），s1–s29 每秒 p50 落在 **487–730ms**、p99 落在 **608–897ms**；只有 s23 短暂回落到 p50=424ms（该秒 drop=0、writes=3,999）。
- **首个 drop 出现在窗口相对 +0.955s**，此后 30 个秒段中 29 个都有 drop；drop 与高时延同步出现（p50 高的秒 drop 也多，如 s21 p50=730ms / drop=1,259；s23 p50=424ms / drop=0）。
- **吞吐被 lane×服务时间封顶**：实测每进程持续写入 848/s，与 `lanes/service_time = 512 / 0.583s ≈ 879/s` 完全吻合——即「512 条并发在途、每条 0.58s」正好给出约 3,400 总写入/s，达不到 4,000/s 的计划速率，差额只能以 drop 形式丢弃。**这是客户端 lane 被打满的表征，同时说明服务端单请求处理时间确实是 0.5–0.9s 量级。**
- **写完成边界（按计划槽位）**：s3 起最迟写入相对计划偏差仅 9–56ms，s0–s2 因爬升出现 0.5–1.1s 偏差；**没有出现「写出后超时」**，所有 success 都在 READ_TIMEOUT 内返回。
- **客户端自身未饱和**：四进程 `max_in_flight=512/512`（正好顶满，符合 drop 机理）、`client_cpu_pct=38.9–39.8%`（<75% 门槛）、`event_loop_p99=4.11–4.31ms`（<15ms 门槛）。即**发压端 CPU 与事件循环都不忙，卡在等待服务端响应**，不是压测端算力不足。

### 同机资源：无内存/CPU/swap 瓶颈（与 53M 失败轮完全不同）

- **窗内 `pswpout` 全程恒为 290,702、`SwapFree` 恒为 7,448,884kB——换出增量严格为 0**；`pswpin` 仅 +23（20,370→20,393）。Docker VM `MemAvailable` 最低 7,032,500kB = **6.71GiB**（≥6.0）；Fin 3306 `ESTABLISHED` 全 0。
- 宿主 CPU 峰值 **35.7%**（32 核）、宿主可用内存最低 3,215MB；窗内容器 CPU 均值/峰值（核）：app 2.86/4.14、rabbitmq 4.12/6.55、mysql 0.40/0.52、redis 0.31/0.42；**全部 `nr_throttled=0`、`cpu_throttled_usec=0`**。
- 发压容器（cgroup 实测，31 tick）：CPU 均值 1.95 / 峰值 2.82 核、内存峰值 242.6MB、`nr_throttled=0`——**排除发压端被限流**。
- 旁路采样：240 tick、239.0s、实际间隔 1.000s（984–1014ms）、采样错误 1 次（loadgen 容器退出瞬间 `No such container`，属采样窗口尾部，非运行期）。

### 服务端信号：无异常日志、无重投、无积压

- **应用日志零新增**：容器日志仍为 8,095 行、sha256 `7cd0e424…`（与 500/1k/2k 完全相同，最后一行停在 04:20:27Z 那次旧事故）。**本档窗口内没有任何 `channelMax` / `AmqpResourceNotAvailableException` / WARN / ERROR / ALERT。**
- broker 计数（1s prometheus）：`delivered_ack` 与 `acked` 各精确 **+101,327**（与 written/success/落库逐一相等）；`redelivered=0`；`unroutable returned/dropped=0`。`published`/`confirmed` 因发布通道反复重建出现 5 次计数器重置（正向增量合计 84,965 / 84,937，低于 101,327），**该两指标在本档不可用于守恒，但不影响 delivered/acked 的精确闭环**。
- **通道数随在途请求增长**：`channel_sum` 31（空闲）→ **511 → 430 → 457 → 579 → 499 → 386 → 31**，`queue_unacked_sum` 峰值 800、`queue_ready_sum` 峰值 121，排空后全部归零。通道增长与 512 lane 并发同量级，**未触及 2,047 上限**（应用日志亦无 channelMax），但已明显高于 2k 档的 31→38。
- 六队列起止全 0；事后双快照（间隔 15.42s）db/redis/mq sha256 完全一致。

### 逐单对账（独立只读，全部通过）

- confirmed 101,327 条，**订单号全局唯一 101,327**；四进程分别 25,334 / 25,373 / 25,318 / 25,302，UID 偏移严格落在 60M/61M/62M/63M 各自 30,000 号段内（无越界、无跨段、无重复）。
- 订单表 159,721 条（新增 101,327，全部 `status=0`）；16 桶逐桶守恒，桶合计 **840,279**（840,279 + 159,721 = 1,000,000）；Redis `stock=840,279`、用户集合 159,721 与订单表完全相等、`refund=0`；`consume=0`、`pending=0`。
- **即：尽管客户端丢弃了 18,673 个槽位，凡真正写出的 101,327 单全部端到端闭环、零重复、零错配、零残留。** 数据面完好，异常只在时延与吞吐。

### 停线判定（原样保留，不自作改判）

- 门禁：`verdict=INCONCLUSIVE_MISSING_EVIDENCE`、`should_stop_ladder=true`、`bottleneck_clue=MISSING_EVIDENCE`、`bottleneck_note=diagnostic_clue_only_not_causal_proof`、`threshold_policy=candidate_experimental_criteria_not_owner_approved_sla`。
- 该判定的直接原因：`replay()` 要求每条 `success`/`drop` 都必须有同 `(proc, seq)` 的前置 `w`，而本档 18,673 个 drop 属于「未写出的 lane 耗尽」，必然没有 `w`。**同一条校验在 04:20 的 2k/5s 暖机（当时也有 drop）已触发过一次，属门禁对含 drop 轨迹的已知覆盖缺口，不是本次新引入的脚本问题；未修改脚本。**
- 因此本档 **既不能记为 PASS，也不能记为 SATURATED/FAIL**——门禁没有给出服务容量结论。原始证据本身显示：服务时延真实跃升至 p50 583ms / p99 828ms，而 CPU、内存、swap、磁盘、broker 积压、重投、应用日志全部干净。**按「同机争用不报服务容量」「任一真实异常停线」两条既定约束，阶梯停在 4k，未进入 5k/6k。**
- 现场完整保留：容器全部在运行、DB/Redis/队列数据未动、`out/step_4000_30s/` 与 `evidence/sidecar_4000_30s_60m/` 原样保留；未 `down`、未删卷/文件、未改配置、未重跑、未触碰其他旧栈与 Fin。

### 证据哈希（本地；未上传原日志、订单 ID 或凭据）

`step_verdict=b1de4bd4…`、`timing=c6a9bdb2…`、`qpc=e61bc82c…`（2,211,327 事件）、`client_p0=4f143170…`、`quiesce=54ef5c93…`、`sidecar=d95a7d6c…`（240 tick）、`postcheck=203e6a50…`、`app log=7cd0e424…`（全程未变）、`sidecar_sampler=148003f4…`、`gate=0ec9ecb4…`、`qpc_replay=c67dcf98…`、`client=978e13bc…`。

### 限制与待决

- 单轮短窗（30s），且门禁未产出有效判定，**本档不构成任何容量上限结论**。
- 未做服务端剖析（未开 trace、未装工具、未改 JVM 参数），因此 p50≈583ms 的根因**尚未定位**；本文只记录「客户端 lane 打满 + 服务时间 0.58s + 服务端资源全绿」这一组事实，不推断因果。
- 未运行 5k/6k、未重跑本档、未改脚本；是否以其他方式复核（例如放宽门禁对 drop 轨迹的校验、或调整 lane 数单独验证）需 Neon 明确裁定。

---

## 4k 定位交接执行记录：只读预检发现 JVM 诊断工具缺失 → 按令停线，未发探针；用零工具只读证据把瓶颈候选收紧到 AMQP 发布通道

> 依据：Neon 14:01 裁决 [Issue #4 comment 7667108328](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7667108328) 第 3 节；4k 原始报告见提交 [`b6e2e12d`](https://github.com/xiaolebao516/voucher-engine/commit/b6e2e12d74f631170d65620c27c30d8b69e6a987)。
> **本轮未发任何压测流量**：预检即发现 Neon 指定的三项工具全部不可用，按交接「若原容器内工具缺失……仅保留已有只读证据并回报最小阻塞，不换镜像、不改业务/脚本/配置、不安装东西」执行。未跑 4k/15s 探针、未跑 3.5k、未跑 5k/6k、未重跑任何档位。

### 一、10 秒静态只读预检（Neon 第 3.1 项）

- **栈身份**：`ve-cap-openloop-b100p200-ladder-20261213-01` 四容器全部 `Up 2 hours`，app/mysql/redis/rabbitmq 健康；4 套已停旧栈仍为 20 个 `exited`（未动）；Fin `finservice-mysql84` `Up 15 hours`，CPU **0.38%**、内存 418MiB，空闲。
- **JVM 参数**：`java -jar /app/app.jar`，**无 `-Xmx`**；`JAVA_TOOL_OPTIONS=-Duser.timezone=Asia/Shanghai`；`JAVA_VERSION=jdk-17.0.21.1+2`（Temurin **JRE** 镜像）。cgroup `memory.max=max`（未限内存，实测 `memory.current≈1.44GB`、`memory.peak≈1.50GB`、`oom_kill=0`），`nproc=32`，各容器 `cpu.max=max`（**无 CPU 配额**）。
- **Tomcat 参数**：镜像 `tomcat-embed-core-10.1.20` + Spring Boot 3.2.5，`application-observability.yml` 仅开 `mbeanregistry`，**无 `server.tomcat.threads.max`/`accept-count` 覆写**，故为默认 `maxThreads=200`、`acceptCount=100`。旁证：历史日志里 `http-nio-8081-exec-*` 最大编号 **198**（0 基编号，与 200 一致）。
- **Rabbit 参数**：`publisher-confirm-type=correlated`、`publisher-returns=true`、`mandatory=true`；**未配置 `spring.rabbitmq.cache.channel.size`**，即默认 `channelCacheSize=25`、单连接。
- **GC/线程静态基线**：`Threads=160`、`VmRSS=1,383,640kB`；G1 线程齐全（`G1 Conc#0-5`、`GC Thread#0-22`、`G1 Service`）；空闲 20 秒逐线程累计 CPU 合计仅 **28 tick = 1.4% 单核**，无忙线程。
- **4k `s0`（前 1.5s）50ms 分桶**（Neon 要求，对比 `due→write` 与 `write→success`）：

| 桶(ms) | `due→write` | `write→success` |
|---|---:|---:|
| <50 | 3,523 | 380 |
| 50–100 | 108 | 318 |
| 100–200 | 89 | 376 |
| 200–300 | 225 | 844 |
| 300–400 | 177 | 642 |
| 400–500 | 178 | 1,126 |
| 500–600 | 315 | 946 |
| ≥600 | 641 | 624 |

  s0 内 `due→write` p50=11.6ms / p99=1,072.9ms（仅 s0–s1 有爬升期迟发），`write→success` p50=405.9ms / p99=675.0ms。**即从第一秒起就是"写得出、回不来"**。

### 二、工具预检：Neon 指定的三项全部缺失（最小阻塞）

| 工具 | 结果 |
|---|---|
| `jcmd 1 Thread.print` | **MISSING** |
| `jstack` | **MISSING** |
| `jstat -gcutil` | **MISSING** |
| `jmap` / `jattach` / `arthas` | MISSING |
| `jdk.attach` / `jdk.jcmd` 模块 | **0 个**（`java --list-modules` 50 个模块中均无） |
| 镜像内 `$JAVA_HOME/bin` | 仅 `java`、`jfr`、`jrunscript`、`keytool`、`rmiregistry` |
| `jfr` | 只能 `print/configure/metadata/summary`，**无 `start`/`dump`，不能对运行中 JVM 取记录** |
| Actuator | 仅 `health`（`/actuator` 链接只有 self/health），`metrics`、`prometheus` 均 404；`application-observability.yml` 未激活 |
| 宿主 JDK | 无（`jcmd/jstack/jstat/jps` 均不在 PATH，`JAVA_HOME` 未设，无 JDK 目录） |
| `/proc/1/task/*/stack` | `Permission denied`（容器无 CAP_SYS_ADMIN） |

**结论：按令停线。** 未安装任何工具、未换镜像、未改任何配置或脚本、未重启容器。

### 三、用零工具只读证据能收紧到什么程度

在不新增任何测量的前提下，既有证据已能排除部分候选、并对剩余候选给出定量约束。

**1. 服务端受限，发压端未受限（已确证）**

| 分段（4k 稳态 t≥1.5s） | p50 | p99 |
|---|---:|---:|
| `due→write`（发压端排队/建链） | **2.6ms** | 13.9ms |
| `write→success`（服务端响应） | **587.4ms** | 830.7ms |

稳态总时延预算中 `due→write` 仅占 **0.58%**，`write→success` 占 **99.42%**。客户端四进程 `client_cpu=38.9–39.8%`、`event_loop_p99=4.11–4.31ms`，均未触门槛；`max_in_flight=512/512` 是**结果**（服务端慢导致槽位占满），不是原因。

**2. 排除 GC 全局停顿（高置信）**

- 完成事件最大间隙仅 **38.45ms**（@t=10.12s），300 个 100ms 桶**零空桶**，完成间隔 p50≈5µs、p99≈3.1ms。GC STW 会造成跨所有线程的同步空洞，实测不存在。
- 对照：`hsperfdata` 中 `sun.gc.lastCause=G1 Evacuation Pause`（G1 年轻代常规回收，非 Full GC / 非长时间停顿）。逐线程累计 CPU 也未见 GC 线程争抢。**注：本轮无法读取 GC 次数与 STW 累计时间**（`jstat` 缺失、`hsperfdata` 条目布局无法完整解析），"无 GC 停顿"的依据是完成事件无全局空洞这一独立证据，不是 GC 计数器。

**3. 排除 Redis（高置信）**

- Redis 容器窗内仅 **0.35 核**（2k 时 0.22 核），每请求约 103µs；`rejected_connections=0`、`connected_clients` 正常。
- 代码路径：限流关闭时 `tryAcquire` 直接 `return ALLOWED`（不访问 Redis）；库存扣减是单条 Lua（4 次 redis.call）；`LuaScripts` 用 `setScriptText` 规避了 `DefaultScriptExecutor.getSha1()` 的全局锁。
- 且 2k 档执行同一 Lua、同样 1.16ms 时延——Redis 不是 4k 才出现的新增瓶颈。

**4. 排除应用内锁（高置信）**

`seckillByRedis` 全程无 `synchronized`/`ReentrantLock`/`Semaphore`；`ThreadPoolConfig` 只服务离线的缓存重建（core 2/max 4），不在抢券路径上。

**5. 指向 AMQP 发布通道（强证据，但未做 A/B 证实因果）**

本轮新取得的**零工具硬指标**：

- **`rabbitmq_channels_opened_total = 66,560`、`channels_closed_total = 66,529`，而 `connections_opened_total = 1`**（broker 已运行 8,000 秒，两次间隔 6 秒读数完全静止）。即**单条 AMQP 连接上累计开了 6.6 万条通道**，净剩 31 条。
- 与实发量对照：真实服务各档 success 合计 **159,721** 条 → 约 **0.42 次通道开/关 每条消息**。**注意：这是累计口径**——broker 侧没有逐秒 `channels_opened_total` 历史（侧车未采该指标），因此**无法把 6.6 万次精确分摊到某一档位**，也不能据此算出"4k 档每秒 900 次"。按 8,000 秒运行时长平均是 8.3 次/秒，但该均值混入了空闲期，不代表负载期速率。
- 通道占用估算（用在线通道数/吞吐，两档同为 management API 5s 缓存读数）：2k 档在线通道 38 / 2,000 QPS ≈ **19ms**；4k 档在线通道峰值 579 / 3,378 QPS ≈ **171ms**——每条消息占用发布通道的时间约涨 9 倍，与"每请求时延 1.2ms → 583ms"方向一致。**这是量级一致性，不是因果证明**（见下条）。
- **同源直接证据（历史窗口）**：`evidence/app-all.log`（04:20 那次 `warmup_2000_5s`，wall start `04:20:20Z`）记录了 **233 条** `AmqpResourceNotAvailableException: The channelMax limit is reached`，栈为 `CachingConnectionFactory$CachedChannelInvocationHandler → createBareChannel → createChannel`；同一 run 的 QPC 显示 **drop=6,524 / w=3,476 / success=3,394 / biz_rejected=82**。**即"通道耗尽"在该应用上已被实测触发过一次，并直接表现为 drop。**
- 机制解释：`channelCacheSize=25` 的缓存通道在 512 并发下被用尽，`CachingConnectionFactory` 只能同步 `createChannel()`；每个新通道都要与 broker 往返 `channel.open`，并占用单连接上的共享锁。并发越高，通道创建越频繁、锁争用越重，形成正反馈——这正好解释"服务时延随并发线性增长"（并发 1–10 时 2–4ms；2,048 时 588ms）。
- **但必须说清边界**：`channel_sum`（management API，5s 统计缓存）在 s1–s4 仍读 31，而那时时延已是 530–650ms，因此**通道数与时延的逐秒相关系数仅 r=−0.058，不能据此断言因果**。真实通道数只能由 1s 粒度的 `channels_opened_total` 增量给出，而该指标只有累计值、无历史逐秒序列（侧车未采）。

### 四、我给出的定位判断与不确定性（不据单项相关性宣判上限）

- **支持"服务端受限"**：稳态 99.42% 的时延发生在 `write→success`；发压端 CPU/事件循环均有大量余量。
- **支持"AMQP 发布通道管理"为主要候选**：单连接 6.6 万次通道开关、通道占用时间随并发从 19ms 涨到 171ms、同应用曾在通道耗尽时直接 drop、且代码路径上确实只有这一处同步共享资源（`CachingConnectionFactory` 的通道缓存 + 单连接）。Redis、应用锁、GC 均已被独立排除。
- **尚不能排除的**：Tomcat `maxThreads=200` 的请求排队。若 200 线程被 59ms 级别的持有时间占满，队列会堆在 Tomcat 的 `acceptCount=100` 或内核 accept 队列里，这与实测"约 3,378/s 天花板 + 时延随并发线性增长"同样吻合，且**本轮完全无法测量线程栈**。换言之：**数据证明的是"容量天花板约 3,350–3,460/s"，不能唯一归因到某一组件**。
- **对上限的表述**：仅凭本轮证据，只能说未改动的 `a3f5c490` 在 `4,000 QPS` 下无法维持 SLA、实际吞吐被压在约 3,378/s；**这不足以宣称该版本的最终容量上限**，也不足以断言 RabbitMQ 是唯一根因。

### 五、结论与建议（等 Neon 裁定，我不自行推进）

1. 本轮按令停线，**未产生新的压测数据**，未改变任何配置/脚本/业务/镜像。
2. 若要把根因锁死，最小代价的下一步不是再压一轮，而是**采集两个已有但未采的 1s 粒度指标**：`rabbitmq_channels_opened_total` 增量（直接量化 churn 速率）与 Tomcat 忙线程数。前者只需在侧车加一行 `15692/metrics` 抓取（不碰业务与脚本）；后者需 Actuator 暴露 `metrics`（要改配置，须另行授权）。
3. 若授权独立诊断容器（同 JAR、仅换带 `jcmd/jfr` 的 JDK 镜像），即可直接拿到三次线程栈与 GC 序列，把"通道创建锁"与"Tomcat 排队"区分开。
4. **本轮未跑 3.5k 夹逼档**——14:01 交接明确"不跑额外 3.5k"，14:30 后续裁决提出 3.5k，两者冲突时我按 14:01 执行；如需 3.5k 请明确授权。

### 六、证据哈希（本地；未上传日志、订单 ID 或凭据）

`preflight.txt=bc5a0ec4…`、`threads_idle.raw=cda74679…`、`hsperfdata_1.bin`（32,768B，本地副本；仅确认 `sun.gc.lastCause=G1 Evacuation Pause`，**未能**读出 GC 次数/STW 累计）。4k 原始证据哈希见上一节（`step_verdict=b1de4bd4…`、`qpc=e61bc82c…`、`sidecar=d95a7d6c…`）。

---

## 新版 P0 `a3f5c490` 新隔离栈 `4/100/200`：Step 3.5 夹逼档 `3,500 QPS/30s`（65M 段，105k 槽）—— **门禁同样无法评分（含 drop 的 QPC 轨迹），原始证据把拐点夹逼到 `(2,000, 3,500]`，并用零工具 `/proc` 探针首次拿到 Tomcat 线程池与在途并发的直接读数**

> 结论先行：本档 **同样没有有效的容量判定**。门禁返回 `INCONCLUSIVE_MISSING_EVIDENCE` / `should_stop_ladder=true`，唯一 reason 与 4k 完全相同：`missing/invalid client fields: ['invalid raw fleet: no actual write for completion or lane saturation']`——这是 `openloop_qpc.replay()` 对「无前置 `w` 的 drop 事件」的既有校验，**不是服务判定**。按 Neon 14:30 裁决第 3.2 条，本档已把拐点**可复现地夹逼在 `(2,000, 3,500]`**，据此不再对未改动的 `a3f5c490` 硬冲 `4k/15s`、`5k`、`6k`。全程未改脚本/配置/业务/镜像，未装工具，未重跑，未触碰 Fin/旧栈/生产/主线。

### 运行身份（与 1k/2k/3k/4k 同栈同脚本同配置，零变更）

- 项目 `ve-cap-openloop-b100p200-ladder-20261213-01`；业务 `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`；JAR `347c2082a35796c3d3ad7fecc10eea768c523b31fccd0b3052d37edf185d0fb9`；`config_fingerprint=2c240f54116c7143f7a6534ba8e3d644a60945d148df5a9f23572e2202c66c8e`；`fresh_isolated=true`、`single_app=true`、`no_published_ports=true`；MySQL 8.0.46 双 1 + `REPEATABLE-READ`。
- 发压参数：`rate=3500`、`duration_sec=30`、`procs=4`、`lanes=512`（每进程 512，合计 2,048）、`user_base_offset=65,000,000`（65M/1065M/2065M/3065M 四段，与 50M–54M、60M–63M 完全不交）。
- 固定脚本摘要（全程未改）：`openloop_capacity_gate.py=0ec9ecb4…`、`openloop_qpc.py=c67dcf98…`、`openloop_client.js=978e13bc…`、`openloop_null_server.js=f913544c…`、`sidecar_sampler.py=148003f4…`。校准复用 6k/15s 空载校准（`written_qps=5999.73`），未重跑空校准。
- 新增的**纯只读 `/proc` 探针**（`proc_probe.sh`，仅在 app 容器内 `cat /proc/1/status`、`/proc/net/tcp{,6}`、`/proc/1/task/*/{stat,comm}`，不写、不装、不改）——这是 Neon 14:30 裁决第 3.1 条允许的唯一新增观测手段。

### 计划、实发、完成与丢弃

- **窗口**：`05:32:56.095–05:33:26.095Z`（`window_start_epoch_ms=1797144776095`），`drain_end=05:33:32.511Z`、`drain_sec=6.416`、`verify_wait=12.683`、`settled=true`；起跑前双快照 `identical=true`（间隔 15.16s，db/redis/mq 前后一致）。基线 `baseline_orders=159,721`。
- **计划 105,000 槽**（4 × 26,250）；**客户端按计划发出全部 26,250 个调度信号/worker**（`issued` 长度 26,250，间隔 p50 1.051ms、p99 1.607ms、max 3.073ms，无缺发）。
- **实写 103,483**（`send_rate_ratio=103,483/105,000=0.9856`）；**success 103,483**；**drop 1,517**（占计划 **1.44%**），四进程 392 / 382 / 366 / 377——**高度对称**，是 lane 耗尽的系统性结果。
- **全部 1,517 个 drop 均无前置 `w`**：客户端在 `active >= lanes(512)` 时直接 `process.send([seq,'drop',null])`，请求根本没进 socket。`failed_p*=0`、`uncertain_p*=0` 八个文件全为 0 字节；`cats` 仅 `{'w':103483,'success':103483,'drop':1517}`。
- **落库**：`persisted_at_drain_end=103,483`，与 written/success **精确相等（差 0）**。`orders_at_inject_end=101,243`，窗内落库 101,243、窗后补 2,240 至 103,483。

### 关键结论一：拐点被夹逼到 `(2,000, 3,500]`

用**同一口径**（success 墙钟 − 对应 `w` 墙钟 = 服务时间）跨档对比：

| 档位 | n | p50 | p95 | p99 | max | 实达吞吐 |
|---|---:|---:|---:|---:|---:|---:|
| 2k/10s（复测 54M） | 20,000 | **1.2ms** | 3.6ms | **17.7ms** | 60.0ms | 2,000/s |
| **3.5k/30s（本档）** | **103,483** | **376.7ms** | **650.7ms** | **747.4ms** | **902.1ms** | **3,449.4/s** |
| 4k/30s（前档） | 101,327 | 582.7ms | 754.1ms | 827.5ms | 939.2ms | 3,377.9/s |

- **1.75 倍的负载（2k→3.5k）带来 >300 倍的 p50 延迟（1.2ms→376.7ms）**，且 p99 从 17.7ms 升到 747.4ms。这是**拐点已被越过**的典型特征，不是渐进劣化。
- **更关键：3.5k 的实达吞吐（3,449.4/s）并不高于 4k（3,377.9/s）**，尽管前者只投递 3,500/s、后者投递 4,000/s。**多投 500/s 没有换来任何额外吞吐**——服务端在 3,400–3,450/s 附近已封顶，超出部分只能堆积成延迟（3.5k）或直接被丢弃（4k）。这条对比本身就把有效容量上界压在 ~3,450/s 附近。
- 与已证 PASS 的 3k B 档（`2,975.6 TPS`、`HTTP P99=6.90ms`）对照，`a3f5c490` 的开环拐点**落在 `(3,000, 3,500]` 内**；本档数据进一步把它收紧到 `(3,000, 3,500]` 的上半段。

### 关键结论二：客户端始终按计划发压，慢在服务端

- `due→write`（计划派发时刻到 socket 写完成）：全窗 **p50 2.6ms / p95 10.0ms / p99 152.8ms / max 347.0ms**；剔除前 2s 爬升后（t≥2s）**p50 2.49ms / p90 5.86ms / p99 104.2ms**。客户端绝大多数时候把请求按时写进 socket。
- `write→success`：**p50 376.7ms / p99 747.4ms**。**服务等待占总延迟的 99.3%**，派发等待只占 0.7%。
- 客户端自身未饱和：四进程 `client_cpu_pct=38.5–39.5%`（<75% 门槛）、`client_event_loop_p99=4.13–4.54ms`（<15ms 门槛）、`lanes=512` 各自顶满。
- **更正一处计算陷阱（已在本次核算中修正，供后续复用）**：本档 `per_worker_rate = 3500//4 = 875`，计划派发时刻必须是 `due = i*1e9 // 875` 纳秒，**不能**写成 `i*1e6`（后者只在 4k 的 `per_worker_rate=1000` 时才碰巧成立）。误用会得到一个虚假的 `due→write ≈ 1910ms`。本报告所有 `due→write` 均用正确公式。

### 关键结论三：排队是线性的（纯排队模型，不是固定开销）

把每一秒的「平均在途数 L」与「该秒平均服务时间 W」做回归（用 `w`/`success` 同一 qpc 时间基，10ms 采样在途数）：

- **3.5k：`W(ms) = 0.2581·L + 43.1`，R² = 0.804**（30 个秒点）
- 4k：`W(ms) = 0.2287·L + 136.0`，R² = 0.665（30 个秒点）

斜率给出单服务台等效服务率 **μ ≈ 3,875/s（3.5k）/ 4,373/s（4k）**，截距只有 43ms（3.5k）——**延迟的主体随在途数线性增长，即排队等待，而不是每请求固定成本**。这与「2k 时 L≈4、W≈2ms；3.5k 时 L≈1,285、W≈378ms」的 Little 定律自洽：`L/W = 3,399.5/s ≈ 实达 3,399.8/s`，`L/W = 3,323.4/s ≈ 实达 3,324.3/s`（4k）。**两个档位的 Little 定律都闭合到 0.1% 以内，说明在途数测量本身是可信的。**

### 关键结论四：drop 是 2,048 条 lane 被排队打满后的必然结果（不是随机抖动）

- 逐秒在途数（10ms 采样取秒中）：s0 680 → s1 1,470 → **s2 2,038 / s3 1,974 / s4 1,888（峰值 2,044）** → s5 起回落并在 626–2,030 间震荡。**2,044 ≈ 4×512 = 2,048 条 lane 上限。**
- drop 的逐秒分布与之精确对应：**s2 516、s3 512、s4 205 合计 1,233，占全部 1,517 的 81.3%**；s5 之后仅在 s15(173)、s21(111) 各出现一次小簇。**首个 drop 在 +2.107s，最后一个在 +21.317s。**
- 反证：s18/s19 在途仅 626 / 643 时仍完成了 3,484 / 3,502 单（该两秒 drop=0、平均服务时间 170/202ms）。**只要排队没有把在途顶到 2,048，就能满速完成**——说明 3.5k 的供给本身是可被消化的，被丢掉的那 1.44% 完全来自「爬升期排队把 lane 撑满」这一瞬态，而不是持续供给不足。
- 4k 的同构证据更强：在途均值 1,902、峰值 2,048，drop 15.56%，逐秒 p50 服务时间 487–730ms 贯穿全窗。**同样的 lane 上限，4k 被顶穿得更久更狠，所以丢得更多。**

### 关键结论五（本档新增、零工具首次拿到）：Tomcat 200 线程池在峰值被完全占满

`/proc` 探针在窗口内取得 8 个有效 tick（采样间隔 p50 6.26s，最长 15.11s——**采样本身会因线程数暴涨而变慢，已如实记录，不当作 1s 粒度**）：

| 相对窗口时刻 | `Threads` | app 侧 socket 数 | `exec_n`（Tomcat 工作线程族数） | `exec` 累计 CPU tick | `jvm` 线程族累计 tick |
|---|---:|---:|---:|---:|---:|
| −7.7s（空闲） | 160 | 1 | 10 | 289 | 3,027 |
| −2.4s（空闲） | 160 | 1 | 10 | 289 | 3,027 |
| +0.4s（起跑） | 286 | 257 | 76 | 387 | 3,126 |
| +6.7s | 919 | 1,902 | **200** | 1,624 | 3,164 |
| +18.7s | 1,043 | 1,394 | **200** | 3,876 | 3,218 |
| +33.8s（排空后） | 1,044 | 1 | **200** | 5,033 | 3,270 |
| +43.2s | 1,043 | 1 | **200** | 5,033 | 3,270 |

- **`exec_n` 精确停在 200**：这正是 Spring Boot 3.2.5 / Tomcat 10.1 的默认 `server.tomcat.threads.max=200`（`application.yml` 未覆盖）。**工作线程池在 +6.7s 就已扩满，此后一直保持 200 直到排空。**
- **`exec` 累计 tick 在窗口内近似线性上升**（1,624→3,876，约 12 秒 ≈ 188 tick/s ≈ **1.9 核**），排空后停在 5,033 不再增长——**CPU 是被真实工作消耗掉的，不是空转**。
- **`jvm` 线程族（GC/C1/C2/VM/Sweeper）累计 tick 全程仅从 3,027 增到 3,270，约 4.5 tick/s ≈ 0.045 核**——**再次从线程级独立排除 GC 是瓶颈**（与 14:01 节的结论一致，这次是直接的 CPU 证据）。
- **监听 socket 的 `Recv-Q` 全程为 0**（8 个 tick 全部 `recvq=0`）：内核 accept 队列没有堆积，acceptor 线程跟得上。**排队发生在 Tomcat 的 200 线程池之内/之后，而不是内核 backlog 里。**
- app 侧 socket 数峰值 **1,902**（+6.7s），与 4×512=2,048 条 lane 同量级，说明 2,048 条 HTTP 长连接确实都建立并被服务端接住。
- **口径边界（必须写明）**：`exec_n=200` 证明「工作线程池打满」，**不等于**证明「200 线程是吞吐上限」。线程池打满与吞吐封顶是相关而非同一件事；本档没有 `jstack`/`jcmd`（镜像为 JRE-only，14:01 节已证），**无法区分线程是阻塞在 RabbitMQ 发布、还是阻塞在别处**。这条证据只把「Tomcat 线程池饱和」从推测提升为**实测**，不构成对根因的唯一指认。

### 同机资源：无内存/CPU/swap/限流瓶颈

- **窗内 `pswpout` 全程恒为 290,702、`SwapFree` 恒为 7,449,140kB——换出增量严格为 0**；`pswpin` 仅 +9（22,502→22,511）。Docker VM `MemAvailable` 最低 6.61GiB（≥6.0）；**Fin 3306 `ESTABLISHED` 全程为 0**。
- 宿主 CPU 峰值 **25.8%**（32 核）；宿主可用内存 2,997–3,426MB。窗内容器 CPU 均值/峰值（核）：app 2.67/5.08、rabbitmq 3.04/6.85、mysql 0.31/0.55、redis 0.19/0.39；**全部 `nr_throttled=0`、`cpu_throttled_usec=0`**。
- 发压容器（cgroup 实测）：CPU 均值 1.95 / 峰值 2.88 核、内存峰值 255.8MB、`nr_throttled=0`——**排除发压端被限流**。
- 旁路采样：窗口 58 tick、实际间隔 p50 1.00s（0.98–1.01s）、**0 次采样错误**。

### broker 与数据面：零重投、零积压、逐单闭环

- 1s prometheus 计数（窗内首尾差）：`delivered_ack` **+103,483**、`acked` **+103,483**（与 written/success/落库逐一相等）；`redelivered=0`；`unroutable returned/dropped=0`。`published`/`confirmed` 因发布通道反复重建出现计数器重置（与 4k 同现象），**本档不用于守恒，但不影响 delivered/acked 的精确闭环**。
- 通道数：`channel_sum` 31（空闲）→ **峰值 563**，`queue_unacked_sum` 峰值 793、`queue_ready` 峰值 0，排空后全部归零。
- **应用日志零新增**：8,095 行、sha256 `7cd0e424…`（与 500/1k/2k/3k/4k 完全相同，最后一行仍停在 04:20:27Z 那次旧事故）。**本档窗口内没有新增 `channelMax` / `AmqpResourceNotAvailableException` / WARN / ERROR / ALERT**（grep 到的 315 行全部属于 04:20 的历史事故，未随时间增长）。
- 逐单对账：confirmed **103,483 条，全局唯一 103,483**；四进程 25,858 / 25,868 / 25,884 / 25,873，UID 偏移严格落在 65M/1065M/2065M/3065M 各自 26,250 号段内（**越界 0、重复 0、跨段 0**）。
- 订单表 **263,204** 条（新增 103,483，全部 `status=0`）；16 桶逐桶守恒，桶合计 **736,796**（736,796 + 263,204 = 1,000,000）；Redis `stock=736,796`、用户集合 **263,204** 与订单表完全相等、`refund=0`；`consume=0`、`pending=0`。
- **事后双快照**：间隔 **15.75s**，`identical=true`，db/redis/mq sha256 前后一致；六队列（create/delay/dlq/两个业务队列/timeout-dlq）**在起跑前与排空后两次快照中均为 0**。
- **即：凡真正写出的 103,483 单全部端到端闭环、零重复、零错配、零残留。数据面完好，异常只在时延与吞吐。**

### 窗内落库与排空

- 窗内逐秒落库速率（DB 采样，间隔约 1s）在 **2,338–4,232/s** 之间（首个爬升秒为 1,457/s），与 3,449/s 的受理速率同量级、无持续滞后；`mq_unacked` 在窗口内峰值 793，**排空过程 6.416s 内从 793 线性降到 0**（drain_samples：31.07s 时 793 → 36.41s 时 0），随后 `persisted` 稳定在 103,483 不再变化。
- 排空速率 793 / 6.42s ≈ **124/s** 的尾速——尾部队列很短，**不存在长时间积压**；`settled=true` 与 `persisted_at_drain_end=103,483` 一致。

### 停线判定（原样保留，不自作改判）

- 门禁：`verdict=INCONCLUSIVE_MISSING_EVIDENCE`、`should_stop_ladder=true`、`bottleneck_clue=MISSING_EVIDENCE`、`bottleneck_note=diagnostic_clue_only_not_causal_proof`、`threshold_policy=candidate_experimental_criteria_not_owner_approved_sla`。
- 直接原因与 4k 完全相同：`replay()` 要求每条 `success`/`drop` 都必须有同 `(proc, seq)` 的前置 `w`，而 lane 耗尽的 drop 必然没有 `w`。**这是门禁对含 drop 轨迹的已知覆盖缺口，未修改脚本。**
- 按 Neon 14:30 裁决第 3.2 条：「若 3,500 QPS/30s 同样触发亚秒级时延跃升与 drop……开环拐点即被可复现地夹逼在 `(3,000, 3,500]` 区间，无需再对未改动 `a3f5c490` 硬冲 5k/6k」。**本档正是该分支：亚秒级时延跃升（p50 377ms）+ drop（1.44%）同时出现。**
- 因此：**本档既不能记为 PASS，也不能记为 SATURATED/FAIL**；**系统上限尚未被证实**，被证实的是「拐点在 `(3,000, 3,500]` 内、有效吞吐上界约 3,400–3,450/s」。按「同机争用不报服务容量」「任一真实异常停线」两条既定约束，**未运行 4k/15s、5k、6k，未重跑本档，未改任何脚本/配置/业务/镜像**。
- 现场完整保留：四个容器全部在运行、DB/Redis/队列数据未动、`out/step_3500_30s/`、`evidence/sidecar_3500_30s/`、`evidence/proc_3500_30s/` 原样保留；未 `down`、未删卷/文件、未改配置、未重跑、未触碰其他旧栈与 Fin。

### 关于乐宝所指「约 4,600」的口径（严禁与落库 TPS 混比）

- 该数字是**最早无微批版**的接口 QPS 记忆值，**旧原报告尚未在仓库中找到**（14:30 裁决第 2 节已确认），因此本报告**不引用、不比较**。
- 即便后续找回，它也不能与本报告的任何数字横向比较：接口 QPS ≠ 端到端落库 TPS；是否全为 HTTP 200 业务成功未证；开环/闭环、限流开关、confirm/ACK、双 1/RR 与计时口径均不可等价。

### 证据哈希（本地；未上传原日志、订单 ID 或凭据）

`step_verdict=b1de4bd4…`、`timing=7e5a44d0…`、`qpc=a23301d9…`（208,483 事件 = 103,483 w + 103,483 success + 1,517 drop）、`client_p0=271eba92…`、`quiesce=fac2110f…`、`sidecar=85fb57da…`（300 tick，窗口 58）、`proc=7d97b8de…`（269 tick，窗口 8）、`preflight=e2d506df…`、`postcheck=b77949a9…`、`app log=7cd0e424…`（全程未变）、`sidecar_sampler=148003f4…`、`gate=0ec9ecb4…`、`qpc_replay=c67dcf98…`、`client=978e13bc…`。

### 限制与待决

- 单轮短窗（30s），门禁未产出有效判定，**本档不构成任何容量上限结论**；只能作为拐点夹逼的一侧边界。
- `/proc` 探针是**低占空比、变间隔**采样（p50 6.26s、最长 15.11s，线程数暴涨时变慢），**不能替代逐秒观测**；`exec_n=200` 的「线程池饱和」与「吞吐封顶」是相关，本档无法在无 `jstack`/`jcmd` 条件下判定线程阻塞在何处。
- 未做服务端剖析（未开 trace、未装工具、未改 JVM 参数），p50 377ms 的**代码级根因尚未定位**；本文只记录「客户端按时发压 + 服务等待占 99.3% + 在途顶到 2,048 + Tomcat 200 线程满 + 服务端资源全绿」这一组事实，不推断单一根因。
- 若乐宝决定定位代码级根因并冲 `6,000+`，按 Neon 14:30 裁决第 3.3 条，需**另起一套诊断专用隔离容器**（相同 `a3f5c490` JAR、换 JDK 基础镜像、开只读 GC 日志），不在现栈装工具、不改现镜像。

## 3,500 档独立只读复核（EE317，GPT-6.3 Astra High，2026-12-13）

- **结论**　3.5k 和 4k 都发生明显排队、发压槽耗尽和写前丢弃。两档原判均为 `INCONCLUSIVE_MISSING_EVIDENCE`，不能据此给出 3,450/s 容量上界、精确拐点或唯一根因。2k 复测和 3k B 的固定原判都是 `VALID_ABOVE_CANDIDATE_SLA`（排空上界分别 5.024s、2.137s）。四档 JAR、业务 a3f5c490、4/100/200、镜像清单、gate/QPC/client、4×512 相同。3k B 是另一个项目与指纹，4k 空校准、起始 10,000 单；其余三档同一阶梯栈复用 6k 空校准，起始订单分别 38,394、159,721、58,394，2k 还只有 10s。历史、热态和观测开销不受控。[2k](https://github.com/xiaolebao516/voucher-engine/blob/4341e29daa5e33dbda66c203e54855bc11e87f20/RESULT-FEED.md#L766) · [3k B](https://github.com/xiaolebao516/voucher-engine/blob/c5b6c548b9304b7120e56a1132a2c3d4b9b302eb/RESULT-FEED.md#L579) · [4k](https://github.com/xiaolebao516/voucher-engine/blob/b6e2e12d74f631170d65620c27c30d8b69e6a987/RESULT-FEED.md#L792) · [DS 复核](https://github.com/xiaolebao516/voucher-engine/blob/1c12d7bf5187f4088d25fcd41e9396b4e28cc7b2/RESULT-FEED.md#L865) · [3.5k](https://github.com/xiaolebao516/voucher-engine/blob/239f6d274752f1c1e814d128e1750de829b1cf2f/RESULT-FEED.md#L967)
- **时间校正**　3.5k 的 epoch 1797144776095、QPC 锚点、前置快照和回执文件时间吻合，实际为 06:52:56.095–06:53:26.095 UTC（北京 14:52:56.095–14:53:26.095），原文早 80 分钟。下表按主机 QPC [0,T) 重算，延迟为成功样本的计划槽至写出回报、计划槽至成功回报 P99，含 IPC。窗内 DB 使用最后一次窗内读取。所有成功回执与新增 DB 的订单和用户映射逐一相符，四档历史订单导出字段均保留。

| 档位 | 计划 | 窗内写出 | 窗内成功 | 窗内 DB | 写前 drop | 最终成功 | 两项 P99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2k 复测 10s | 20,000 | 20,000 | 19,996 | 19,290 | 0 | 20,000 | 11.19 / 26.18 |
| 3k B 30s | 90,000 | 89,996 | 89,996 | 89,268 | 0 | 90,000 | 3.75 / 7.17 |
| 3.5k 30s | 105,000 | 103,474 | 102,390 | 101,243 | 1,517 | 103,483 | 152.81 / 777.16 |
| 4k 30s | 120,000 | 101,320 | 99,282 | 98,344 | 18,673 | 101,327 | 479.84 / 900.84 |

- **发压与排空**　3.5k 窗内 3,449.13 写出/s、3,413.00 成功/s、3,374.77 TPS（DB 末读 +29.885s），另有 9 写和 1,093 成功回报在窗外。主机调度最迟 1.98ms，但 120 个 worker 整秒检查点有 3 个 drop、12 个实际写出回报超 50ms，最慢 322.49ms。原 replay 先因 drop 停止。2,048 为客户端请求槽。15s 和 21s 再丢 284 槽，末 8s 每秒按写出分组的写至成功中位数仍为 268–453ms。DB 首齐上界 +1.072s，随后 MQ 连续 19 次 unacked=793 后一步变 0，+6.416s 为联合观测上界，无法推算线性排空速率。
- **独立定位**　实查同一 JAR 的 Hutool 5.8.27 单例同步 Snowflake 及逐单轨迹。只用 ID 高位（右移 22）严格先后，不把 guest 时间换算为主机时间。对每单，所有更早组的主机下发时刻最大值是该单生成 ID 时刻的下界，所有更晚组的成功回报时刻最小值是上界，再与本单下发至成功区间取交。四档各自节点位唯一、时间区间矛盾 0。以单实例生成顺序成立为条件，3.5k 从主机下发至成功平均 384.67ms，其中生成 ID 前平均至少 284.00ms，90,379 单连从写出回报算到生成 ID 的下界都超过 100ms。4k 对应均值 584.99ms、下界 482.01ms。生成 ID 后至成功也至少分别占平均 51.91/53.10ms。等待大量发生在生成 ID 前（包括接入、执行器排队、Redis 和取号等待），发布路径慢仍可占住工作线程，向前传递排队。用同组事件回归在途与耗时不能识别单服务台速率。[固定调用顺序](https://github.com/xiaolebao516/voucher-engine/blob/a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf/src/main/java/com/engine/voucher/service/VoucherOrderServiceImpl.java#L110-L170)
- **观测边界**　3.5k 实窗按主机 wall_ms 仅 30 个 sidecar 启动点，首末 delivered/acked 增量 100,316/100,369，含窗外才齐 103,483。AMQP 在线通道峰值 563，累计开关量不能分摊到单档。4k 前 22.33s 内另有 2k 复测 sidecar 的 23 个点采到同一发压实例。3.5k 的 /proc 文件现有 300 行（SHA-256 前缀 6edf185b，原文 7d97b8de 匹配前 250 行），按 guest 时间名义落窗仅 3 个起点，跨线程扫描耗时且未校时，不能证明低扰动。exec_n 为存在线程数，空闲期仍有 200，端口行未筛 ESTABLISHED。不能据此断言忙线程满、排除瞬态 backlog、Redis 等待、GC 或调度停顿。
- **最快区分的一步**　若另行授权，在独立同制品 JDK17 诊断栈做一次同档同步采样，用带时标的短串线程栈对齐执行器 busy/队列、AMQP open/close 增量与 GC 暂停。若忙线程反复集中在取通道、发布或连接锁且队列增长，支持发布侧挤占；若集中在 Redis、取号锁或忙线程偏低，则沿对应等待或入口/客户端查。本轮仅复核既有文件，未新增流量。原始 QPC SHA-256 前缀依表序为 6f839994、bcc0d223、a23301d9、e61bc82c。

---

## 补充与更正（应 Neon 14:49 复核 + 吸收 `88fac8c5` 独立审计）：端口确认、通道开关区间差分、以及对我方上节三处证据的**主动更正**

> 本节**更正上节（`239f6d2` 的 3.5k 小节）三处过强表述**，并回应 Neon 14:49 三点。更正来自对本机原始文件的重新核对，与 `88fac8c5` 独立审计的结论一致。**上节的容量结论（拐点夹逼在 `(3,000, 3,500]`、有效吞吐上界 ~3,400–3,450/s、门禁 INCONCLUSIVE）不受影响**——被更正的是支撑细节，不是主结论。

### 一、更正 1：`exec_n=200` **不能**证明「200 个 Tomcat 线程在忙」

上节写「Tomcat 200 线程池在 +6.7s 即满并保持到排空」。重新核对完整的 `proc.jsonl`（**300 行，sha256 `6edf185b…`**——注意：上节记录的 `7d97b8de…` 是我读取写到一半的文件所得，**该哈希已作废**）后，`exec_n` 的真实分布是：

| `exec_n` 值 | 出现次数 | 出现时段 |
|---:|---:|---|
| 10 | 290 | 运行前、以及运行结束很久之后（rel > 640s） |
| 76 | 1 | rel +0.4s（起跑） |
| 199 | 1 | rel +88.7s |
| **200** | **8** | rel **+6.7s → +88.7s** |

- **`exec_n` 是「该线程族当前存在的线程数」，不是「正在执行请求的线程数」。** 决定性反证：排空在 `+36.4s` 完成，但 `exec_n` 在 `+43.2 / +52.5 / +63.1 / +71.9 / +80.5s` 仍读 **200**——**此时已无负载，线程仍在**。说明 200 是线程池扩到上限后的**高水位/存活数**，Tomcat 不会立即回收。
- 因此正确的表述是：**线程池在运行中从 10 扩张到 200（达到 `maxThreads` 默认上限），并在排空后仍保持 200 一段时间**。这**只能证明「并发需求曾超过 10 并触到上限」**，**不能证明「任一时刻 200 线程都在忙」**，更不能排除瞬态 backlog、Redis 等待、GC 或调度停顿。
- 另两项边界（同样成立）：**窗口内 `/proc` 只有 3 个 tick**（rel +0.4 / +6.7 / +18.7s），采样极稀疏，**不能刻画窗内动态**；`conns` 的 `app=1902` 是**端口 8081 相关 socket 条目数**（探针未按 TCP 状态过滤），**不是 ESTABLISHED 连接数**。

### 二、更正 2：窗内 broker 计数是 **100,316 / 100,369**，不是 103,483

上节写「1s prometheus 计数（窗内首尾差）：`delivered_ack` +103,483、`acked` +103,483」。重新按**主机 `wall_ms` 落在 30s 注入窗内**的 sidecar 样本（共 **30 个**）取首末差，实际是：

| 口径 | `delivered_ack` | `acked` |
|---|---:|---:|
| **30s 注入窗内**（30 个样本首末差） | **+100,316** | **+100,369** |
| 全 sidecar 跨度（约 299s，含排空与窗后） | +103,483 | +103,483 |

- **103,483 是全跨度值，被上节误标为「窗内首尾差」。** 窗内实际增量 100,316 / 100,369，与「窗内受理」量级一致，差额由窗末在途与排空补齐到 103,483。
- `redelivered=0`、`unroutable returned/dropped=0` 两项在全跨度仍成立，不受影响。

### 三、端口确认：探针采的是 `8081`（hex `1F91`）—— Neon 更正已落实

`proc_probe.sh` 的监听队列判定为 `$2 ~ /:1F91$/ && $4=="0A"`，**只匹配 hex `1F91` = 8081 的 LISTEN socket**，未采 8080（`1F90`）。旁证：`/proc/1/task/*/comm` 中 Tomcat 工作线程名为 `http-nio-8081-e…`；`SERVER_PORT=8081`。**本轮数据无误采。**

### 四、通道开关累计计数：能给的区间差分，与不能给的逐秒速率

**先说缺测**：`sidecar_sampler.py` 的 `PROM_KEYS`（第 129–136 行）只含 7 个消息类指标 + `unacked`，**不含 `rabbitmq_channels_opened_total` / `closed_total`**；其 `mq` 块走管理 API `15672/api/connections` 只取在线通道数 `channel_sum`（5s 缓存）。**本档没有逐秒通道开关序列，窗口已过，事后无法补采。**

**能给的**：broker `15692/metrics` 累计计数器在两个时点的读数。

| 时点（UTC / CST） | `channels_opened_total` | `channels_closed_total` | `connections_opened_total` | 在线通道 | 证据强度 |
|---|---:|---:|---:|---:|---|
| 06:36:16Z / 14:36:16（14:01 预检） | **66,560** | **66,529** | **1** | 31 | **叙述值，无原始抓取文件**（见第八节 b） |
| 07:08:46Z / 15:08:46（本节新读） | **122,594** | **122,563** | **1** | 31 | 原始文件 `idle_300s.txt` + 实时复读 |

- **区间差分：开 `+56,034`、关 `+56,034`，净在线恒为 31**（`66,560−66,529 = 31`，`122,594−122,563 = 31`）——开关完全配对，无泄漏。
- **`connections_opened_total` 两次都是 1**：单连接、**无重连**，排除「连接重建虚增通道开数」。
- **区间内只有一个运行窗口**：`out/*/timing.json` 全量核对，`06:36:16Z` 与 `07:08:46Z` 之间只有 `step_3500_30s`（`06:52:56Z` 起 30s）；4k 在 `05:39:52Z`（已计入 66,560），500/1k/2k 更早。
- **空闲漂移实测为 0**：`07:08:46 → 07:09:47`（60s）逐字不变；`07:11:59` 起连续采样至 `07:17:02`（**31 个点、跨 5 分 13 秒**，`evidence/channel_idle_drift/idle_300s.txt`），`opened`/`closed` **全程恒为 122,594 / 122,563**，唯一值只有 1 组。
- **应用全程未重启**：`StartedAt=2026-12-13T04:18:50Z`、`RestartCount=0`、日志 8,095 行、sha `7cd0e424…` 与 500/1k/2k/4k 一致。
- **一个独立的累计比值交叉检验**（支持「3.5k 确有贡献」，而非背景噪声）：累计 `opens / 累计 success` 在 3.5k 前为 `66,560 / 159,721 = 0.4167`，3.5k 后为 `122,594 / 263,204 = 0.4658`。若 3.5k 完全不产生通道开，该比值会**降到** `66,560/263,204 = 0.2529`；实测**升高**，说明 3.5k 的 103,483 单确实贡献了通道开关，且单均约 `0.54`（`56,034/103,483`）与前几档 `0.42` 同量级。

**必须写明的边界（与 `88fac8c5` 审计一致）**：

- **这是区间差分，不是逐秒序列**。无法证明 56,034 次开在 30s 内均匀分布，**不能把 `1,868/s`（= 56,034/30）当作稳态 churn 速率**。
- **ramp 期有一次性大跳**：`channel_sum` 从 31 在 `+4.83s` 一次跳到 **563**（+532 条），随后回落到 475/491/457/455/416，排空后归 31。**通道开关很可能是「爬升期集中创建 + 运行期持续开关」的混合**，逐秒形态未知。
- **内部量级不一致，如实列出**：按 `channel_sum` 时间积分，45s 内平均在线通道 ≈ 346 条（15,579 channel-seconds）；若 56,034 次开全落此 45s，平均通道生命期 ≈ `346/1,868 ≈ 185ms`，约为下文 58ms 线程持有的 3.2 倍。缓存通道返回后仍保持打开，生命期长于持有时间并不矛盾，但**不能把 1,868/s 与 58ms 直接相乘来解释在线通道数**。

### 五、`58.0ms`：一个算术恒等式，不是对「200 线程在忙」的证明

- 3.5k 实达吞吐 = `103,483 / 30 = 3,449.4/s`。
- `200 / 3,449.4 = 58.0ms`；反向 `200 / 0.058s = 3,448/s`，与实测闭合到 0.04%。
- **正确解读**：如果 200 个线程是串行资源，那么每请求平均持有 58ms 才可能得到 3,449/s。这与 Neon 的 ~55–60ms 估计吻合。**但它不是「200 线程在忙」的独立证据**——见更正 1，`exec_n=200` 只是存活线程数。58ms 具体由什么构成（AMQP 通道创建往返？`waitForConfirms`？执行器排队？Redis？）**本轮无法定**。

**配置侧静态事实（非本轮实测）**：JAR 内所有 `application*.yml` **均无 `spring.rabbitmq.cache.channel.size`**（本轮在容器内解包 `app.jar`，`grep channel` 无命中）→ Spring AMQP 默认 `channelCacheSize=25`、单连接。实测单均 `0.54` 次裸通道开，对应约 **45.9%** 的有效复用率（`1−0.5415`），与「25 条缓存被更多工作线程轮转」量级相容。**仍是量级相容，非因果证明。**

### 六、因果措辞更正：04:20 暖机里 drop **早于** channelMax

上节曾写「通道耗尽……**并直接表现为 drop**」。按 Neon 复核，此因果表述过强，更正为：

- 该次 `warmup_2000_5s` 窗口 `04:20:20.306–04:20:25.306Z`，排空至 `04:20:33.757Z`。
- **首个 drop 在窗口相对 `+1.574s`**（原始 QPC `drop=6,524 / w=3,476 / success=3,394 / biz_rejected=82`）。
- **233 条 `AmqpResourceNotAvailableException: The channelMax limit is reached` 全部落在 `12:20:26.202–12:20:26.253`**，即相对 `+5.896–5.947s`——**在注入窗结束（+5.0s）之后约 0.9s**。
- **drop 比 channelMax 报错早约 4.3 秒**。正确表述：**该应用确曾在 04:20 那轮触发 channelMax 耗尽（233 次），但该轮 drop 起始早于 channelMax，两者先后不支持「channelMax 直接导致该轮 drop」。** 不把该轮写成因果已证。
- 附带记录一处派生文件错误：`evidence/warmup_2k5s_derived.json` 的 `drop_total` 为 **0**，而原始 `out/warmup_2000_5s/qpc.json` 实测 **drop=6,524**。**该派生文件此字段有误，不应复用**；本报告与上节引用的 6,524 均取自原始 QPC，未受影响。

### 七、AMQP 通道争用与 Tomcat 排队**不互斥**；但两者都未获因果地位

- 本档同时具备：线程池扩到 200（存活数，非忙数）、单连接区间内 `+56,034` 次通道开关、`channelCacheSize=25` 默认值。**这些是同一现象的不同侧面，不互相排斥**：若通道创建/确认的同步等待把工作线程拖慢，那么「线程池扩到上限」就是「AMQP 通道争用」的**表现**而非并列瓶颈。
- **但 `88fac8c5` 的独立时间界分析进一步削弱了「发布路径是主因」**：其用 Snowflake ID 高位定序证明，3.5k 单「主机下发→成功」平均 384.67ms 中，**至少 284.00ms 发生在生成订单 ID 之前**（含接入、执行器排队、Redis、取号等待），生成 ID 后到成功平均仅约 51.91ms。即**等待的主体在「生成 ID 之前」**，发布路径慢可以「占住工作线程、向前传递排队」，但**不是唯一或已证的主要来源**。
- **结论**：零工具证据只能把「AMQP 通道争用」与「Tomcat 执行器排队」**并列为主要候选，不能分离，也不指认任一为唯一根因**。准确根因需按 Neon 14:30 裁决第 3.3 条另起独立 JDK 诊断容器抓线程栈——本轮不做。

### 本节更正清单（供审计对照）

| 上节表述 | 更正后 |
|---|---|
| `/proc` 证据哈希 `7d97b8de…`（269 tick） | **`6edf185b…`（300 tick，完整）**；旧哈希是写到一半的快照，作废 |
| 「Tomcat 200 线程池在 +6.7s 即满并保持到排空」 | **线程池存活数扩到 200 上限**；排空后仍为 200，**不证明在忙**；窗内仅 3 个 tick |
| 「窗内 `delivered_ack`/`acked` +103,483」 | **窗内 +100,316 / +100,369**；103,483 是全跨度值 |
| 「`app` 侧 socket 1,902」 | **端口 8081 相关 socket 条目数**，未按 TCP 状态过滤，非 ESTABLISHED |
| 「通道耗尽……直接表现为 drop」（04:20） | **drop（+1.574s）早于 channelMax（+5.896s）约 4.3s，先后未证因果** |
| 隐含「1,868 次通道开/秒」为稳态速率 | **区间差分 56,034 次；无逐秒序列；ramp 期有 +532 一次性跳变；不可当稳态速率** |

### 本节限制

- 通道开关只有区间差分，无逐秒序列（侧车未采、窗口已过）。
- `exec_n=200` 仅证明线程池扩到上限，不证明忙线程数；`/proc` 窗内仅 3 个 tick，不能刻画窗内动态。
- `58.0ms` 是「200 线程 / 实测吞吐」的反推值，与 Neon 估计吻合，但不指明其构成。
- 本轮**未发新流量、未重跑、未改固定脚本/配置/业务/镜像、未装工具、未中断任何已完成的运行**；仅新增只读的 `15692/metrics` 两次读与空闲漂移采样。

### 八、更正 4（独立复核追加）：`66,560` 这个锚点**没有原始证据**，且 3.5k 小节的 UTC 时钟早 80 分钟

以下两项由一次独立只读复核发现，均成立，一并更正。

**（a）3.5k 小节窗口 UTC 写错 80 分钟**

- `SECTION_3500_30S.md` 初版写窗口 `05:32:56.095–05:33:26.095Z`，`drain_end=05:33:32.511Z`。按 `window_start_epoch_ms=1797144776095` 换算，**正确 UTC 是 `06:52:56.095–06:53:26.095Z`（北京 14:52:56–14:53:26），原文早 80 分钟**。
- **epoch、QPC 锚点、全部时延/吞吐/对账计算都不受影响**（它们用 epoch 与 QPC 纳秒，不用写出来的时钟串）；受影响的只是可读性。**本地 `SECTION_3500_30S.md` 已就地更正并留了更正注；远端正文中该句仍为旧值，以本节为准。** `88fac8c5` 审计段也已独立指出同一处（其「时间校正」条）。

**（b）`66,560` 是叙述值，不是捕获到的原始读数**

- 复核检索全树：**`66,560` 只出现在 14:48 之后写成的叙述文档里**（`SECTION_1401_PROFILE.md:79`、`comment1401.md`、`RESULT-FEED.readback1401.md`），**没有任何原始抓取文件记录 06:36 时刻的 `channels_opened_total`**。
- 最接近的原始文件 `evidence/preflight_1401/preflight.txt`（头部 `# preflight 2026-12-13T06:36:16Z`，mtime 14:36:21）**只含 stack/tools/jvm/env/threads，`grep channel` = 0 命中**。也就是说，该次预检确实没把 broker 计数写进文件。
- **这不等于数值错**：14:36:21 到 14:48 之间**没有任何运行窗口**（4k 已于 13:40 结束，3.5k 在 14:52 才开始），所以 `66,560` 若是当时如实读数，应仍准确。**但它属于「记忆值/叙述值」，不是可复核的原始证据**，可靠性低于 `122,594`（后者有 `idle_300s.txt` 原始文件 + 我在 07:08:46 的实时复读双重佐证）。
- **对 `+56,034` 的影响**：`+56,034` 的**右端点是硬的**，**左端点（66,560）是软的**。因此 `+56,034` 只能表述为「**叙述锚点下的区间差分**」，**不能当作与 `122,594` 同等强度的硬数据**。

**（c）`+56,034` 归属 3.5k 的独立佐证（这部分成立，且不依赖 66,560）**

- **sidecar `channel_sum` 直接证明该轮确有 churn**：3.5k 注入开始前恒为 31，`+4.83s` **一次性跳到 563（+532）**，随后 475→491→457→455→416，排空后 `+36.83s` 回到 31。**这是本档自身的原始数据，不依赖任何叙述锚点。**
- 各档 `channel_sum` 峰值（同一 management API 口径，均为原始 sidecar）：500→31、1000→31、2000→351、2000r54→38、**4000→579、3500→563**。即**只有 2k 以上才出现通道数跃升**，3.5k 与 4k 同量级，进一步支持「3.5k 期间确有大量通道创建」。
- 隔离与无重连：broker 无宿主端口发布、隔离网络内恰好 4 容器（app/mysql/redis/rabbitmq）、`connections_opened_total=1`、app `RestartCount=0`、日志 sha `7cd0e424…` 未变。

**（d）因此对第四节速率的最终口径**

- **可确证**：3.5k 期间发生了大量 AMQP 通道开关（`channel_sum` 31→563 为原始证据），累计开关增量在叙述锚点下为 `+56,034`，单均约 0.54 次/成功单。
- **不可确证**：`1,868/s` 的均匀速率。`channel_sum` 显示通道创建**前载**（+4.83s 一次性 +532），真实瞬时峰值可能高于 1,868/s，其余秒更低。**只能说「30s 内平均约 1.87k/s、集中在早期」，不能说「稳态 1,868/s」。**
- **仍未排除的背景可能**：空闲零 churn 只在 3.5k **之后**（07:08–07:17Z）实测；06:36–06:52 这 16 分钟空闲期是否有背景通道开关，**没有采样，不能排除**（虽然该 broker 隔离、无其他发布者，可能性低）。

### 本节限制

- 通道开关只有区间差分，无逐秒序列（侧车未采、窗口已过）。
- **左锚点 `66,560` 无原始抓取文件**，属叙述值；`+56,034` 是「叙述锚点下的区间差分」，强度低于右端点。
- `exec_n=200` 仅证明线程池扩到上限，不证明忙线程数；`/proc` 窗内仅 3 个 tick，不能刻画窗内动态。
- `58.0ms` 是「200 线程 / 实测吞吐」的反推值，与 Neon 估计吻合，但不指明其构成。
- 本节写作期间 `RESULT-FEED.md` 与本地小节文件被多方并发编辑（`88fac8c5` 审计、以及本节的多次更正），**证据包不是冻结的**；引用任何单一数字时应以原始 QPC / sidecar / timing 文件为准。
- 本轮**未发新流量、未重跑、未改固定脚本/配置/业务/镜像、未装工具、未中断任何已完成的运行**；仅新增只读的 `15692/metrics` 两次读与空闲漂移采样。

## 更正 5（自查复算）：撤回「单服务台服务率 μ ≈ 3,875/s / 4,373/s」

**性质**：这是**我方已发布内容里的错误**，不是新增测量。本节**未发压、未重跑、未改脚本/配置/业务/镜像、未装工具**，只用已落盘的 `out/step_3500_30s/qpc.json` 与 `out/step_4000_30s/qpc.json` 重新计算。触发原因：先前 4k 稳态串行服务台拟合后台任务返回 `R²=0.0189`，与我已发布的「线性排队」结论不一致，遂回头复核，发现问题不在 4k 后台拟合，而在 3.5k 小节「关键结论三」的**斜率解释**。

### 一、撤回的原句

3.5k 小节原文写：

> 斜率给出单服务台等效服务率 **μ ≈ 3,875/s（3.5k）/ 4,373/s（4k）**……**两个档位的 Little 定律都闭合到 0.1% 以内，说明在途数测量本身是可信的。**

**这两个服务率数字错误，予以撤回。** 撤回理由三条，均可由原始 qpc 复算：

**（a）斜率不是 1/μ，而≈1/X。** 逐秒回归的自变量是「平均在途数 L」，因变量是「平均服务时间 W」。由 Little 定律本身 `W = L/X`（X 为该秒完成数），只要 X 逐秒接近常数，`W` 对 `L` 的斜率就必然≈`1000/X̄`，这是**吞吐的倒数**，不是服务台的服务时间。

- 3.5k：逐秒 X 均值 **3,449.1/s**，故 `1000/X̄ = 0.2899 ms`；实测斜率 0.2581 ms，同量级。
- 4k：逐秒 X 均值 **3,377.3/s**，故 `1000/X̄ = 0.2961 ms`；实测斜率 0.2287 ms，同量级。

**决定性检验**：用**同一组** L、X 直接构造恒等式 `W' = 1000·L/X`（不含任何新信息），再做同样的回归：

| 档位 | 实测回归 | R² | 恒等式回归 `1000·L/X` | R² |
|---|---|---:|---|---:|
| 3.5k | `W = 0.2581·L + 43.1` | 0.804 | `W' = 0.3049·L − 17.2` | **0.974** |
| 4k | `W = 0.2287·L + 136.0` | 0.665 | `W' = 0.3161·L − 34.8` | 0.793 |

恒等式的 R² **高于**实测回归。即这条回归主要在还原「1/吞吐」这个代数关系，`1000/斜率` 只是把 X̄ 换了种写法，**不是独立的服务率测量**。

**（b）与本节自身的丢弃结论矛盾。** 若 3.5k 服务率真为 3,875/s、报入 3,500/s，则 ρ = 3,500/3,875 = **0.903 < 1**，排队系统稳定，**不应出现丢弃**；但实测丢 1,517 单。4k 同理：ρ = 4,000/4,373 = 0.915 < 1，却丢 18,673 单。**一个「稳定」的服务率与实测丢弃不能同时为真。**

**（c）窗口敏感，非物理量。** 用不同取窗重算 `1000/斜率`：

| 取窗 | 3.5k | 4k |
|---|---:|---:|
| 全窗 30s | 3,875/s | 4,373/s |
| t≥5s | 4,244/s | 3,393/s |
| t≥10s | 4,221/s | 2,784/s |
| 末 10s | 6,071/s | 2,525/s |
| 末 5s | **5,396/s** | **2,236/s** |

物理服务率不会随取窗摆动一倍以上。该量是拟合伪影。

### 二、「Little 闭合到 0.1%」是恒等式，不是独立证据

原句用「L/W ≈ 实达吞吐」来论证「在途数测量可信」。**这层推论撤回。**

L(t) 由同一批 `w`/`success` 事件算出，逗留时间也由同一批 `w`/`success` 算出，因此 `∫L(t)dt ≡ Σ逗留时间` 是**代数必然**。本机对两个档位分别以 20 万点数值积分验证：

- 3.5k：`∫L dt` 与 `Σ逗留` 相对差 **9.2e-07**
- 4k：`∫L dt` 与 `Σ逗留` 相对差 **3.4e-07**

差值为数值积分误差量级，**闭合是恒等式，必然成立**。它只证明「两处计算没有算术错误」（这本身有价值，说明 QPC 事件的配对没有错位），**不能**用来验证在途数测量是否反映真实并发。

**补充说明**：`drop` 事件不带 `w`（3.5k 的 1,517 个 drop、4k 的 18,673 个 drop 与 `w` 集合交集均为 0），所以 L(t) 与 W 的统计**只覆盖成功单**，不含被丢弃请求的排队时间。这是既有门禁返回 `INCONCLUSIVE_MISSING_EVIDENCE` 的同一根因，未修改。

### 三、仍然成立、不受影响的结论

以下结论**不依赖**被撤回的 μ，继续有效：

1. **延迟随在途数显著增长**（斜率>0，R²=0.804）。「延迟主体是排队等待、不是每请求固定成本」这一**质性**判断保留——它只需要斜率为正且显著，不需要斜率等于 1/μ。
2. **2k→3.5k 的时延跃升**：p99 从 17.7ms（2k/复测54M）到 747.4ms（3.5k），量级变化不依赖任何拟合。
3. **lane 上限 2,048 与 drop 的对应关系**（关键结论四）不依赖 μ。
4. **实测饱和吞吐**：3.5k **3,449.4/s**、4k **3,377.6/s**——直接由 `n_success/30s` 得出，不依赖拟合。**报入更多（4,000 vs 3,500）反而更少 71.8/s**，这是本档最硬的跨档事实。
5. **客户端未饱和、服务端资源全绿、逐单闭环**等全部不变。

### 四、更正后的容量口径

- **可写**：「实测饱和吞吐 ≈ **3,378–3,449/s**（3.5k 与 4k 两档实测），报入速率继续升高不再带来吞吐提升。」
- **不可写**：任何形如「系统服务率 3,875/s / 4,373/s」「单服务台容量」的说法；也不可由 μ 与 λ 之比推导利用率。
- **保留原有限制**：单轮短窗（30s）、门禁未产出有效判定，**本档不构成容量上限结论**；服务端 p50≈583ms 的根因**未定位**（未开 trace、未装工具、未改 JVM）。

### 五、关于 4k 后台拟合（R²=0.0189）的定位

先前另做的 4k 稳态串行服务台拟合（`t≥3s`，n=91,762）返回 `τ=0.2953ms → μ=3,387/s`、**R²=0.0189**。该结果**不是新证据**，也不进入任何结论：

- R²≈0.02 说明 4k 稳态下在途数几乎恒定（逐秒 L 多钉在 2,048 附近），协变量没有方差可供回归解释，拟合不可用。
- 其 μ=3,387/s 与实测 3,378/s 的接近是**构造使然**（τ 由同一批数据的最小二乘反解），属自洽性检查，不是独立验证。

**该后台结果与此前已发布文本不矛盾**，无需更正；但它也不支持任何 μ 说法，与本节的撤回方向一致。

### 本节更正清单（供审计对照）

| # | 位置 | 原内容 | 处置 |
|---|---|---|---|
| 5a | 3.5k 小节「关键结论三」 | μ ≈ 3,875/s / 4,373/s | **撤回**，本地已划除并就地加更正 |
| 5b | 同上 | 「Little 闭合到 0.1% ⇒ 在途测量可信」 | **撤回该推论**，改为「恒等式，仅证明无算术错」 |
| 5c | 同上 | 斜率⇒服务率的解释 | **改为**「斜率≈1/X，即吞吐倒数」 |
| 5d | 4k 小节 | 未出现 μ 表述 | 无需改动 |

### 本节限制

- 本节为**纸面复算**，不新增任何测量；所有数字可由 `out/step_3500_30s/qpc.json`、`out/step_4000_30s/qpc.json` 重算。
- 未重新发压，因此**不能**凭本节判定真实服务率——正确结论恰恰是「**现有数据不足以从这条回归反推服务率**」。
- 本轮未触碰生产、Fin、其他栈、旧版、审批或主线；未合并、未删分支、未发布部署。

## 准备状态（15:52 授权 / 隔离 JDK 17 诊断栈，未发压）

**阶段**：仅离线准备 + 只读资源/互斥检查。**未启动诊断栈、未发压、未改任何固定脚本/配置/业务/镜像、未触碰原 EE317 栈、Fin、生产或主线。** 原四容器仍 `Up 4 hours`，五个固定脚本哈希不变。

### 一、镜像同构性：硬证明

| 项 | 冻结基线 | 诊断镜像 | 结论 |
|---|---|---|---|
| 镜像 | `eclipse-temurin:17-jre` `d5ba8a33…` | `eclipse-temurin:17-jdk` `1d0ac6d9…` | 同发行版、同主版本 |
| `java -version` | 17.0.21.1+2 | 17.0.21.1+2 | **完全一致** |
| `/opt/java/openjdk/bin/java` SHA-256 | `c561f8fa…` | `c561f8fa…` | **逐字节相同** |
| `libjvm.so` SHA-256 | `94e3812c…` | `94e3812c…` | **逐字节相同** |
| `jcmd`/`jstat`/`jstack` | 无 | 有 | 唯一差异（诊断所需） |

**要点**：JDK 与 JRE 的 JVM 二进制相同，仅多装诊断工具。这不是「近似同构」，是同一 JVM。镜像已 `docker pull` 落盘（690 MB），`pull_policy: never`。

### 二、Compose 同构性：逐字段比对

用 `openloop_capacity_gate.py prepare` 离线生成（`config_fingerprint=2c240f54…`，与冻结值**完全一致**），再与冻结 `compose.json` 逐字段 diff：

- 15 个服务、`isolated` 网络、三个命名卷：**全部逐字段相同**。
- **唯一改动 1 个字段**：`services.app.image` `eclipse-temurin:17-jre` → `eclipse-temurin:17-jdk`。
- `entrypoint` 仍为 `["java","-jar","/app/app.jar"]`，`JAVA_TOOL_OPTIONS` 仍为 `-Duser.timezone=Asia/Shanghai`，无宿主端口映射。
- `init.sql`：`df431ae3…`（与 Neon 口径一致）；生成的 `schema.sql` 归一化密码与项目名后**结构完全一致**。

### 三、需独立快审的新增脚本（唯一新增文件）

**`diag_sampler.py`**（SHA-256 `cf5b61b9bdcbaec6ea9da048e1f923c82db3f070c8876ec54164a3e16fac2121`）

- 只读：不写任何服务、不查 MySQL、不碰原栈。
- 严格按 Neon 采样预算：`jcmd 1 Thread.print` **恰好 5 次**（t=-2s/+4s/+9s/+13s/+25s）；`jstat -gcutil 1 1000` 1s；`15692/metrics` 通道计数 1s；Docker VM `MemAvailable`/`pswpout` 与 Fin `3306` ESTABLISHED 1s。
- **长驻 exec 会话**而非逐秒 `docker exec` 轮询：本机单次 `docker exec` 固定开销实测 **190–220 ms**（中位 203 ms），逐秒轮询会给每个 1s tick 叠加 0.6–0.9 s 的 exec churn，直接污染被测窗口。改为每个 1s 源一个 `docker exec -i` 长驻 shell 循环，Python 侧逐行读取并在**宿主单调时钟 + UTC epoch_ms** 打点。
- 窗口前 `t=-5s` 写一次宿主 vs 容器时钟偏移到日志头；每个 tick 记录 `t_start_ms`/`t_end_ms`/`duration_ms`；任何单次采集 >150 ms 显式标注。
- 已对**真实 JDK 容器**验证：`java` 作 PID 1 时 `jcmd 1 Thread.print` 与 `jstat -gcutil 1` 均正常返回（探针容器 `sh` 作 PID 1 时会 attach 失败——真实诊断栈 entrypoint 是 `java -jar`，PID 1 即 JVM，已实测确认）。

**复用已审同版、未改**：`openloop_capacity_gate.py`（`0ec9ecb4…`）、`openloop_qpc.py`（`c67dcf98…`）、`openloop_client.js`（`978e13bc…`）、`openloop_null_server.js`（`f913544c…`）、`mq_audit.py`（`bcb00dd6…`）、`app.jar`（`347c2082…`）。

### 四、只读资源/互斥检查（当前实测）

| 项 | 实测 | 门槛 | 判定 |
|---|---|---|---|
| Docker VM `MemAvailable` | **7.29–7.43 GiB**（3 次采样） | 双栈下 ≥6.0 GiB | 余量约 1.3–1.4 GiB |
| 10s `pswpout` 增量 | **0** | =0 | 通过 |
| Fin `3306` ESTABLISHED | **0** | =0 | 通过 |
| 遗留 `sidecar_sampler`/`proc_probe` | 目标容器内 **NONE**，无 pid 锁 | 零残留 | 通过 |

**内存定量**：同构空闲 4 容器栈实测约 **1.08 GiB**（app 605 MiB + mysql 356 + mq 138 + redis 5）；4k/15s 压测期 app 峰值参考 1.394 GiB。即拉起诊断栈后 `MemAvailable` 预计落在 **6.2–6.4 GiB**，**高于 6.0 门槛但余量仅 0.2–0.4 GiB**。

**必须说明的背景**：本 Docker VM（29.37 GiB）当前运行 **66 个容器、实测占用约 19.95 GiB**，其中 EE317 四件套仅 2.15 GiB、Fin 0.41 GiB，其余 **17.39 GiB 属其他项目容器**（历史 Voucher 栈、comfyui 等）。这些不在本次授权范围内，我不会停止或改动它们。

### 五、门禁与 JDK 镜像的冲突（需 Neon 明确口径）

`openloop_capacity_gate.py` 把 `pinned_images.app` **写死**为 JRE 的 `d5ba8a33…`，且 `run-step` 的 before-gate 会校验 `image_ids.app`。**JDK 诊断栈因此无法原样通过正式门禁**——这是设计使然，不是缺陷。

两种可选口径，请裁定：

- **A（推荐）**：诊断轮**不跑正式门禁**，按 Neon 07:16Z 口径自建最小校验（同构 JAR/init/4-100-200、双栈内存与 swap 门槛、Fin 空闲、逐单闭环），结果标注 `DIAGNOSTIC_ONLY`，**不计入正式容量**。门禁脚本一字不改。
- **B**：给门禁加一个显式的 `--allow-diagnostic-image` 开关放行 JDK 镜像。这会**改动已冻结门禁**，需重新审。

### 六、结论与待决

- **准备已完成**：镜像、Compose、采集脚本、SHA、资源基线、互斥检查均已就绪并可审。
- **未启动、未发压**：等快审结果与口径裁定。
- **风险提示**：内存余量偏薄（预计 6.2–6.4 GiB vs 门槛 6.0）。若实测跌破 6.0 或出现任何 `pswpout>0`，我会停在发压前，按 Neon 规则请示，**绝不自行停原栈**。
- 未合并、未删分支、未发布部署、未动 Fin/生产/旧栈/主线。

## 可审定版：`diag_sampler.py` 与脱敏 Compose 差异（未发压）

**仓库可见性为 public**，按豆豆口径**不开独立诊断分支**，在此给出本地准确路径与 SHA-256。以下材料**不含 `.env`、任何凭据值或原始日志**。

### 一、定版文件与哈希（`sha256sum` 实测）

| 文件 | 绝对路径 | SHA-256 |
|---|---|---|
| 采集脚本 | `D:\wyl\voucher-openloop-ebe7ba15\prep\diag-jdk17-20261213-01\diag_sampler.py` | `b58addfc21e14aaf41347249663e86f67e0612eb66616c191fb4ab672a2cf189` |
| 脱敏 Compose 差异 | `…\prep\diag-jdk17-20261213-01\COMPOSE_DIFF.patch` | `ffe2446d46e09d63241f7e61ab87a26e2a3cf2af3a86e3bff1105217fed19918` |
| 完整 Compose（占位符） | `…\prep\diag-jdk17-20261213-01\compose.json` | `eb93af8344555857466d4347828a0016c3d8b9be08fee96f1dd66c6efdc06836` |
| 准备状态说明 | `…\prep\diag-jdk17-20261213-01\DIAG_PREP_STATUS.md` | `29ff159a8f87bea4988a850dd3582e00cdaf04e27a5c6df21e28190a6d772ad3` |
| 材料清单 | `…\prep\diag-jdk17-20261213-01\REVIEW_INDEX.md` | `e9b8c00040c755eaa2390df1bb8ff26459356ab3b44bf16e722cbea1ea27a6b4` |

**`diag_sampler.py` 旧值 `cf5b61b9…` 作废**，定版为 `b58addfc…`（修正 jcmd 偏移调度中的一处恒等表达式，并补上「超出时长则标记 `skipped` 并说明原因」的边界处理）。

### 二、Compose 差异全文（脱敏后仅 2 处）

```diff
--- compose.json (frozen, ve-cap-openloop-b100p200-ladder-20261213-01)
+++ compose.json (diag, ve-cap-openloop-diag-jdk17-20261213-01)
@@ -1,5 +1,5 @@
 {
-  "name": "ve-cap-openloop-b100p200-ladder-20261213-01",
+  "name": "ve-cap-openloop-diag-jdk17-20261213-01",
   "networks": {
     "isolated": {
       "internal": true
@@ -45,7 +45,7 @@
         "SPRING_RABBITMQ_VIRTUAL_HOST": "capopen",
         "TZ": "Asia/Shanghai"
       },
-      "image": "eclipse-temurin:17-jre",
+      "image": "eclipse-temurin:17-jdk",
       "networks": {
         "isolated": {
           "aliases": [
```

- `name` 不同是新建独立项目的必然结果；`app.image` 是**唯一实质改动**。
- 其余 15 服务、`isolated`（`internal: true`）、三命名卷、全部环境变量与 `entrypoint` 逐字段相同。
- 程序化校验：`published ports: none`；所有密码类环境变量均为 `${...}` 占位符，**无字面值**。

### 三、采集脚本要点（只读）

- `jcmd 1 Thread.print` 恰好 5 次，绝对时刻 = 窗口起点 + `{-2,+4,+9,+13,+25}s`；超出 `--duration-sec` 的采样标 `skipped`，不越界。
- `jstat -gcutil 1 1000`、`15692/metrics` 通道计数、VM `MemAvailable`/`pswpout`、Fin `3306` ESTABLISHED：各一个**长驻** `docker exec -i` 会话，1s 一行（本机单次 exec 固定开销实测 190–220ms，逐秒轮询会污染窗口）。
- `t=-5s` 记宿主-容器时钟偏移；每行宿主侧打 `mono_ms` + UTC `t_end_ms`；单次采集 >150ms 记入 `slow_samples_gt_150ms`。
- 不写服务、不查 MySQL、不触碰原栈；已用真实 JDK 容器验证 `java` 作 PID 1 时 `jcmd 1`/`jstat 1` 可用。

### 四、状态

**未启动诊断栈、未发压**；原 EE317 四容器与 Fin 未动，五个固定脚本哈希不变。等 Neon 定口径后，将把「实际执行材料」合并交原 GPT 一次审。

## 执行材料定版（DIAGNOSTIC_ONLY，Neon 选 A，未发压）

按 16:13 裁决 `#issuecomment-7668767877`：冻结正式门禁**一字不改**，本轮全部标 `DIAGNOSTIC_ONLY`。以下只列**安全指针与哈希**；源码、本机路径、原始日志、订单 ID 均不入公开仓。

### 一、关键机制：不改门禁也能过镜像校验

冻结门禁 `run_before_gate` 的镜像校验读的是 **`manifest.json` 的 `pinned_images`**，不是脚本常量：

```python
for k, expected in manifest.get("pinned_images", PINNED_IMAGES).items():
```

`pinned_images` **不参与** `config_fingerprint` 计算（已离线复算：改后仍为 `2c240f54…`）。因此诊断 manifest 只改这一个字段即可让冻结门禁原样接受 JDK 镜像，且差异在 manifest 里**如实声明**（新增 `diagnostic_only` 块，含 JVM 二进制哈希），不掩盖。

已离线模拟该段校验 → `image gate reasons: NONE -> PASS`。

### 二、定版哈希

```
675f37d006519d219f47265a4601b2243b538dd8d3c6f85b44afaa986844357f  diag_sampler.py
eb93af8344555857466d4347828a0016c3d8b9be08fee96f1dd66c6efdc06836  compose.json
9ba3493bf2160f81972b09fb8d303fa38fb9e49c422a48066ae1b76c8c64da1e  manifest.json
ffe2446d46e09d63241f7e61ab87a26e2a3cf2af3a86e3bff1105217fed19918  COMPOSE_DIFF.patch
b1190e1b83b9db74ddc6efade9a5c1a68239a365ab37aa2b8d6c4e7cd1fc7426  EXECUTION_CHECKLIST.md
```

`diag_sampler.py` 旧值 `b58addfc…` 作废。本轮修了三个真缺陷：

1. **退出零残留**（Neon 3 明确要求）：SIGTERM 只杀本地 `docker exec` 客户端，容器内 `jstat` 仍存活。已改为显式 `pkill` 并在退出后核验计数，实测 `jstat_processes_after=0`。
2. **`pkill` 自匹配**：模式串会匹配执行它的 shell 自身（`sh -c "...jstat -gcutil..."`），把清理进程一起杀掉。改用 `jsta[t]` 字符类规避。
3. **jcmd 偏移记错**：本机单次 exec 200–300ms，原先记的是完成时刻，会让采样整体后移。现同时记 `offset_start_s`/`offset_end_s`，对齐用 start；实测 `+4.000s`/`+9.000s` 精确命中。

### 三、窗口锚定（不改门禁的前提）

冻结门禁只在结束时写 `timing.json`，起点无法预知。采样器改为监听 **`docker events` 的 loadgen start 事件**，`t0 = 事件时刻 + calib_offset_ms`，偏移在授权校准轮量一次（`window_start_epoch_ms − StartedAt`）。事后用 `timing.json` 复核；偏差 >500ms 标 `ANCHOR_SKEW_WARN`，只作定性。

已在真实 JDK 容器验证：`t0_source=docker_events+calib_offset`，5 个采样全到齐。

### 四、执行步骤与失败停线（详见清单）

- 静态校验 → 拉起 4 容器（不发压）→ **10s 硬门禁**（MemAvail≥6.0GiB 取最小值、`pswpout` 增量=0、Fin ESTABLISHED=0、三处零残留、初态干净）→ 预热/校准 → **唯一一次 4k/15s** → 只 `stop` 不 `down -v` → 逐单对账。
- 任一门槛不过：**停在发压前**，只 `stop` 诊断栈，绝不动原栈/Fin/其他容器。
- 窗内异常（`pswpout>0`、Fin>0、OOM/重启、采集>150ms、jcmd 缺失）：原样记录，止步本轮，不补跑。

### 五、公开仓只留安全结果

原始证据（qpc.json、client_p*.json、confirmed_*.txt、jcmd 文本、应用日志）全部留在本地；公开仓只追加标注、哈希、计数、结论与本地相对路径指针。

### 六、状态

**未启动诊断栈、未发压**；原 EE317 四容器与 Fin 未动，五个固定脚本哈希不变。等原 GPT 审过这份执行材料后，才按唯一一次授权执行。


## 采样器定版更正（DIAGNOSTIC_ONLY，仍未发压）

上一段把 `diag_sampler.py` 定版为 `675f37d0…`。对真实 JDK/Fin 容器继续实测后，又撞出**两个会直接违反 Neon 第 3 条「退出零残留」的缺陷**，已修复并重新定版。本节为更正，不修改历史（append-only）。

### 一、新增修复的两个真缺陷

4. **清理只杀了 `jstat`，漏掉 VM/PROM 长驻循环**：SIGTERM 只杀本地 `docker exec` 客户端，容器内 `while :; do … sleep 1; done` 的 shell 循环仍存活。原清理只 `pkill jstat`，VM 与 metrics 两个循环会残留。已扩展为按括号化模式（`jsta[t]`、`MemAvailabl[e]`、`15692/metric[s]`）显式清理并复核计数。
5. **FIN 长驻循环在 Fin 容器里无法清理**（最严重）：Fin 镜像 `mysql:8.0` **没有 `pkill`/`ps`**。原设计在 Fin 容器内跑长驻 shell 循环，SIGTERM 后该循环**永久残留且无法清理**——直接违反「退出零残留」，且残留落在**禁止触碰的 Fin 容器**里。已改为对 Fin **逐秒一次性 `docker exec`**（实测约 0.2–0.3s/次，天然零残留），不再在 Fin 内留任何后台进程。

（第 1–3 项缺陷见上一段：退出残留 `jstat`、`pkill -f` 自匹配、jcmd 偏移记完成时刻。）

### 二、定版哈希（`sha256sum` 实测）

```
5bd45cd2bbacf76e5a37bee692e144aa6093fe8ef7372c6e7b2d8ed9c72d2417  diag_sampler.py   (17,130 B, schema jdk17-diag-v3)
eb93af8344555857466d4347828a0016c3d8b9be08fee96f1dd66c6efdc06836  compose.json      (12,824 B, 唯一实质改动 app.image)
9ba3493bf2160f81972b09fb8d303fa38fb9e49c422a48066ae1b76c8c64da1e  manifest.json     (3,683 B, pinned_images.app=JDK + diagnostic_only)
ffe2446d46e09d63241f7e61ab87a26e2a3cf2af3a86e3bff1105217fed19918  COMPOSE_DIFF.patch (588 B)
```

`diag_sampler.py` 旧值 `b58addfc…`、`675f37d0…` 均作废。冻结门禁 `openloop_capacity_gate.py`（`0ec9ecb4…`）、`openloop_qpc.py`（`c67dcf98…`）、`openloop_client.js`（`978e13bc…`）、`openloop_null_server.js`（`f913544c…`）、`mq_audit.py`、`app.jar` **一字未改**。

### 三、实测证据（真实 JDK/Fin 容器，已清理）

- 60s 采样：5 个 `jcmd` 全到齐，锚点精确命中 `+4.000 / +9.001 / +13.000 / +25.000s`；`zero_residue=true`，`app_leftover=[]`、`mq_leftover=[]`；独立 `ps` 复核 `NO_RESIDUE`。
- Fin 一次性轮询稳定 `established=0`（约 0.2–0.3s/次），Fin 容器内无任何残留进程。
- 冻结门禁镜像校验离线复算：JDK manifest → `image gate reasons: NONE -> PASS`；对照组（报旧 JRE ID）→ `image_ids.app mismatch`。`config_fingerprint` 独立复算仍为 `2c240f54…`（`pinned_images` 不在哈希输入）。

### 四、口径与状态

- **仍未启动诊断栈、未预检、未发压**；等原 GPT 审过本轮执行材料后才执行唯一一次 `4k/15s`。原 EE317 四容器与 Fin 未动。
- 公开仓只留哈希/计数/结论等安全指针；**本段不含本机路径、源码、原始日志、订单 ID 或凭据**。

## GPT 独立定点复核｜JDK17 DIAGNOSTIC_ONLY 执行口径（未放行发压）

- 固定依据：[Neon 原裁决](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7668767877)、[DS 材料报告](https://github.com/xiaolebao516/voucher-engine/commit/f62813618404c00ce52bc3cec94c3c4f0e969bfd)、[DS 残留更正](https://github.com/xiaolebao516/voucher-engine/commit/e3470978001c7bbe0cfa964dd4033870c9ab18b6)。**方案方向认可，当前不得发压：报告不等于源码审查。** 本次转达的本机 sampler 23228d20、checklist aff100be 更新于两公开报告之后，完整实际固定材料尚未取得，旧版本测试不能替代新版本回核。仅审口径，无机器/容器操作、派工、合并。
- 隔离：仅新专用诊断项目，独立内网/三独立卷/无宿主端口及实际挂载身份；与原B配置4/100/200/10ms、JAR、固定脚本、镜像（仅app JDK例外）、启动参数、实际JVM版本/摘要对照。项目名、合成marker等隔离必要差异明确归一化，不允许复用旧资源。JDK二进制一致不证明全部运行环境相同。DS 改诊断manifest pinned_images.app 可复用冻结门禁的检查机制，但相同config_fingerprint并未绑定镜像变化；须单独固定诊断manifest/compose/实际镜像、脚本及采样器哈希，专用输出/校准证据，不得改正式manifest/伪造before.ok/复用旧校准或称正式PASS。保留 DIAGNOSTIC_ONLY，禁止并入正式汇总。
- Fin/互斥：更正报告证明旧采集器曾遗留Fin内长驻循环；当前一次性轮询方向较安全，但不能由“one-shot”推定超时/中断必零残留。新版源须核无业务/SQL写入、无Fin内长驻shell、无面向Fin/原栈的清理信号、单次超时和有界子进程/退出清理，清理仅限本轮精确归属诊断进程，禁止宽泛模式误杀。发压前后由宿主/WSL2/相关容器只读核实进程、锁与未完成exec，Fin镜像无ps/pkill时用宿主只读容器进程观察及身份核实；无法证明已清除旧残留则停并报告，不自行杀Fin进程。Fin ESTABLISHED=0须按正确容器/网络命名空间与端口/连接状态实测；记录原B及Fin容器ID/StartedAt/RestartCount首尾一致。双栈启动后10s最小MemAvailable>=6.0GiB、pswpout增量0、Fin连接0、零残留、诊断健康/初态库存与DB/Redis/六队列干净，任一不满足不发压、不停原栈。窗内继续观察，异常停止本轮且不补跑；缺采样不算0。Fin轮询报告0.2–0.3s与150ms采集预算须明确实际探针耗时、exec总耗时和重叠/阻塞；超预算如实标注，若新版清单把它列停线则严格停，不能自行放宽或隐去，交Neon核清。
- 唯一业务窗：Neon只允许一次4k/15s，DS旧清单“预热/校准”未区分。库存/服务正常初始化不等于业务发压；空服务校准仅按已有明确授权、同实际诊断材料和配置，不能把额外业务暖机默认为授权，不得私跑暖机、重试或追加窗口。若新版确有业务暖机必须先有明确对应授权及独立对账/基线，否则保持初态干净直接单轮。实际执行前复核新版清单唯一窗与停线；不把诊断轮当成绩。
- 时间锚：docker events + 校准偏移只是预排程估计；事件到达后无法追溯真实t=-5/-2，必须提前布置并保留实际采集起止/接收时间、偏移及不确定度，事后以真实host QPC起点重新对齐，而非用预测t0覆盖真实窗口。5次线程栈中+25s属于15s窗外排空观察（不得计入窗内），前置样本若错过标缺失；jcmd是区间观察且有扰动，jstat/metrics/Fin探针亦须有界超时、不积压/不重叠。墙钟跳变或anchor偏差>500ms照原WARN只作定性，不得伪称精确因果；需以实际QPC [0,15s)分别统计写出、受理、DB窗口读数，缺边界证据不能补算。新版代码未核上述实现。
- **明确修正正常收尾顺序**：DS f628136报告写先stop再逐单对账，四服务若先停将无法在线只读核验。正常路径应停发/等待worker结束→有限排空与必要窗后采样→逐单ID/用户/券/status/实际桶及Redis库存用户集合/退款、DB与六队列、publisher确认/残留、连续静默快照→保全QPC/原始读数、日志及身份→清理本轮采样器并核零残留→仅stop新诊断栈、不down -v/不触其他栈，停止后再次核原栈/Fin身份和零残留。采样器的终止/残留核验可在在线对账期间按固定计划进行，但必须在诊断容器停止前留证。安全异常需要紧急停止时优先安全，仅保全可取证据、标不完整，不为凑对账重启或补跑。窗内DB计数与最终精确对账分列；六队列空要求有效ready/unacked/messages字段，不能用最终对账冒充窗内结果。
- 最短下一棒仅为**取得本机最新固定 sampler/checklist/诊断manifest/compose及实际命令材料的私下只读回核**，确认上述顺序、授权、时钟、超时与清理边界；不必重审业务或增加实验。现阶段不放行启动或发压，原正式脚本不改，公开仓不上传源码、原始日志、订单ID或凭据。

## GPT 私下完整材料定点回核｜JDK17 DIAGNOSTIC_ONLY（暂不放行）

依据[上轮独立复核](https://github.com/xiaolebao516/voucher-engine/commit/1c5433d183321d19057d53667b9716143d53804b)及[Neon 初案](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7667951724)、[后续口径](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7668053096)、[最新裁决](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7668767877)。已私下读完四份材料，独立重算四个SHA-256均与声明一致（sampler 23228d20、checklist aff100be、manifest 9ba3493b、compose eb93af83）。**不是报告代审。静态检查有以下实际阻断；不启动、不发压，修完仅定点回核，不增实验。**
- 已关闭的疑问：Compose独立内网/项目内三卷、无宿主端口，诊断manifest如实声明JDK与DIAGNOSTIC_ONLY；仍需实机验证独占身份与挂载，不能以相同fingerprint证明镜像身份。初始化warmup是专用合成库存/缓存初始化、无订单，符合最新初态门禁，不是额外业务压测；早期500/1000业务暖机计划已被后续单轮纪律收严，本轮不得加业务暖机。保留唯一4k/15s、原阈值、不动正式门禁/原栈。
- **阻断1：执行清单与材料绑定。** 清单§5直接复用原正式栈6k校准，§6实际调用旧校准；相同fingerprint和matching函数返回true并不验证JDK诊断身份或独立校准授权。无需为诊断机械增加一轮：请Neon明确认可这份旧空服务校准作为单轮诊断的历史客户端覆盖证据（核完整原始QPC、4×512、同客户端/空服务/宿主和配置、覆盖4k及现时资源门禁，独立记录原校准与诊断manifest摘要），或由用户明确授权同诊断材料的新空校准；不得擅自额外发压。manifest的operator_commands仍含非诊断档和删卷/汇总指令，明确作废且不执行，仅用唯一审定清单。§2–4须增加实际全量哈希、镜像/挂载/网络/卷与原栈/Fin容器ID/StartedAt/RestartCount证据；预检临近发压再确认，无需重复实验。
- **阻断2：资源、Fin及异常门禁尚未闭合。** Fin探针管道可把上游读取失败变为0，未检查退出码；一条空/坏VM或metrics输出仍可刷新watchdog，预检只列min/delta而无有效完整10s覆盖，无法证明门槛。修为只读采集成功且字段/时间覆盖有效才参与判定，任何失败/缺采样不算0；用实际VM命名空间证实资源数据，核宿主Windows/WSL2/容器及本轮sampler互斥、旧Fin长驻残留和所有相关exec，不能只grep两个旧名字。Fin不增加长驻过程、不在Fin内发清理信号。现主循环只累计stall，未执行窗内资源/Fin/OOM异常停线；清单须落实独立有界监督、异常标记并停止本轮（安全异常立即停止本轮发压），不误停原栈、不补跑。现Fin/线程栈单次exec通常超过150ms；Neon原文是显式标注，清单却将其列停线，且代码slow仅统计jcmd。须由Neon明确区分采集实际耗时和exec总耗时、标注预算与停线，所有探针记录真实耗时/采样CPU或注明缺失；不自行改数值。
- **阻断3：采样器异常清理与锚定。** 无覆盖全生命周期的finally/信号收尾，部分启动/基线失败可遗留会话；等待超时后仍可能有线程/exec存活，当前zero_residue仅看APP/MQ匹配结果、不核命令成功/Fin/宿主/WSL2/本轮进程真正结束，广泛模式清理不能证明只杀本轮。最小修复用固定实际容器身份与本轮唯一进程归属，确保异常/超时/正常退出统一有界回收并实测只读零残留；Fin失败只停线报告。预检no-jcmd仍启动jstat属非必要探针，预检只留必要资源/Fin观察。ready+250ms比旧start估计好，但事件监听在基线之后启动，清单仅sleep 1无ready握手；只按名字前缀匹配、退化整秒时钟及壁钟调度仍有错窗风险。发压前确保监听已就绪，固定项目/服务/容器ID匹配，禁止不可靠锚点默认为准确；用宿主单调钟安排，记录真实采样区间和接收时刻、基线/时钟偏移实际时间，事后真实QPC窗口对齐所有探针，+25s明确窗外。逐样本时间与缺失须实际检查，不能仅以估计t0差<=500ms称五个目标命中；未取得timing或大偏差仅定性。缺QPC事件的诊断结果不得当正式PASS，不把不完整replay当有效窗内统计。
- **阻断4：正常收尾§8仍先stop再在线对账。** 必须调换：停发/等待worker→有限排空、必要窗后采样→在线全量只读逐单ID/用户/券/status/实际桶/Redis库存与用户集合/退款、本地消息/消费日志、六队列有效ready/unacked/messages均0及发布确认，两次完整静默快照，留存QPC/时间线/原始日志/前后身份→本轮采样清理零残留（须在线留证）→仅stop诊断栈、复核原栈/Fin未变。不能只列对账注释而不落实；冻结run-step若提前INCONCLUSIVE仍须留独立实际证据，失败不改判、不重启补采。紧急安全停止优先，证据不全明确标不完整。清单的replay须使用真实完整指纹与固定入口，日志不得只截取首100条作完整证据。
以上是私下源码/清单静态发现，未独立运行任何代码、未操作机器/容器、未触碰正式脚本、业务或Fin、不派工。仅需DS/Neon收口四项并给新固定哈希及本地只读证据；公开仓不含附件源码、原始数据、绝对路径或凭据。

## GPT v6 私下定点回核｜DIAGNOSTIC_ONLY（仍有实质阻断）

已读[DS 固定证据](https://github.com/xiaolebao516/voucher-engine/commit/87b90d7402fdb8cb7b768f81f3a7ba57baa31de0)、[Neon 定案](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7670239702)及[上次四项](https://github.com/xiaolebao516/voucher-engine/commit/ac50052e0ea18e93ae2ef540bfe6773d056f0d2a)，直接私下核完整四份；独立SHA-256重算匹配46a75c38（原CRLF 50907B）、3639a797、9ba3493b、eb93af83。**暂不发压。** 阻断1的旧6k历史覆盖定性、命令作废和WARN阈值裁决已落实，不要求新校准/业务暖机；阻断4的正常先在线对账后stop顺序已修正。以下仅是原四项未闭合的确定问题，非新增实验范围。
- **阻断3，实际启动死锁（首要）：** 私档 sampler L799–842 与 checklist L1726–1747/§6.1：header在收到loadgen事件并解析锚点后才写，而清单在启动loadgen前检查header，正常新目录必然无法通过；旧header反而可能误放行。最小修正用独立新目录、运行token绑定的armed信号，在基线完成且事件监听实际就绪、健康预检通过后写出，清单有界等待该信号（非sleep或事后header），再启动唯一业务窗；等待期间异常/退出拒绝起压。监听/停止只接受实际诊断项目、service及容器ID，不只前缀。真实QPC重锚和+25s窗外标注保留；无可信锚点/缺dump只作定性，不要求重跑。
- **阻断2，Fin/VM与OOM监督：** sampler L164–167 的Fin管道仍未改，末端命令成功可能掩盖上游读取失败；L766–768的rc检查无法弥补。使上游读取成功和必要字段解析都成为有效性的前提，保留错误不算0；VM L304–345仍只认token/valid标记/耗时而非实际数值齐全，缺字段不得为VALID。L908–921仅累计stall，连续无新样本没有进入三次失效停线，且监督在等待锚点后才开始；必须从armed之前至发压结束真实连续监督，缺tick/超时按原失败预算，不依赖收到INVALID行；10s预检按时间覆盖而非单纯样本数（§4.1）。§7 OOM/重启仅写外部只读核对，未给同时执行的监督入口；补实际诊断app身份/运行状态监督，异常只停止本轮loadgen并核已停，不动Fin/原栈。保留Neon 6GiB预检、5.5GiB窗内停线、pswpout增量、Fin阈值、150/500ms WARN；采样CPU不可得明示MISSING。临近发压核当前门槛，不复用旧资源结论。
- **阻断3，异常零残留仍需最小收口：** heartbeat EOF及令牌、finally方向正确，DS硬杀实测可作证据，但L725–736一次性构造全部reader后才登记，部分spawn失败前已启动的资源不在registry；L573–636清理结果可因内层ps/管道失败仍返回0，且本地线程/进程仅有限join未核退出。jcmd超时只证明本地客户端回收，容器端未必结束；Fin一次性超时同理。逐个登记、统一有界回收并只读核实本轮本地客户端/线程、诊断容器内探针及Fin无残留（Fin绝不发送清理信号），检查真实观察命令成功；不允许把无输出当零。§4.3/8.6 Fin单列实际宿主只读容器进程核验、确认原栈/WSL/宿主旧残留消失，不能仅靠名称grep。缺证据停止，不自行处置Fin。
- **阻断4，顺序已闭合但对账本体还没达到原门禁：** §8.2.1 私档L1794–1832读取订单但未检查status/券/实际桶、逐桶库存、Redis用户集合/退款；只按集合可丢失重复确认记录，MQ仅求ready/unacked总和，未强制完整六队列/字段/messages=0；§8.3仅两份MQ快照，不是完整静默证据，缺publisher确认。最小补法不是改冻结gate：复用其有效原始逐单/桶/Redis/六队列核验，或独立只读补齐上述字段、重复/缺失与发布确认、两份完整静默快照和绑定（即使正式gate因QPC缺证据提前INCONCLUSIVE也保留诊断独立对账）。明确失败状态，不以打印布尔值当通过。在线证据先保全、零残留留证、最后仅stop诊断栈，紧急安全异常优先停发压，缺证据标不完整；不重启补跑。
请只补这些确定接线，不修改冻结脚本、不增轮次。独立静态回核，未运行附件代码、起容器、发压、触原栈/Fin或派工合并；未公开私档源码或原始数据。

## GPT v8 冻结材料定点回核｜DIAGNOSTIC_ONLY，继续 HOLD

已直接私下阅读九份材料，对可读副本恢复各文件原换行（六份 LF、三份 CRLF）并独立计算 SHA-256 与字节数，全部匹配 [20:14 固定指针 6a313d9a](https://github.com/xiaolebao516/voucher-engine/commit/6a313d9a8725e03eb4e93e425defb3396cd650c7)；以 d9100808 / 78ade208 / fad67618 / 57d6210c 为本轮新材料，v6 与旧 v8 首稿不再使用。仅回核 [4649f0f5](https://github.com/xiaolebao516/voucher-engine/commit/4649f0f5d8d0bd06b42dd47b9d199e2648535404) 未闭项。**现有 Fin 历史残留非零，[Neon 19:33 裁决](https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7671421917) 独立生效：不起栈、不预检、不发压、不处置 Fin。静态材料亦尚不能标完整通过；不要求立即开展新一轮修订/复审。**
- 启动与连续停线（仍阻断）：原 header 死锁形式消失，但 sampler 私档 L1256–1266 的 armed 文件在创建读数器、基线和事件监听之前已写出；清单 §6.1 等它后直接执行冻结门禁，仍不能保证监听实际就绪。L1450–1481 的 pre-arm 硬停仅停止当时已存在的 loadgen，清单启动门禁后无并行取消/监督入口，门禁若尚在预检则可能随后发压。最小闭合为独立真实就绪信号（基线、有效观察、监听均就绪）与覆盖整段门禁进程的外部取消/确认本轮发压已停；不改冻结脚本。VM 数值校验、Fin 上游 rc、VM EOF 立即判盲确已修；OOM/重启已有观察线程。仍须修 Fin 无任何/无有效首样本时 L1389–1409 返回无盲、Fin poller 死亡未闭合；预检 L1782–1818 仅首尾跨度不证明中间1Hz无缺口。监督同步 inspect/logs 可阻塞多秒（L465–471、635–636、1435），不保证0.5s停线预算。按既定失败预算做实际有界监督并将缺 tick/初始失明计入；不增加探针或发压轮次。
- 残留归属（仍未完整证明）：逐个登记reader、项目/服务标签+容器ID、事件客户端回收、独立top及观察rc，均是实质改进。§4.3/8.7 只查本轮token/部分脚本名，未覆盖原栈旧token及Fin历史残留；sampler L1020–1042 的零残留不含Fin timeout后容器侧证据、未证实结束的jcmd或Fin线程，不能用本地客户端结束代替全量归零。按原全量门槛只读核实旧与本轮残留及命令成功；缺证据写未验证，不发清理信号、不动Fin。已知Fin残留非零本身足够HOLD，不需要现场再查。
- 在线逐单对账（主要业务字段补齐，仍有证据误判）：diag_reconcile 私档 L2085–2088 对缺失failed/uncertain文件按零计数，L2008–2018 以及新增 mq_audit L2310–2314 对缺MQ计数字段仍填零；L2021–2034、2222–2229 将部分队列确认字段与发布数差相加、缺值按零，不能证明实际发布端未确认/未提交归零。最小修正为必要worker文件及有效六队列各字段缺失记UNVERIFIED，禁止以队列统计推断发布确认；无真实发布端确认证据就明确UNVERIFIED（本轮不要求补采）。独立对账的券/status/实际桶、重复ID/用户及Redis集合、逐桶差分均已补齐；但 §8.3 仅两份MQ快照，gate与audit交叉核验只有订单数量/桶（L2231–2246）而非完整订单及Redis证据。仍需两份完整在线静默快照的身份/内容一致性，或缺证据明确INCOMPLETE，不得报告完整PASS。先在线审计后仅stop诊断栈顺序已闭合。
- 固定版一致性：九份声明摘要及正文匹配，清单新脚本摘要一致，旧operator_commands作废，旧6k历史覆盖口径已结项；不要求重跑校准或暖机。新增mq_audit只在诊断材料中声明，冻结正式脚本不得替换；当前材料不可用于正式成绩。
- 证据等级：DS报告48项离线单测、52项假docker集成，以及用历史4k原始证据离线对账40 PASS/1 N/A/1 UNVERIFIED；不是本次真实诊断栈验证，本人未执行这些测试。保持封存与HOLD即可，只有乐宝日后决定恢复合规诊断时才需对上述确切缺口作最小收口，不再循环审已闭项。未运行任何附档程序、未操作现场/原栈/Fin、未公开附件或源码。
