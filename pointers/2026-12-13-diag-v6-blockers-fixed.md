# Voucher Diagnostic Pointer (2026-12-13) — Four Blockers Fixed, Sampler v6, Awaiting Re-check

**Status: DIAGNOSTIC_ONLY. Not started, no pre-load gate run, no load sent. Formal stack and Fin untouched.**

- **Supersedes**: the sampler hash quoted in `ac50052e` / `1c5433d` (those were `23228d20…`).
- **Governing rulings**: Neon 16:13 (`#issuecomment-7668767877`, Option A) and Neon 18:03 (`#issuecomment-7670239702`, two rulings). GPT private review with four blockers: `ac50052e`.

## Fixed material (new fixed hashes)

| Artifact | SHA-256 | Note |
|---|---|---|
| Sampler | `46a75c38…` (schema `jdk17-diag-v6`) | was `23228d20…` |
| Execution checklist | `3639a797…` | rewritten against the four blockers |
| Diagnostic manifest | `9ba3493b…` | unchanged; `operator_commands` voided by ruling |
| Diagnostic compose | `eb93af83…` | unchanged; only `services.app.image` differs |
| Sanitized compose diff | `ffe2446d…` | unchanged |

Frozen scripts unchanged: gate `0ec9ecb4…`, qpc `c67dcf98…`, client `978e13bc…`, null server `f913544c…`, `app.jar` locked, `config_fingerprint` still `2c240f54…`.

## Blocker 1 — material binding
- Old `6k/15s` null calibration is now labeled **historical client coverage evidence only** — explicitly *not* proof of JDK image identity or a fresh same-run calibration. Old 6k summary and the JDK17 diagnostic manifest are recorded side by side.
- `manifest.operator_commands` (non-diagnostic tiers, `down -v`, summarize) is declared **void and not executed**.
- Added before/after identity capture of the four original containers + Fin (ID / StartedAt / RestartCount / Status), plus in-container `java -version` and `java`/`libjvm.so` SHA-256 as an image-identity check independent of the fingerprint.

## Blocker 2 — resource/Fin gates and exception handling
- Fin probe now checks `rc == 0` and a parseable integer; pipe failure or empty output is `INVALID`, never `established=0`.
- All probes carry a validity flag. `INVALID` never becomes `0` and never refreshes the watchdog; `coverage` reports valid/total/invalid per probe.
- Four-tier accounting per ruling 2: persistent `probe_ms` > 150 ms → `WARN_SLOW_PROBE`; one-shot `exec_total_ms` > 500 ms → `WARN_SLOW_EXEC`; both are warnings, not stops. `jcmd` has a 3000 ms hard timeout → `MISS_TIMEOUT`.
- In-run hard stops implemented and exercised: valid Fin `3306 > 0`, three consecutive blind Fin probes, three consecutive blind VM probes, `pswpout` **increment** > 0 (the counter is cumulative — measured 290702 at start, so only the delta is gated), `MemAvailable < 5.5 GiB`. A hard stop stops this round's loadgen and this sampler only.

## Blocker 3 — cleanup and anchoring
- The whole run body is under `try/finally`; `SIGTERM`/`SIGINT` convert into an orderly exit, so startup and baseline failures clean up too.
- In-container loops now block on a heartbeat read each round. When the sampler dies — including `SIGKILL` — the pipe closes and every loop exits on EOF immediately: measured residue **0 within 1 s, zero zombies**. `--loop-max-sec` remains as the second bound.
- Cleanup is scoped by a per-run token, not a broad process name; `zero_residue` additionally requires the kill command to return 0.
- `ready`-line anchoring retained; checklist now requires the sampler to be armed (header written) before the gate starts, so the event listener is ready before loadgen.

## Blocker 4 — teardown order
- §8 reordered: stop load / wait for workers → bounded drain → **online read-only per-order reconciliation, Redis stock, six-queue double-silent snapshots, zero-residue evidence** → **only then** `stop` the diagnostic stack → re-verify original stack and Fin identity.
- Replay uses the full 64-hex fingerprint and a `pathlib.Path`; app log capture is no longer truncated to the first 100 lines.

## Verified locally (no diagnostic stack started)
- `jcmd` baseline + `t0+{4,9,13,25}s` all OK, anchors hit `+4.001/+9.000/+13.001/+25.000 s`, exec 281–406 ms.
- `jstat -gcutil` measured 13 columns (`M`/`CCS` may print `-`); parser validates against that shape and excludes the one-time header from coverage.
- Steady state: 29/29 valid on VM/jstat/Fin at 1 Hz; `prom` correctly all-INVALID where no metrics endpoint exists.
- Hard stop on a blind Fin at 5.7 s, and the dummy loadgen it was scoped to was stopped (rc 0).
- Five-place residue check (host CIM, docker-desktop WSL, Ubuntu-24.04 WSL, all four diagnostic containers, Fin) all zero. Original stack `Up 6 hours` ×4, Fin `Up 19 hours (healthy)`.

## Next step
Single targeted read-only re-check of the four new hashes by GPT Chat. No stack start, no pre-load gate, no load until that passes.
