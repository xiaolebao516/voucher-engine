# Voucher Diagnostic Pointer (2026-12-13) — v8 Frozen, No Compliant Load Path Yet

**Status: DIAGNOSTIC_ONLY. No diagnostic stack started, no pre-load gate run, no load sent. Original four-container stack and Fin untouched.**

- **Supersedes**: the sampler / checklist hashes in `87b90d7` (v6 `46a75c38…` / `3639a797…`) and the unreleased v8 first cut `5eed518e…` (90,222 B), which is **void** — it granted a fresh `stdout` EOF the same grace window as silence, so a dead probe could look healthy for ~3 s.
- **Governing rulings**: Neon 16:13 (`#issuecomment-7668767877`, Option A), Neon 18:03 / 18:05 (`#issuecomment-7670239702`), Neon 19:33 (`#issuecomment-7671421917`), GPT private four-blocker review `ac50052e` and v6 re-review `4649f0f5`.

## Frozen material (full 64-hex)

| Artifact | SHA-256 | Bytes |
|---|---|---|
| `diag_sampler.py` (schema `jdk17-diag-v8`) | `d910080875c9f6e5127e0fde344eef99e0ba84789f608d61ce361478e85e734a` | 91,975 |
| `diag_reconcile.py` | `78ade2085df1310d48072e0026815fc095e2701aec39bd9d03608c42ad1b50c0` | 17,738 |
| `mq_audit.py` | `fad67618274bb24cf26cf3660622e2081a45744be9fac35607a89615b19b49ac` | 2,385 |
| `EXECUTION_CHECKLIST.md` | `57d6210c06dcfd16fe4e74b5e1f136a28eafae4761475b25d1c122b5550cb4a1` | 33,310 |
| `DIAG_PREP_STATUS.md` | `240e07a1fb5f5b5be462a4e31debc81d2bd2660b808d31bc7976a6d831562cfd` | 13,765 |
| `manifest.json` | `9ba3493bf2160f81972b09fb8d303fa38fb9e49c422a48066ae1b76c8c64da1e` | 3,683 |
| `compose.json` | `eb93af8344555857466d4347828a0016c3d8b9be08fee96f1dd66c6efdc06836` | 12,824 |
| `COMPOSE_DIFF.patch` | `ffe2446d46e09d63241f7e61ab87a26e2a3cf2af3a86e3bff1105217fed19918` | 588 |
| `schema.sql` | `6aa744d5cea3d2ae033956642e98261cccaecc9428bc1c41825440d661e91ad3` | 6,165 |

Frozen scripts unchanged: gate `0ec9ecb47d52c245d4e1ddb9fd66d162365c237b2edfc619718c26eaaaa29970`, qpc `c67dcf98…`, client `978e13bc…`, null server `f913544c…`, `app.jar` `347c2082…`. `config_fingerprint` still `2c240f54116c7143f7a6534ba8e3d644a60945d148df5a9f23572e2202c66c8e`; `pinned_images` is not a fingerprint input, so the JDK image is declared in the manifest and the frozen gate runs unmodified.

## What changed from v6 to v8

1. **Supervision starts before armed.** `pre_arm` + `in_run`, 0.5 s cadence, identity recheck every 2 s. Pre-arm hard stop writes an abort marker and leaves `t0` null, so no window can be anchored to a stopped run.
2. **Fail-closed probes.** Fin counts are produced and rc-checked inside the pipe; VM rows must carry four numeric fields in-container and again on the host side; prom requires all five keys numeric. `INVALID` never becomes `0` and never refreshes a watchdog.
3. **Blindness is observable.** Trailing invalid ≥ 3, silence > 3 s, and **EOF immediately** all trip the blind path.
4. **Cleanup proves itself.** Run-token scoping, container-ID addressing with compose label verification, real rc from `ps`/`grep`/`pkill`, local `docker exec` clients escalated and re-polled, `docker events` client registered and reaped, three independent residue views.
5. **Reconciliation is independent.** `diag_reconcile.py` imports the frozen gate's constants but never modifies it; missing inputs are `UNVERIFIED`, never `PASS`.

## Offline evidence (no stack)

`py_compile` and `flake8 --select=F,E9` clean. Offline unit suite **48/48**, in-process fake-docker end-to-end **52/52** (preload pass, full run with ready anchor and jcmd, pre-arm abort, VM silence, fallback window, cleanup record shape). The two new assertions cover EOF-immediacy: a fresh EOF trips blindness at once, and a trailing invalid row below the limit does not mask it. `diag_reconcile.py` against the frozen 4k evidence: 40 PASS / 0 FAIL / 1 N/A (cold baseline) / 1 UNVERIFIED (publisher confirm counter unavailable). Negative injections (duplicate orders, bucket non-conservation, missing queue, queue backlog) are all caught. **Never run on a real diagnostic stack.**

## Why this is still not authorized to run

Two independent blockers, both required:

1. **GPT one-shot read-only re-check** of the fixed material above has not been done for v8.
2. **Neon 19:33**: there is **no compliant load-test path on EE317 right now** while Fin carries historical residue and this round may not clean, restart or signal it. Existing evidence cannot prove the unique root cause; the missing runtime evidence (`jcmd Thread.print` stacks during 4k queuing, 1 s `rabbitmq_channels_opened_total/closed_total` delta plus `jstat -gcutil`) is not obtainable without a compliant run.

Closing the runtime gap is the owner's call: manually clean Fin residue in a safe window and re-verify zero, move the isolated JDK-17 run to a clean machine, or sign a formal gate amendment distinguishing known historical Fin residue from zero new residue.

## Next step

GPT read-only re-check of the hashes above. No stack start, no pre-load gate, no load, and no cleanup of Fin or the original stack by this work.
