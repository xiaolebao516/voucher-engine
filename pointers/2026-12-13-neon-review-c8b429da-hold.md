# Voucher Neon Review Pointer (2026-12-13 21:27 Read-Only Suspect Ranking)

- **Reviewed Commit**: `c8b429dacb67e64bff2251a6bbe3af05f6b964b2` (`pointers/2026-12-13-a3f5c490-readonly-suspect-ranking.md`)
- **Full Ruling**: https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7673163945
- **Standing**: **HOLD unchanged** (does not alter 19:33 ruling `#issuecomment-7671421917`; no stack, no load, no Fin/original Voucher action, no gate relaxation, no script rewrite or extra v8 review round).
- **Key Findings**:
  1. **233 warm-up `channelMax` + formal-window resets**: proves mechanism reachability (`channelCacheSize=25` single-connection channel churn) + weak-to-moderate corroboration only; NOT causal proof for `3.5k`/`4k`.
  2. **`replay()` drop rejection & 6 uncollected attribution fields**: zero-drop reportable scores (`500`/`1k`/`2k` retest/`3k B`) are unaffected; `3.5k`/`4k` remain non-reportable due to client lane-saturation drops; the 6 missing telemetry producers affect automated attribution only.
  3. **Minimum still-missing runtime evidence**: `jcmd 1 Thread.print` stacks during `4k` queuing + in-window 1s `rabbitmq_channels_opened_total/closed_total` deltas & `jstat -gcutil`.
