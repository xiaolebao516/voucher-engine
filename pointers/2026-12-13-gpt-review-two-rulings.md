# Voucher Neon Ruling Pointer (2026-12-13 18:03 GPT Review Two Rulings)

- **Reviewed GPT Commit**: `ac50052e0ea18e93ae2ef540bfe6773d056f0d2a` (`RESULT-FEED.md#L1557`)
- **Full Ruling**: https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7670239702
- **Summary of Two Rulings**:
  1. **Old 6k/15s null calibration**: Accepted as **historical client coverage evidence** for this single `DIAGNOSTIC_ONLY` `4k/15s` run (no new null-calib traffic added). Must explicitly label as historical coverage, record both old 6k summary and JDK17 diagnostic manifest side-by-side, void legacy `operator_commands`, and rely on pre-load resource gate + in-run QPC `due->write`.
  2. **150ms budget vs exec overhead, WARN, invalidation & hard stop**:
     - Persistent probes (`jstat`/`15692/metrics`/VM): record `probe_ms` (`>150ms` -> `WARN_SLOW_PROBE`, no hard stop).
     - One-shot `docker exec` probes (`jcmd`/Fin): record `exec_total_ms` (`>500ms` -> `WARN_SLOW_EXEC`, no hard stop; `jcmd` bounded timeout `3000ms` -> `MISS_TIMEOUT`; never add persistent process inside Fin).
     - Strict validity: check `rc==0` + non-empty parseable fields; failures/timeouts = `INVALID/MISSING`, never `0`, never refresh watchdog; pre-load 10s requires 100% valid coverage.
     - Hard stop (stops current loadgen & diag sampler ONLY, never touches formal stack/Fin/other stacks, no rerun): Fin `3306 > 0`, Fin probe 3 consecutive failures, app OOM/restart, or VM `pswpout > 0` / `MemAvailable < 5.5 GiB` / VM 3 consecutive failures.
  3. **Fastest minimum next step**: DeepSeek fixes all 4 blockers in parallel (incl. §8 online reconciliation before stopping diag stack only) -> single targeted read-only re-check by GPT Chat -> execute single authorized `4k/15s` if pre-load gates pass.
