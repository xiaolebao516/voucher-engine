# Voucher Neon Alignment Pointer (2026-12-13 15:14 Astra Audit)

- **Audited Astra Commit**: `88fac8c5451037ea5a617a3fc7a9c0df3c95328e` (`RESULT-FEED.md#L1091`)
- **Full Ruling & Aligned JDK 17 Diagnostic Protocol**: https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7668053096
- **Key Decisions**:
  1. Adopt Astra's substantive corrections: Beijing `14:52:56.095` window, host-QPC `[0, 30s)` figures (`103,474` write / `102,390` success / `101,243` DB), no strict knee / `3,450/s` cap / linear drain rate; note `4k` 23-tick leftover sidecar overlap & `/proc` guest-clock/overhead flaw.
  2. Keep independent judgment: Snowflake bounds (`pre-ID >= 284–482ms`, `post-ID >= 52–53ms`) still allow downstream backpressure (`200 / 0.053s ≈ 3,774/s`); single isolated same-JAR JDK 17 `4k/15s` run remains the fastest decisive step.
  3. Perturbation & clock discipline: PID-locked zero-overlap sidecar, drop `/proc/1/task/*` loops, unified host monotonic + UTC epoch clock with `t=-5s` offset check, 5-shot `jcmd Thread.print` + `jstat -gcutil` + `15692/metrics`.
  4. Prep & safety gate: offline image/config prep requires zero pause of formal stack or Fin; before sending load, require `MemAvailable >= 6.0 GiB` & 10s `pswpout = 0` & Fin `3306 = 0` with both stacks up, otherwise pause before load and request explicit authorization for reversible `docker compose stop` of the formal stack.
