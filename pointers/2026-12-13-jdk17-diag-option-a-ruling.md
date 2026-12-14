# Voucher Neon Ruling Pointer (2026-12-13 16:11 JDK 17 Diag Prep)

- **Reviewed DS Prep Commit**: `6806c9322100bb4e9a9f0a5f41f1dfaf1346193f` (`RESULT-FEED.md#L1341`)
- **Full Ruling & Equivalent Verification Protocol**: https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7668767877
- **Core Ruling**:
  1. **Choose Option A, reject Option B**: Keep `openloop_capacity_gate.py` (`0ec9ecb4…`) and all frozen scripts untouched; tag this run `DIAGNOSTIC_ONLY` (excluded from formal capacity).
  2. **NOT execution approval**: Pending independent review of `diag_sampler.py` (`cf5b61b9…`) and exact execution materials by GPT Chat.
  3. **Hard pre-load gates (with both stacks up, zero pause of formal stack or Fin)**: 10s min `MemAvailable >= 6.0 GiB`, 10s `pswpout = 0`, Fin `3306 ESTABLISHED = 0`, zero leftover `sidecar_sampler`/`proc_probe` on **host + WSL2 + containers**, clean DB/Redis/MQ initial state. Any failure stops before load.
  4. **Equivalent verification**: 1-field compose diff (`jre -> jdk`, byte-identical `java`/`libjvm.so` hashes), locked `app.jar`/`init.sql`/`config_fingerprint`, single `4k/15s` run, post-run 1:1 order/stock reconciliation & dual-quiet queue drain via unmodified `openloop_qpc.py` & `mq_audit.py`.
