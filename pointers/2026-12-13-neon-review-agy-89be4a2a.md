# Voucher Neon Review Pointer (2026-12-13 AGY Extra High Triage 89be4a2a)

- **Reviewed Commit**: `89be4a2a7bf8fe3c195665050e8a59bbef38ba1` (`pointers/2026-12-13-independent-openloop-bottleneck-triage.md`)
- **Full Ruling**: https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7673307197
- **Core Judgment**:
  1. **HOLD on EE317 unchanged** while Fin residue and zero-residue gate conflict (no stack, no load, no config/gate changes).
  2. **Established (updates prior framing)**: In-window `20–50ms` onset proves `postID_lb` explodes *before* `preID_lb` (`pkInf < 200` first, `TaskQueue` saturation after); steady-state `postID_lb` is sharply bimodal (`~46% <15ms` vs `~42–43% >=60ms`); bytecode confirms hot-path internal locks (`ChannelManager`, `SocketFrameHandler.writeFrame`) + `correlated` confirm channel-withholding + unbounded `newCachedThreadPool` (`60s` keepAlive matching `+694` thread drop at `+96s`); 3s `rabbitmq-diagnostics` healthcheck is a real background CPU amplifier (`r=-0.659`).
  3. **Still Inference**: Direct in-window `jcmd Thread.print` stacks + 1s `rabbitmq_channels_opened_total/closed_total` deltas are still missing; `wb2_4k` has a consumer-config confounder (`250/500` vs `100/200`); `channelCacheSize=512` curing the collapse without hitting another single-connection bottleneck remains a hypothesis.
  4. **Single Priority Plan (respecting 1-run authorization)**: Once unblocked (clean machine / owner Fin cleanup / written waiver), run **only the baseline mechanism capture (`DIAGNOSTIC_ONLY` `4k/15s`, unchanged `app.jar` `347c2082` & `cache=25`)** first to lock the thread stacks and channel-open rate; request a separate 2nd authorization for `SPRING_RABBITMQ_CACHE_CHANNEL_SIZE=512` only if Run A confirms channel churn.
