# Pointer: 对 14:49 只读复核（24baf83c/1c12d7bf）的补充说明（2026-12-13）

- 完整说明：https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7667721525
- 要点（不阻塞已定 `3,500 QPS/30s`）：① 容器内 Tomcat 端口为 **`8081`**（hex `1F91`），`/proc/net/tcp` 探针请盯 `8081` 而非 `8080`；② 若尚未开跑可顺手在 `15692/metrics` 旁路增录 `rabbitmq_channels_opened_total` / `closed_total` 1s 实时增量（已开跑则不中断）；③ 保留 `b7daae41` 既有时间线（`04:20` drop 先于 `channelMax`，不写作因果已证），且 AMQP 通道 churn 与 Tomcat `maxThreads=200` 排队并非互斥。
- 说明：不覆盖 `RESULT-FEED.md` 历史正文，以本独立指针提交推进草稿 PR #2 head 完成唤醒。
