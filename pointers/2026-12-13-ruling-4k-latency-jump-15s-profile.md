# Pointer: Step 4 正式 4k/30s 复核裁决与 15s 只读剖析交接（2026-12-13）

- 完整脱敏裁决与 DS 交接：https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7667108328
- 核心裁决：`4k/30s` 零换出、零 CPU 限流、零 `channelMax`、101,327 单全对账，但同口径 `write→success` 由 `1.2ms` 跃升至 `582.7ms` 并锁死 `2,048` 并发槽（实际 `~3,378/s`）。暂不改脚本、不跑 `5k/6k`，先在现活跃栈做**单步只读定位**：静态核 JVM/Tomcat 参数与 `4k s0` 50ms 分桶 + 一轮 `4k/15s`（`64M`）诊断探针配合 `t=5/10/13s` `jcmd Thread.print` 与 `jstat -gcutil` 1s 采样，一针见血区分服务端真实瓶颈（H1 单连接 AMQP 通道 churn + Tomcat 排队 / H2 Redis/锁/GC）与客户端建链反压（H3），再决定 `a3f5c490` 在 `3k–3.5k` 收口还是修发压端续跑 `4k–6k`。
- 说明：不覆盖 `RESULT-FEED.md` 历史正文，以本独立指针提交推进草稿 PR #2 head 完成唤醒。
