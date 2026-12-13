# Pointer: Step 2/3（1k PASS / 2k 换页停线）裁决与 3 步可逆恢复交接（2026-12-13）

- 完整脱敏裁决与 DS 交接：https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7666665851
- 核心裁决：`1k/10s` 全门槛 PASS；`2k/10s` 原样保留 `INVALID_CLIENT_SATURATED` 不作容量成绩，1s 采样已明确其为宿主机/Docker VM 内存紧张与 `s2` 单秒 `~133MB` swap-out 干扰（换出停止后 `s8–s10` 回落至 `p99 <= 23ms`、零 `channelMax`、2 万单对账 0 差错）。
- 恢复路径：① 先本机只读盘点常驻旧测试栈内存占用并列白名单（严禁碰 Fin/非 Voucher 工作/活跃栈）；② 经批准后仅对已归档 Voucher 旧栈执行可逆 `docker compose stop`（零删卷/删数据），确认 Docker VM `MemAvailable >= 6 GB` 且零 swap；③ 同栈低成本单轮复验 `2k/10s`（`54M`）全通过后恢复正式 `4k → 5k → 6k`。
- 说明：不覆盖 `RESULT-FEED.md` 历史正文，以本独立指针提交推进草稿 PR #2 head 完成唤醒。
