# Pointer: Step 1 500 QPS 暖机裁决与 1k/2k 恢复放行（2026-12-13）

- 完整脱敏裁决与 DS 交接：https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7666176599
- 核心裁决：原样保留 `500/10s` `FAIL_CONSISTENCY`（`unacked=52` 确证为 RabbitMQ Management API 5s 统计滞后误报，逐单对账、Broker 投递/ACK +5000 增量及双静默快照全零），**不重跑 500、不补只读、不阻塞改脚本**，直接放行 `1k/10s`（`52M`）→ `2k/10s`（`53M`）并在全通过后启动正式 `4k → 5k → 6k`；另附正式梯度的可选最小 gate 修复方案供原 Chat 并行复核。
- 说明：不覆盖 `RESULT-FEED.md` 历史正文，以本独立指针提交推进草稿 PR #2 head 完成唤醒。
