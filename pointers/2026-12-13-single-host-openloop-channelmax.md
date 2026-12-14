# Pointer: 单机开环基准调研与 2k/5s 暖机 channelMax 只读取证交接（2026-12-13）

- 完整脱敏结论与只读取证清单：https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7665899801
- 摘要：基于 k6、RabbitMQ 与 Spring AMQP 3.1.4（匹配 Spring Boot 3.2.5）一手官方文档，推翻前案“冷栈直冲 2k/5s 暖机”做法，改用两段温和暖机并明确三类瓶颈判别；当前 `2k/5s` 出现 `AmqpResourceNotAvailableException: The channelMax limit is reached` 后暂不放行 4k/5k/6k，待 DS 完成 5 项本机只读取证后按 A/B/C 分支放行或定性。
- 说明：因当前 GitHub MCP `get_file_contents` 不返回 `RESULT-FEED.md` 正文，本指针文件仅用于安全推进草稿 PR #2 head 提交以触发唤醒，不覆盖 `RESULT-FEED.md` 历史记录。
