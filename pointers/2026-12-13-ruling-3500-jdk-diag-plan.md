# Pointer: Step 3.5 3,500 档复核裁决与独立 JDK 诊断容器最小计划（2026-12-13）

- 完整脱敏裁决与可执行最小诊断计划：https://github.com/xiaolebao516/voucher-engine/issues/4#issuecomment-7667951724
- 核心裁决：
  1. `3.5k`（实达 `3,449/s`、p50 `376.7ms`）与 `4k`（实达 `3,378/s`、p50 `582.7ms`）同栈强可比，多投 `500 QPS` 零新增吞吐，现配置拐点可复现夹逼在 `(3,000, 3,500]`；当前可报有效开环成绩仍为 `3,000 QPS`（3k B），`3.5k`/`4k` 原样保留 `INCONCLUSIVE_MISSING_EVIDENCE`，**不把当前停线当结案**。
  2. 重大新线索：`/proc` 见 `app` 总线程由 `160` 暴涨至 `1,044`（除 Tomcat `exec` `+190` 外，另有 **`+694` 个非 Tomcat 线程**暴增且排空后仍驻留），须用线程栈查明。
  3. 唯一最小下一步（待授权）：不再盲压 JRE 容器，单起**同锁定 `a3f5c490` JAR 的独立 Temurin JDK 17 诊断容器**，经 `500→1000` 温和预热后跑一轮 `4k/15s` 诊断探针，同步抓 5 次 `jcmd 1 Thread.print`、1s `jstat -gcutil` 与 1s `rabbitmq_channels_opened_total/closed_total`，一锤定音锁死根因并决定是否立项优化冲 `6,000+`。
- 说明：不覆盖 `RESULT-FEED.md` 历史正文，以本独立指针提交推进草稿 PR #2 head 完成唤醒。
