# Voucher Engine

用 Java 17 和 Spring Boot 实现的抢券、核销与超时退库服务。项目在本地开环压测中跟踪每笔已受理订单，观察异步写入能否跟上请求，并核对数据库和 Redis 库存。

**历史实测** · 计划 18,000 请求/秒，MySQL 窗口内约 **17,609 单/秒**，HTTP 响应 P99 **25.1 ms**。排空后 **810,000** 笔受理订单与数据库逐单匹配。[结果 JSON](https://github.com/xiaolebao516/voucher-engine/blob/b348a2c935991c64cb7063a0313b6dc03804a5b0/evidence/v4_race_fences/qpc18k_45s_strict_verdict.json) · [实验配置](https://github.com/xiaolebao516/voucher-engine/blob/b348a2c935991c64cb7063a0313b6dc03804a5b0/configs/v4_fences_qpc18k_45s.manifest.json) · [业务版本 a5755ed](https://github.com/xiaolebao516/voucher-engine/commit/a5755ed4516a3fbcff68d32bd0c813d33261aac2)

## 一张券如何完成交易

```mermaid
flowchart LR
    A["抢券请求"] --> B["Redis Lua<br/>去重、预扣、记录 Pending"]
    B --> C["RabbitMQ<br/>发布与确认"]
    C --> D["批量消费"]
    D --> E["MySQL<br/>写订单、扣库存桶"]
    E --> F["核销"]
    E --> G["超时退库<br/>同事务写 Outbox"]
    G --> H["Redis Pipeline<br/>逐单幂等返还"]
```

- **受理与提交**　[抢券接口](src/main/java/com/engine/voucher/service/VoucherOrderServiceImpl.java) 调用 [Lua](src/main/resources/lua/seckill.lua) 后通过[复用的发布通道](src/main/java/com/engine/voucher/config/StripedPublisherConnectionFactory.java)发消息。HTTP 成功表示请求已受理。[发布确认](src/main/java/com/engine/voucher/config/RabbitConfirmConfig.java)触发 Pending 清理，消费者在数据库事务提交后才确认消费。
- **降低锁竞争**　[批量消费者](src/main/java/com/engine/voucher/mq/OrderCreateConsumer.java)将同一张券的一批订单分配到一个库存桶。常规路径只需一次库存 UPDATE。目标桶不足时按桶序加锁并重新分配。
- **补偿与对账**　[恢复任务](src/main/java/com/engine/voucher/task/SeckillPendingRecoveryTask.java)用订单主键和墓碑状态拦截迟到消息。[超时退库](src/main/java/com/engine/voucher/task/RedisRefundRelayTask.java)通过流水线执行[逐单幂等脚本](src/main/resources/lua/seckill_refund_outbox.lua)。[静默期对账](src/main/java/com/engine/voucher/task/SeckillReconciliationTask.java)检查队列和并发写入，再决定能否修正库存。[故障场景测试](src/test/java/com/engine/voucher/SeckillRecoveryAndReconciliationTest.java)

## 如何复核 17,609 单/秒

这轮实验使用 16 个库存桶、4 个消费者、每批上限 250、预取 500，关闭限流。[默认配置](src/main/resources/application.yml)开启限流。成绩来自上面的固定业务版本，未在当前分支重测。配置清单中的示例命令使用其他档位，本轮参数以结果文件为准。

| 阶段 | 观测与口径 |
| --- | --- |
| 发压 | 计划 45 秒，Windows QPC 校准后为 45.857 秒。窗口内写出 809,988 次，受理 809,969 次。含尾部响应，累计写出和受理各 810,000 次。 |
| 落库 | [采样序列](https://github.com/xiaolebao516/voucher-engine/blob/b348a2c935991c64cb7063a0313b6dc03804a5b0/evidence/v4_race_fences/qpc18k_45s_inject_samples.jsonl)在 45.700 秒和 46.014 秒分别记录 824,935 和 829,942 单。[按窗口末线性插值](https://github.com/xiaolebao516/voucher-engine/blob/b348a2c935991c64cb7063a0313b6dc03804a5b0/scripts/run_strict_round.py)并扣除基线 19,942 单，得到约 807,496 单。用它除以 45.857 秒得到窗口平均 TPS。 |
| 延迟与排空 | HTTP 响应 P99 为 25.1 ms，从计划发压时刻算起为 31.4 ms。窗口结束后 0.157 秒首次采到数据库追齐，六个队列排空用时 0.433 秒。 |
| 一致性 | 结果文件的 `reconciliation` 记录了订单 ID 与用户匹配、分桶守恒、Redis 用户集合一致、六队列清空。归档提供汇总和[持久化快照](https://github.com/xiaolebao516/voucher-engine/blob/b348a2c935991c64cb7063a0313b6dc03804a5b0/evidence/v4_race_fences/qpc18k_45s_runtime_persistence.json)，未附逐笔订单明细。 |

**性能边界**　另一轮 [20k × 30 秒](https://github.com/xiaolebao516/voucher-engine/blob/b348a2c935991c64cb7063a0313b6dc03804a5b0/evidence/v4_race_fences/qpc20k_30s_strict_verdict.json)有 216 个发压槽位丢弃，数据库追齐用时 1.774 秒。这个丢弃数取自 JSON，和[归档报告](https://github.com/xiaolebao516/voucher-engine/blob/b348a2c935991c64cb7063a0313b6dc03804a5b0/REPORT.md)第 6.3 节的 16 有出入。

**库存更新的单独对照**　[MySQL SQL 摘要](https://github.com/xiaolebao516/voucher-engine/blob/b348a2c935991c64cb7063a0313b6dc03804a5b0/evidence/mysql_performance_schema_comparison.md)中，旧路径每批约 16 次 UPDATE，平均每次 3.312 ms，合计约 53 ms。单桶路径在不同档位每批一次，平均 0.290–0.370 ms。这组数据仅衡量库存更新，包含锁等待。

## 项目资料

[接口与状态](spec/PROJECT_SPEC.md) · [分桶实验](spec/STOCK_BUCKET_EXPERIMENT.md) · [监控配置](monitoring/README.md) · [早期压测与失败记录](experiments/p0-verify-20261211/report-publish/REPORT.md)

项目采用人机协作开发。维护者负责需求与实验约束、技术取舍和结果复核，AI 参与代码实现、实验采集与分析。
