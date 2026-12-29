# Voucher callback and capacity validation status

- **Task ID**: `VOUCHER-CAPACITY-1229`
- **Leader**: EE317 Antigravity Desktop Gemini Neon (XHigh) (`dalebao516` Google AI Pro)
- **Protocol**: `v1.3.0` (`sha256:4407e45736efd7c07cc1a2fb7b55aa107bee7624400bf28fd6bc51c2d5fe56b9`)
- **Base `origin/main`**: `df87f19d0e70cd08b14719b851a8f60ac075ce05`
- **Working Branch / Worktree**: `feat/voucher-callback-capacity-1229` (`D:/wyl/voucher-engine-wt-1229`)
- **Status**: Milestone 1（迟到 NACK/RETURN 与同步发送异常修复 + 真实 Broker 竞态对照与 68/68 可靠性回归）已完成自测并固定提交；Milestone 2（三口径容量寻顶与优化）即将开始。尚未进入独立审查/合入。

---

## Milestone 1｜迟到 Broker 回调与同步发送异常修复（已固定提交，待独立复核）

- **固定候选提交**: `c56cdd8b6321dea2a7ab01edff1c6f00dea2d03a`（branch `feat/voucher-callback-capacity-1229`，父提交 `df87f19d0e70cd08b14719b851a8f60ac075ce05`）
- **改动文件**:
  - `src/main/java/com/engine/voucher/config/RabbitConfirmConfig.java`：移除 `SECKILL:` 负确认分支的直接 `seckill_rollback.lua` 补偿；显式按信号分型日志记录（`mandatory_return` / `broker_basic_nack` / `client_synthesized_nack`），保留持久化 `seckill:pending:{voucherId}` 交由 `SeckillPendingRecoveryTask` + MySQL 主键/唯一键/`status=4` 墓碑统一线性化裁决。
  - `src/main/java/com/engine/voucher/service/VoucherOrderServiceImpl.java`：移除同步 `convertAndSend` 异常分支的直接 `seckill_rollback.lua` 回滚（防半写/内核缓冲已发送或并发恢复已重投落库时误回补导致超卖），保留 `pending` 并返回「系统繁忙，抢券结果待确认，请稍后查询」交由恢复任务统一裁决。
  - `src/test/java/com/engine/voucher/LateBrokerCallbackRaceTest.java`：新增 5 项真实 Broker/DB/Redis 集成竞态对照测试，严格区分三类信号。
  - `src/test/java/com/engine/voucher/StripedPublisherFaultRecoveryTest.java`：更新用例 1/2 断言为保留 `pending` + 显式核对真实 Broker 信号字段（`mandatory return`: `ack=true, cause=null, returned.replyText=NO_ROUTE`；`broker basic.nack`: `ack=false, cause=null, returned=null`）。
  - `src/test/java/com/engine/voucher/BatchOrderAndTimeoutTest.java`：关闭后台定时任务干扰以消除手工调用 `relayOneBatch()` 的测试竞态。

### 真实环境与持久化门禁（实测回读）
- 隔离 Docker 网络命名空间（`ve1229-it-anchor`，无宿主端口暴露，真实 ext4 卷，无 tmpfs）
- **MySQL 8.0**: `@@sync_binlog=1`, `@@innodb_flush_log_at_trx_commit=1`, `@@log_bin=1`, `@@transaction_isolation=REPEATABLE-READ`, `@@innodb_buffer_pool_size=268435456`, `TZ=Asia/Shanghai (+08:00)`
- **Redis 7-alpine**: `appendonly=yes`, `appendfsync=everysec`, `maxmemory-policy=noeviction`
- **RabbitMQ 3.13.7 + Management API 15672**: durable exchange/queues, `publisher-confirm-type=correlated`, `publisher-returns=true`, `mandatory=true`, manual ACK

### 修复前后真实 Broker 竞态对照（`LateBrokerCallbackRaceTest`）

| 场景与真实信号类型（实测字段核对） | 修复前 (`df87f19`) | 修复后 (`c56cdd8`) |
|---|---|---|
| **1. 真实 Broker `basic.nack`** (`x-max-length=1, reject-publish`, 实测 `ack=false, cause=null, returned=null`) 迟到竞态 | **FAIL (超卖/丢去重)**：恢复落库后 `committed=[redis=127, db=127, bought=true, pending=true, orders=1]`；迟到回调后 `afterLateCallback=[redis=128, db=127, bought=false, pending=false, orders=1]` | **PASS**：`afterLateCallback=[redis=127, db=127, bought=true, pending=true, orders=1]`；恢复清 `pending` 后 `127/127`、静默对账 0 漂移 |
| **2. 真实 Broker `mandatory basic.return + basic.ack`** (`replyCode=312, replyText=NO_ROUTE`, 实测 `ack=true, cause=null, returned!=null`) 迟到竞态 | **FAIL (超卖/丢去重)**：`committed=[redis=127, db=127, bought=true, pending=true, orders=1]`；迟到回调后 `afterLateCallback=[redis=128, db=127, bought=false, pending=false, orders=1]` | **PASS**：`afterLateCallback=[redis=127, db=127, bought=true, pending=true, orders=1]`；恢复清 `pending` 后 `127/127`、静默对账 0 漂移 |
| **3. 客户端合成 NACK** (`PublisherCallbackChannelImpl.shutdownCompleted`, 实测 `ack=false, cause="clean channel shutdown; ...", returned=null`) | **PASS**（旧版已排除 `cause!=null` 不直接回滚；本次明确校验字段与真实 `basic.nack` 区分） | **PASS**：早/晚送达均保留 `pending` 且 `127/127` 收敛 |
| **4. 同步发送异常半写/并发竞态** (`convertAndSend` 在消息已落库后抛出 `AmqpIOException`) | **FAIL (超卖/丢去重)**：`afterSyncEx=[redis=128, db=127, bought=false, pending=false, orders=1]` | **PASS**：返回待确认，`afterSyncEx=[redis=127, db=127, bought=true, orders=1]`，同用户复购正确拦截 |
| **5. 真实失败未入队收敛**（临时同步失败恢复成单 + 永久 `NO_ROUTE` 耗尽重试后 6 队列围栏 + MySQL `status=4` 墓碑退库） | **FAIL**（同步失败直接回滚未留 pending） | **PASS**：临时失败自动恢复落库 `127/127`（零丢单）；永久失败写 `status=4` 墓碑后退回 `128/128`（零库存泄漏） |

### 全量可靠性回归自测结果
- 运行命令：Docker `maven:3.9.9-eclipse-temurin-17` (`-DreuseForks=false`, `TZ=Asia/Shanghai`) 对接真实双 1 MySQL 8.0 + Redis 7 AOF + RabbitMQ 3.13
- 结果：17 个测试类、**68/68 用例全部通过**（含 `LateBrokerCallbackRaceTest` 5/5、`StripedPublisherFaultRecoveryTest` 4/4、`SeckillRecoveryAndReconciliationTest` 10/10、`BatchOrderAndTimeoutTest` 2/2、`RedisRefundOutboxTest` 4/4、`RateLimiterTest`、`SeckillConcurrencyTest`、`MixedPathSeckillTest` 等；注：初次全跑中 `RedisRefundOutboxTest` 与 `BatchOrderAndTimeoutTest` 受 `VoucherCacheTask`/`RedisRefundRelayTask` 启动期并发及 UTC 时区偏移影响，对齐 `+08:00` 与测试隔离后均 100% 通过）。

---

## 尚未验证 / 下一阶段计划
- [ ] 空靶校准发压器（排除发压器瓶颈）
- [ ] 不降可靠性下三口径基准与优化后寻顶：
  1. HTTP 成功受理 QPS（15s 开环，含逐单双向对账）
  2. 正常开环持续落库 TPS（30s 持续稳态无积压漂移，临界复测）
  3. 充足 MQ 积压无新 HTTP 请求的纯排空 TPS
- [ ] 独立审查（由 Dot 另行安排；上述均为 Leader 自测，不冒充独立验收）
- [ ] 正式合入 `main`、Notion 同步与工作树/分支清理
