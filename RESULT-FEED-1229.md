# Voucher callback and capacity validation status

- **Task ID**: `VOUCHER-CAPACITY-1229`
- **Leader**: EE317 Antigravity Desktop Gemini Neon (XHigh) (`dalebao516` Google AI Pro)
- **Protocol**: `v1.3.0` (`sha256:4407e45736efd7c07cc1a2fb7b55aa107bee7624400bf28fd6bc51c2d5fe56b9`)
- **Base `origin/main`**: `df87f19d0e70cd08b14719b851a8f60ac075ce05`
- **Working Branch / Worktree**: `feat/voucher-callback-capacity-1229` (`D:/wyl/voucher-engine-wt-1229`)
- **Status**: Milestone 1.1（含 Dot 独立审查提出的 `status=4` 墓碑占 `uk_user_voucher` 实质缺陷复现、修复、DDL 迁移校验、原始修复前/后日志留证与连续 70/70 全量回归）已完成并推送至分支；正基于修复后提交 `565e3c0` 推进三口径基准、瓶颈优化与寻顶。尚未合入，待全部候选完成后再行终审。

---

## Milestone 1 + 1.1｜迟到 Broker 回调、同步异常与 `status=4` 墓碑复购缺陷完整闭环（待独立复核）

- **最新固定提交**: `565e3c0c7b087f0e36ae6740d1854ec061c37390`（`feat/voucher-callback-capacity-1229`，建立于 M1 `c56cdd8b6321dea2a7ab01edff1c6f00dea2d03a` 之上，均已推送至 `origin`）
- **针对 Dot M1 独审意见的核查与修复**:
  1. **实证确认缺陷成立**（原始日志已归档至 `experiments/capacity-1229/reliability/before_fix_c56cdd8_tombstone.log`）：
     - **路径 A（永久发布失败写 `status=4` 墓碑退库 → 服务恢复 → 同用户再抢券且正常发布）**：`c56cdd8` 返回 HTTP 200「抢券成功，订单号：2137876890428510208」，但消费者 `INSERT IGNORE` 撞上旧 `status=4` 墓碑占用的 `uk_user_voucher(user_id, voucher_id)`，实测 `activeOrders=0, secondOrderStatus=0, dbStock=128, redisStock=127, inRedisSet=true`（**返回成功却无有效订单**）。
     - **路径 B（同用户二次发布继续失败并耗尽重试）**：`SeckillPendingRecoveryTask` 执行 `insertCancelledTombstone(O2)` 撞上旧墓碑返回 `0` 且 `selectById(O2)==null`，误落入 `PENDING_RECOVERY_USER_COMMITTED` 直接清 `pending` 不退库，实测 `comp2=RecoveryStats[alreadyCommittedCleared=1, compensated=0], activeOrders=0, tombstones=1, dbStock=128, redisStock=127, inRedisSet=true, pending=0`（**无有效订单却泄漏库存与用户占位**）。
  2. **线性化修复方案（`565e3c0`）**:
     - `src/main/resources/init.sql` & `spec/migrations/003_tombstone_active_unique_key.sql`：新增 `STORED` 生成列 `active_user_id = CASE WHEN status = 4 THEN NULL ELSE user_id END`，将 `UNIQUE KEY uk_user_voucher` 调整为 `(active_user_id, voucher_id)`。`PRIMARY KEY (id)` 永久拦截迟到僵尸同 `orderId` 消息，同时释放已作废墓碑对一人一单的占用。已在真实 MySQL 8.0 上实测对旧表执行 `003` 迁移脚本通过。
     - `VoucherOrderMapper.java` & `SeckillPendingRecoveryTask.java`：同一 InnoDB 事务内先以临时 `status=5`（`active_user_id=user_id`）原子抢占 `PRIMARY(id)` 与 `uk_user_voucher`，成功后同事务立即 `UPDATE status=4`（`active_user_id=NULL`，外部事务不可见 `5`）；占位返回 `0` 时显式区分「本单已有 `status=4` 中断墓碑」「库中确有 `status<>4` 真实单 (`countActiveByUserAndVoucher > 0`)」与「瞬时并发回滚（fail-closed 延后退避，严禁误删 `pending`）」。
     - `VoucherOrderServiceImpl.java`：`seckillByDb` 预查亦排除 `status=4`。
     - `RedisRefundRelayTask.java` / `VoucherCacheTask.java`：补齐与其他定时任务一致的默认开启开关（`enabled:true`），并在 `BatchOrderAndTimeoutTest` / `RedisRefundOutboxTest` 关闭启动即跑干扰以消除全量测试偶发竞态。
  3. **真实修复前后对照与原始日志留证（已随提交存入 Git）**:
     - `experiments/capacity-1229/reliability/before_fix_df87f19_race.log`（`df87f19` 修复前 4/5 失败，实证迟到 `basic.nack`、`mandatory basic.return + basic.ack` 与同步发送异常均将 Redis 错补为 128 而 DB 为 127）
     - `experiments/capacity-1229/reliability/before_fix_c56cdd8_tombstone.log`（`c56cdd8` 修复前 2/2 失败，实证路径 A/B 缺陷）
     - `experiments/capacity-1229/reliability/after_fix_7_race.log`（`565e3c0` 修复后 `LateBrokerCallbackRaceTest` **7/7 PASS**：路径 A `activeOrders=1, secondOrderStatus=1, dbStock=127, redisStock=127, inRedisSet=true` 且僵尸 `O1` 仍被主键拦截；路径 B `comp2=[alreadyCommittedCleared=0, compensated=1], tombstones=2, dbStock=128, redisStock=128, inRedisSet=false, pending=0`，随后第 3 次恢复抢券正常落库 `127/127`；注：测试 4 为消息真实发送并落库后确定性抛出 `AmqpIOException` 注入，非内核级 TCP reset 模拟，已如实标明边界）
  4. **连续全量回归自测（`565e3c0`）**:
     - 真实双 1 MySQL 8.0 (`sync_binlog=1, innodb_flush_log_at_trx_commit=1, REPEATABLE-READ, +08:00`) + Redis 7 AOF (`everysec/noeviction`) + RabbitMQ 3.13.7 (`-DreuseForks=false`)
     - 单次连续无中断结果：**17 个测试类，70/70 PASS（Failures=0, Errors=0, Skipped=0）**。

---

## Milestone 2｜基线校准与初步摸底（进行中）

- **发压器空靶校准（已通过）**：自研零反射 Keep-Alive 开环发压器 `OpenLoopLoadGen`（8 专属 vCPU `--cpuset-cpus=24-31`）对接 `NullHttpServer`：
  - `35,000 QPS × 5s`：`175,000/175,000`（100% 窗内写出），`dispatch_delay P99 = 0.310 ms`，0 错
  - `50,000 QPS × 5s`：`250,000/250,000`（100% 窗内写出），`dispatch_delay P99 = 0.310 ms`，0 错
  - `65,000 QPS × 5s`：`324,989/325,000`，`dispatch_delay P99 = 0.130 ms`，0 错
- **B0 默认参数初步摸底（基于 `c56cdd8`，双 1 / AOF / 12c App / 6c MySQL 256M / 4c MQ / 2c Redis / 4 消费者×250 批）**：
  - `18k × 15s`：受理 `17,999.73/s`，HTTP P99 `7.27ms`，DB 中段 `17,853/s`，追齐 `0.447s`，全量逐单双向对账通过（0 漏 0 多）
  - `24k × 15s`：受理 `23,997.87/s`，HTTP P99 `16.74ms`，但 DB 落后 `8.482s`，Redis 单核 `93.4%`、App `847%`
  - `30k / 36k × 15s`：受理触顶 `23.3k–25.2k/s`，HTTP P99 升至 `210–214ms`，Redis `97.1%`、App `1041%`，MySQL CPU 仅 `43–82%`（4 消费者×250 批限速在 ~18.6k TPS）；全 4 档逐单双向对账均 100% 通过。
  - （注：最终对比与寻顶全部将以修复墓碑后的 `565e3c0` 及后续优化 SHA 为准。）

---

## 尚未验证 / 下一步
- [ ] 基于 `565e3c0` 完成 B0 纯排空 TPS 与 30s 持续落库基准
- [ ] 实施有据优化（不降双 1/AOF/可靠确认与墓碑语义），分别寻顶三项指标（HTTP 受理 QPS / 开环持续落库 TPS / 纯排空 TPS），含临界档复测与首失败档
- [ ] 全量 70/70 可靠性回归再验 + 独立审查（自测不冒充独立验收）
- [ ] 独验关闭后正式集成 `main`、Notion 同步与工作树清理
