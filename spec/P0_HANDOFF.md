# P0 Handoff：批量消费 + 覆盖索引超时扫表 + 流水线退款

- **分支**：`perf/p0-batch-consumer`
- **追踪 Issue**：#1

## 1. 改动清单

1. **批量消费与合批扣减**（`RabbitMqConfig` / `OrderCreateConsumer` / `StockBucketService` / `VoucherOrderMapper` / `StockBucketMapper` / `VoucherMapper`）：
   - 新增 `batchRabbitListenerContainerFactory`（`batch-size=250`, `receive-timeout-ms=10`, `prefetch=500`, `concurrency=4`, `MANUAL` ACK）。
   - JDBC URL 开启 `rewriteBatchedStatements=true`。
   - 单事务内执行 `INSERT IGNORE INTO tb_voucher_order ...` 多行写入，并按 `bucket_id ASC` 聚合 `UPDATE tb_voucher_stock_bucket SET stock = stock - delta`（消除 ABBA 死锁）。
   - 批内冲突路径（重复 `orderId` 重投 vs 重复 `(userId, voucherId)` 下单）通过回滚快路径后 `selectExistingIds` 精准区分，避免重复扣库存或漏补 Redis。
   - 首选桶不足时不再逐单整笔回滚，而是在单事务内 `SELECT ... WHERE stock > 0 ORDER BY bucket_id ASC FOR UPDATE` 一次性分配整批订单。
2. **移除冗余表写入**（`OrderCreateConsumer` / `OrderTimeoutScanTask` / `init.sql` / `spec/migrations/002_p0_timeout_index.sql`）：
   - 下单路径移除 `tb_mq_consume_log`（由 `tb_voucher_order` 主键 `id` + `uk_user_voucher` 兜底）。
   - 下单路径移除 `tb_local_message(ORDER_TIMEOUT)` 与延迟队列投递，改为 `OrderTimeoutScanTask` 利用覆盖索引 `idx_status_create_time` 批量扫表退库（1,000 单/批 × 最多 20 轮/tick）。
3. **退款补偿吞吐升级**（`RedisRefundRelayTask` / `LocalMessageMapper`）：
   - 改为 `fixedDelay=500ms` + 500 条/批 × 20 轮排空循环 + Redis Pipeline `EVALSHA` + 单条 `batchMarkSent` SQL，突破原 33.3/s 上限。
4. **基础设施修复**（`docker-compose.yml`）：
   - 修正 `ve-redis` 的 `noevition` 拼写错误为 `noeviction`。

## 2. 本地验证命令（给本地 Agent 执行）

```bash
git fetch origin
git checkout perf/p0-batch-consumer

# 1. 若本地 MySQL 是已有库，先执行一次索引迁移（幂等）
docker exec -i ve-mysql mysql -uroot -proot voucher_engine < spec/migrations/002_p0_timeout_index.sql

# 2. 全量单测与集成测试
mvn test

# 3. 打包并执行 P0 性能基准（默认关闭限流测真实落库上限）
mvn -DskipTests package
python bench/p0_bench.py --stock 50000 --seconds 30 --concurrency 600

# 4. 执行 P0 三项故障注入实验
python bench/p0_fault_injection.py --refund-count 10000
```

## 3. 预期指标与一致性权衡

- **预期吞吐（MySQL 双 1 保持不变）**：
  - `unique`：从基线 **180.42 TPS** 提升至 **2,500 ~ 5,000 TPS**（约 14x ~ 28x）；
  - `hot-bucket`：从基线 **141.09 TPS** 提升至 **2,500 ~ 5,000 TPS**（行锁次数缩减 ~250 倍）；
  - `fallback`：从基线 **52.97 TPS** 提升至 **2,000 ~ 4,000 TPS**（消除逐单回滚风暴）；
  - 退款补偿：从 **33.3/s** 提升至 **5,000 ~ 15,000/s**。
- **舍弃的一致性部分**：
  1. **订单落库可见性延迟**：微批攒批引入最大 `10ms` 延迟（本就是异步下单，用户无感）；
  2. **超时退库精确度**：从精确毫秒级延迟队列变为 `1~3s` 轮询粒度的最终一致；
  3. **强杀瞬间重投范围**：从最多重投 1 条变为最多重投 `250` 条（由 `INSERT IGNORE` + 主键/唯一键 100% 幂等消化）。
- **核心不变量未妥协**：MySQL 双 1 持久性、零超卖、一人一单（`uk_user_voucher`）、零丢单、故障重启自愈全部保留。
