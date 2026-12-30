package com.engine.voucher;

import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.service.PendingOrderTracker;
import com.engine.voucher.service.RabbitQueueInspector;
import com.engine.voucher.service.VoucherOrderService;
import com.engine.voucher.task.SeckillPendingRecoveryTask;
import com.engine.voucher.task.SeckillReconciliationTask;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * Lean-MQ-MyBatis 候选方案分片路由与事务边界专项可靠性回归（基于 565e3c0）：
 * 1) 确定性分片路由契约（shard 0 兼容 order.create.queue/order.create，跨初始投递与 Pending 重投一致）；
 * 2) 真实 RabbitMQ 4 条持久化分片队列声明与非 0 分片积压拦截恢复补偿与静默对账；
 * 3) 4 分片 + 标准 MyBatis 批量落库在混合重复单（BatchConflictException 回滚重跑）与单桶不足重分配场景下的事务原子性与库存守恒。
 */
@SpringBootTest(properties = {
        "seckill.rate-limit.enabled=false",
        "seckill.timeout-scan.enabled=false",
        "seckill.pending-recovery.enabled=false",
        "seckill.reconcile.enabled=false"
})
class LeanShardingAndBoundaryTest {

    private static final long V_SHARD = 9130001L;
    private static final long V_TX_BOUNDARY = 9130002L;
    private static final int BUCKETS = 16;
    private static final DefaultRedisScript<Long> SECKILL_SCRIPT = LuaScripts.loadLong("lua/seckill.lua");

    @Autowired JdbcTemplate jdbc;
    @Autowired StringRedisTemplate redis;
    @Autowired RabbitTemplate rabbitTemplate;
    @Autowired RabbitListenerEndpointRegistry listenerEndpointRegistry;
    @Autowired RabbitQueueInspector rabbitQueueInspector;
    @Autowired SeckillPendingRecoveryTask pendingRecoveryTask;
    @Autowired SeckillReconciliationTask reconciliationTask;
    @Autowired VoucherOrderService voucherOrderService;

    @BeforeEach
    void setup() {
        listenerEndpointRegistry.start();
        cleanup();
    }

    @AfterEach
    void cleanup() {
        listenerEndpointRegistry.start();
        for (long v : List.of(V_SHARD, V_TX_BOUNDARY)) {
            jdbc.update("DELETE FROM tb_voucher_order WHERE voucher_id = ?", v);
            jdbc.update("DELETE FROM tb_voucher_stock_bucket WHERE voucher_id = ?", v);
            jdbc.update("DELETE FROM tb_voucher WHERE id = ?", v);
            redis.delete(List.of(
                    "seckill:stock:" + v,
                    "seckill:order:" + v,
                    PendingOrderTracker.pendingKey(v),
                    PendingOrderTracker.pendingRetryKey(v),
                    PendingOrderTracker.reconcileFenceKey(v),
                    "seckill:refund:" + v
            ));
        }
    }

    private void seedVoucher(long voucherId, int perBucket) {
        jdbc.update(
                "INSERT INTO tb_voucher (id, title, stock, stock_bucket_count, status, begin_time, end_time, expire_seconds) " +
                        "VALUES (?, ?, 0, ?, 1, '2020-01-01 00:00:00', '2099-12-31 23:59:59', 3600)",
                voucherId, "lean-test-" + voucherId, BUCKETS
        );
        for (int b = 0; b < BUCKETS; b++) {
            jdbc.update(
                    "INSERT INTO tb_voucher_stock_bucket (voucher_id, bucket_id, stock) VALUES (?, ?, ?)",
                    voucherId, b, perBucket
            );
        }
        redis.opsForValue().set("seckill:stock:" + voucherId, Integer.toString(perBucket * BUCKETS));
    }

    private void waitCondition(int maxSec, BooleanSupplier cond) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(maxSec);
        while (System.nanoTime() < deadline) {
            if (cond.getAsBoolean()) {
                return;
            }
            Thread.sleep(50);
        }
        Assertions.assertTrue(cond.getAsBoolean(), "Condition timed out after " + maxSec + "s");
    }

    @Test
    @DisplayName("1. 分片路由契约：shard0 兼容原名、多 orderId 均匀命中 4 分片且边界值确定性路由")
    void deterministicShardRoutingContract() {
        Assertions.assertEquals(List.of("order.create.queue"), RabbitMqConfig.allOrderCreateQueueNames(1));
        Assertions.assertEquals(
                List.of("order.create.queue", "order.create.queue.1", "order.create.queue.2", "order.create.queue.3"),
                RabbitMqConfig.allOrderCreateQueueNames(4)
        );
        Assertions.assertEquals("order.create", RabbitMqConfig.orderCreateRoutingKey(100L, 1));
        Assertions.assertEquals("order.create", RabbitMqConfig.orderCreateRoutingKey(100L, 4));
        Assertions.assertEquals("order.create.1", RabbitMqConfig.orderCreateRoutingKey(101L, 4));
        Assertions.assertEquals("order.create.2", RabbitMqConfig.orderCreateRoutingKey(102L, 4));
        Assertions.assertEquals("order.create.3", RabbitMqConfig.orderCreateRoutingKey(103L, 4));
        Assertions.assertEquals("order.create.3", RabbitMqConfig.orderCreateRoutingKey(-1L, 4));
    }

    @Test
    @DisplayName("2. 真实 4 分片持久化队列：非 0 分片在途积压阻止提前补偿与静默对账，恢复消费后完整收敛")
    void nonZeroShardBacklogBlocksRecoveryAndReconcileUntilConsumed() throws Exception {
        seedVoucher(V_SHARD, 8);
        long userId = 91301001L;
        long orderId = 800000123000000002L; // mod 4 == 2 -> order.create.queue.2
        Long luaRes = redis.execute(
                SECKILL_SCRIPT,
                Arrays.asList("seckill:stock:" + V_SHARD, "seckill:order:" + V_SHARD,
                        PendingOrderTracker.pendingKey(V_SHARD), PendingOrderTracker.reconcileFenceKey(V_SHARD)),
                Long.toString(userId), Long.toString(orderId), "1000"
        );
        Assertions.assertEquals(0L, luaRes);

        RabbitQueueInspector.QueueAuditSnapshot initSnap = rabbitQueueInspector.inspect();
        Assertions.assertTrue(initSnap.amqpVerified() && initSnap.managementVerified());
        for (String q : RabbitMqConfig.allOrderCreateQueueNames(4)) {
            Assertions.assertTrue(initSnap.perQueue().containsKey(q), "Missing tracked shard queue: " + q);
        }

        String shard2Queue = RabbitMqConfig.orderCreateQueueName(2);
        String shard2Rk = RabbitMqConfig.orderCreateRoutingKey(orderId, 4);
        Assertions.assertEquals("order.create.2", shard2Rk);
        String member = PendingOrderTracker.member(orderId, userId);
        redis.opsForHash().put(PendingOrderTracker.pendingRetryKey(V_SHARD), member, "5");

        listenerEndpointRegistry.stop();
        try {
            CorrelationData cd = new CorrelationData("LEAN_SHARD2:" + orderId);
            String payload = "{\"orderId\":" + orderId + ",\"userId\":" + userId + ",\"voucherId\":" + V_SHARD + "}";
            rabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE, shard2Rk, payload, cd);
            CorrelationData.Confirm confirm = cd.getFuture().get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(confirm.isAck() && cd.getReturned() == null, "Shard 2 confirm must succeed");

            waitCondition(5, () -> {
                RabbitQueueInspector.QueueAuditSnapshot s = rabbitQueueInspector.inspect();
                RabbitQueueInspector.QueueCounts c = s.perQueue().get(shard2Queue);
                return c != null && c.ready() >= 1 && s.orderPipelineTotal() >= 1;
            });

            // 恢复任务必须因非 0 分片积压而延迟补偿
            SeckillPendingRecoveryTask.RecoveryStats stats = pendingRecoveryTask.recoverVoucherOnce(V_SHARD, 2000L);
            Assertions.assertEquals(0, stats.compensated());
            Assertions.assertEquals(1, stats.deferred());

            // 即使 pending 已空，静默对账也必须因非 0 分片积压跳过
            redis.opsForHash().delete(PendingOrderTracker.pendingKey(V_SHARD), member);
            try {
                SeckillReconciliationTask.ReconciliationReport blocked = reconciliationTask.reconcileVoucher(V_SHARD, true);
                Assertions.assertFalse(blocked.executed());
                Assertions.assertTrue(blocked.skipReason().contains("mq_backlog_non_empty"), blocked.skipReason());
            } finally {
                redis.opsForHash().put(PendingOrderTracker.pendingKey(V_SHARD), member, "1000");
            }
        } finally {
            listenerEndpointRegistry.start();
        }

        waitCondition(10, () -> Integer.valueOf(1).equals(
                jdbc.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status=0", Integer.class, V_SHARD)
        ));
        waitCondition(10, () -> rabbitQueueInspector.inspect().allSixTotal() == 0);
        SeckillPendingRecoveryTask.RecoveryStats cleared = pendingRecoveryTask.recoverVoucherOnce(V_SHARD, Long.MAX_VALUE);
        Assertions.assertEquals(1, cleared.alreadyCommittedCleared());

        Integer dbStock = jdbc.queryForObject("SELECT SUM(stock) FROM tb_voucher_stock_bucket WHERE voucher_id=?", Integer.class, V_SHARD);
        Assertions.assertEquals(BUCKETS * 8 - 1, dbStock);
        Assertions.assertEquals(Integer.toString(BUCKETS * 8 - 1), redis.opsForValue().get("seckill:stock:" + V_SHARD));
        Assertions.assertEquals(0L, redis.opsForHash().size(PendingOrderTracker.pendingKey(V_SHARD)));
    }

    @Test
    @DisplayName("3. 分片 + 标准 MyBatis 事务边界：冲突回滚重跑与跨桶库存耗尽重分配保持严格原子性与零超卖")
    void shardedMyBatisBatchConflictRollbackAndBucketFallbackConserveStock() throws Exception {
        // 每桶仅 2 件（总库存 32），同时投递 32 个真实用户（必触发多桶耗尽换桶）+ 8 条重复 orderId/同用户冲突消息，分散到全部 4 个分片
        int perBucket = 2;
        int totalStock = BUCKETS * perBucket; // 32
        seedVoucher(V_TX_BOUNDARY, perBucket);

        Set<Long> expectedUsers = new HashSet<>();
        // 先暂停消费，使合法订单（跨 16 桶耗尽触发换桶）与同用户重复 orderId 冲突消息进入同一消费批次，
        // 真实触发 executeFastBatchTx 的 BatchConflictException 事务回滚 -> executeConflictAwareBatchTx 重跑 + 换桶重分配。
        listenerEndpointRegistry.stop();
        try {
            for (int i = 0; i < totalStock; i++) {
                long uid = 91302000L + i;
                String resp = voucherOrderService.seckillByRedis(V_TX_BOUNDARY, uid);
                Assertions.assertTrue(resp.startsWith("抢券成功"), "Unexpected response for uid=" + uid + ": " + resp);
                expectedUsers.add(uid);
            }
            // 已售罄后追加请求必须返回售罄且不超卖
            Assertions.assertEquals("手慢了，优惠券已抢光", voucherOrderService.seckillByRedis(V_TX_BOUNDARY, 91309999L));

            for (int s = 0; s < 4; s++) {
                long dupOrderId = 800000123099000000L + s;
                long existingUser = 91302000L + s;
                String payload = "{\"orderId\":" + dupOrderId + ",\"userId\":" + existingUser + ",\"voucherId\":" + V_TX_BOUNDARY + "}";
                rabbitTemplate.convertAndSend(
                        RabbitMqConfig.ORDER_EXCHANGE,
                        RabbitMqConfig.orderCreateRoutingKey(dupOrderId, 4),
                        payload
                );
            }
        } finally {
            listenerEndpointRegistry.start();
        }

        waitCondition(15, () -> Integer.valueOf(totalStock).equals(
                jdbc.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status=0", Integer.class, V_TX_BOUNDARY)
        ));

        waitCondition(10, () -> rabbitQueueInspector.inspect().allSixTotal() == 0);
        Integer dbOrders = jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status=0", Integer.class, V_TX_BOUNDARY);
        Integer nonZeroStatus = jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status<>0", Integer.class, V_TX_BOUNDARY);
        Integer dbStockSum = jdbc.queryForObject(
                "SELECT SUM(stock) FROM tb_voucher_stock_bucket WHERE voucher_id=?", Integer.class, V_TX_BOUNDARY);
        Integer minBucketStock = jdbc.queryForObject(
                "SELECT MIN(stock) FROM tb_voucher_stock_bucket WHERE voucher_id=?", Integer.class, V_TX_BOUNDARY);

        Assertions.assertEquals(totalStock, dbOrders, "DB 有效订单必须严格等于总库存");
        Assertions.assertEquals(0, nonZeroStatus, "不应残留非 0 状态行");
        Assertions.assertEquals(0, dbStockSum, "16 桶库存总和必须严格耗尽归 0");
        Assertions.assertEquals(0, minBucketStock, "任何分桶均严禁出现负库存");

        Set<Long> dbUsers = new HashSet<>(jdbc.queryForList(
                "SELECT user_id FROM tb_voucher_order WHERE voucher_id=? AND status=0", Long.class, V_TX_BOUNDARY));
        Assertions.assertEquals(expectedUsers, dbUsers, "DB 成交用户集合必须与受理集合完全一致");
    }
}
