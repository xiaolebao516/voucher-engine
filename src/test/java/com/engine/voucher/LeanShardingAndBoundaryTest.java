package com.engine.voucher;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.config.VoucherMetrics;
import com.engine.voucher.mq.OrderCreateConsumer;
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
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

/**
 * Lean-MQ-MyBatis 候选方案（ccba330，零改动 src/main/）分片路由与全链路故障守恒专项可靠性回归：
 * 1) 确定性 4 分片路由契约 + 显式核验 5s/30s 重试队列死信回流至 shard 0 (order.create)；
 * 2) 真实 RabbitMQ 4 条持久化分片队列声明与非 0 分片积压拦截恢复补偿与静默对账；
 * 3) 真实同 orderId 跨分片重复投递（批内重投 + 提交后重投）：严格幂等、零误补 Redis 库存、全链路守恒；
 * 4) 合法跨 orderId 同用户冲突前置（DB 已有赢家 + Redis 用户标记缺失 -> 走真实 seckillByRedis 预扣）：
 *    单次原子补偿回原库存、DB 保留原赢家 orderId、不触发逐单降级、全链路守恒；
 * 5) 纯批量分桶耗尽换桶路径（executeBucketFallbackBatchTx）：验证真实走批换桶且零逐单回退、全链路守恒；
 * 6) 合法超额冲突尾单触发逐单兜底路径（processSingleFallback）：验证真实触发逐单回退且零二次误补、全链路守恒。
 */
@SpringBootTest(properties = {
        "seckill.rate-limit.enabled=false",
        "seckill.timeout-scan.enabled=false",
        "seckill.pending-recovery.enabled=false",
        "seckill.reconcile.enabled=false"
})
class LeanShardingAndBoundaryTest {

    private static final long V_SHARD = 9130001L;
    private static final long V_SAME_OID_REPLAY = 9130002L;
    private static final long V_LEGIT_CONFLICT = 9130003L;
    private static final long V_BATCH_BUCKET_FALLBACK = 9130004L;
    private static final long V_SINGLE_FALLBACK = 9130005L;
    private static final List<Long> ALL_VOUCHERS = List.of(
            V_SHARD, V_SAME_OID_REPLAY, V_LEGIT_CONFLICT, V_BATCH_BUCKET_FALLBACK, V_SINGLE_FALLBACK
    );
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
    @Autowired VoucherMetrics voucherMetrics;
    @Autowired @Qualifier("orderRetry5sQueue") Queue orderRetry5sQueue;
    @Autowired @Qualifier("orderRetry30sQueue") Queue orderRetry30sQueue;

    private final List<Long> createdCompOrderIds = new ArrayList<>();

    @BeforeEach
    void setup() {
        listenerEndpointRegistry.start();
        cleanup();
    }

    @AfterEach
    void cleanup() {
        listenerEndpointRegistry.start();
        for (long v : ALL_VOUCHERS) {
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
        if (!createdCompOrderIds.isEmpty()) {
            List<String> compKeys = createdCompOrderIds.stream().map(id -> "seckill:comp:" + id).toList();
            redis.delete(compKeys);
            createdCompOrderIds.clear();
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

    private long acceptRealOrder(long voucherId, long userId) {
        String resp = voucherOrderService.seckillByRedis(voucherId, userId);
        Assertions.assertTrue(resp.startsWith("抢券成功，订单号："),
                "Expected real seckill success for userId=" + userId + ", got: " + resp);
        return Long.parseLong(resp.substring("抢券成功，订单号：".length()).trim());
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

    private void waitAllNineQueuesAndPendingClean(long voucherId, int maxSec) throws InterruptedException {
        waitCondition(maxSec, () -> {
            Long pend = redis.opsForHash().size(PendingOrderTracker.pendingKey(voucherId));
            RabbitQueueInspector.QueueAuditSnapshot snap = rabbitQueueInspector.inspect();
            return voucherMetrics.getInFlightOrderBatches() == 0
                    && Long.valueOf(0L).equals(pend)
                    && snap.amqpVerified()
                    && snap.managementVerified()
                    && snap.perQueue().size() == 9
                    && snap.allSixTotal() == 0;
        });
    }

    private void assertFullEndToEndConservation(long voucherId, int initialStock, Map<Long, Long> expectedWinnerOrderToUser) {
        int expectedOrders = expectedWinnerOrderToUser.size();
        int expectedRemaining = initialStock - expectedOrders;

        List<Map<String, Object>> rows = jdbc.queryForList(
                "SELECT id, user_id, status FROM tb_voucher_order WHERE voucher_id = ? ORDER BY id ASC",
                voucherId
        );
        Map<Long, Long> actualActiveOrderToUser = new LinkedHashMap<>();
        int nonZeroStatus = 0;
        for (Map<String, Object> row : rows) {
            long oid = ((Number) row.get("id")).longValue();
            long uid = ((Number) row.get("user_id")).longValue();
            int st = ((Number) row.get("status")).intValue();
            if (st == 0) {
                actualActiveOrderToUser.put(oid, uid);
            } else {
                nonZeroStatus++;
            }
        }
        Assertions.assertEquals(0, nonZeroStatus, "不得残留非 0 状态行");
        Assertions.assertEquals(expectedWinnerOrderToUser, actualActiveOrderToUser,
                "DB 赢家 (orderId -> userId) 映射必须与预期完全一致");

        Integer dbStockSum = jdbc.queryForObject(
                "SELECT SUM(stock) FROM tb_voucher_stock_bucket WHERE voucher_id = ?", Integer.class, voucherId);
        Integer minBucket = jdbc.queryForObject(
                "SELECT MIN(stock) FROM tb_voucher_stock_bucket WHERE voucher_id = ?", Integer.class, voucherId);
        String redisStockStr = redis.opsForValue().get("seckill:stock:" + voucherId);
        Assertions.assertEquals(expectedRemaining, dbStockSum, "DB 16 桶剩余库存总和必须守恒");
        Assertions.assertTrue(minBucket != null && minBucket >= 0, "任何库存桶严禁负库存: " + minBucket);
        Assertions.assertEquals(Integer.toString(expectedRemaining), redisStockStr,
                "Redis 剩余库存必须与 DB 严格一致（零误补、零泄漏）");

        Set<String> redisUsersRaw = redis.opsForSet().members("seckill:order:" + voucherId);
        Set<Long> redisUsers = redisUsersRaw == null ? Set.of()
                : redisUsersRaw.stream().map(Long::parseLong).collect(Collectors.toSet());
        Set<Long> expectedUsers = new HashSet<>(expectedWinnerOrderToUser.values());
        Assertions.assertEquals(expectedUsers, redisUsers, "Redis 用户集合必须与 DB 赢家用户集合完全一致");

        Long pendingSize = redis.opsForHash().size(PendingOrderTracker.pendingKey(voucherId));
        Assertions.assertEquals(0L, pendingSize, "Redis pending 必须完全归零");

        RabbitQueueInspector.QueueAuditSnapshot snap = rabbitQueueInspector.inspect();
        Assertions.assertTrue(snap.amqpVerified() && snap.managementVerified(),
                "AMQP 与 Management 终态核验均须成功: " + snap.errorReason());
        Assertions.assertEquals(9, snap.perQueue().size(), "必须覆盖全部 9 条追踪队列");
        Assertions.assertEquals(0, snap.allSixReady(), "全部 9 条队列 ready 必须为 0");
        Assertions.assertEquals(0, snap.allSixUnacked(), "全部 9 条队列 unacked 必须为 0");
    }

    private ListAppender<ILoggingEvent> attachConsumerLogAppender() {
        Logger logger = (Logger) LoggerFactory.getLogger(OrderCreateConsumer.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        return appender;
    }

    private void detachConsumerLogAppender(ListAppender<ILoggingEvent> appender) {
        Logger logger = (Logger) LoggerFactory.getLogger(OrderCreateConsumer.class);
        logger.detachAppender(appender);
        appender.stop();
    }

    private long countLogContaining(ListAppender<ILoggingEvent> appender, String needle) {
        return appender.list.stream()
                .map(ILoggingEvent::getFormattedMessage)
                .filter(m -> m != null && m.contains(needle))
                .count();
    }

    @Test
    @DisplayName("1. 分片路由与重试回流契约：首次/Pending 按 orderId 分片、shard0 兼容原名、5s/30s 重试回流 shard0")
    void deterministicShardRoutingAndRetryBackToShardZeroContract() {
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

        // 显式记录与核验：5s/30s 延迟重试队列死信回流路由键固定为 shard 0 (order.create)
        Assertions.assertEquals(RabbitMqConfig.ORDER_EXCHANGE, orderRetry5sQueue.getArguments().get("x-dead-letter-exchange"));
        Assertions.assertEquals(RabbitMqConfig.ORDER_CREATE_ROUTING_KEY, orderRetry5sQueue.getArguments().get("x-dead-letter-routing-key"));
        Assertions.assertEquals(RabbitMqConfig.ORDER_EXCHANGE, orderRetry30sQueue.getArguments().get("x-dead-letter-exchange"));
        Assertions.assertEquals(RabbitMqConfig.ORDER_CREATE_ROUTING_KEY, orderRetry30sQueue.getArguments().get("x-dead-letter-routing-key"));
    }

    @Test
    @DisplayName("2. 真实 4 分片持久化队列：非 0 分片在途积压阻止提前补偿与静默对账，恢复消费后全链路守恒")
    void nonZeroShardBacklogBlocksRecoveryAndReconcileUntilConsumed() throws Exception {
        int initialStock = BUCKETS * 8;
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

            SeckillPendingRecoveryTask.RecoveryStats stats = pendingRecoveryTask.recoverVoucherOnce(V_SHARD, 2000L);
            Assertions.assertEquals(0, stats.compensated());
            Assertions.assertEquals(1, stats.deferred());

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
        SeckillPendingRecoveryTask.RecoveryStats cleared = pendingRecoveryTask.recoverVoucherOnce(V_SHARD, Long.MAX_VALUE);
        Assertions.assertEquals(1, cleared.alreadyCommittedCleared());
        waitAllNineQueuesAndPendingClean(V_SHARD, 12);
        assertFullEndToEndConservation(V_SHARD, initialStock, Map.of(orderId, userId));
    }

    @Test
    @DisplayName("3. 真实原 orderId 跨全部 4 分片重投（批内 + 提交后）：幂等去重、零误补 Redis 库存、全链路守恒")
    void realSameOrderIdRedeliveryAcrossShardsIsIdempotentWithoutSpuriousCompensation() throws Exception {
        int initialStock = BUCKETS * 16; // 256，充裕库存供并发突发覆盖全部 4 分片
        seedVoucher(V_SAME_OID_REPLAY, 16);
        ListAppender<ILoggingEvent> logs = attachConsumerLogAppender();
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            Map<Long, Long> expectedWinners = new ConcurrentHashMap<>();
            Map<Integer, Map.Entry<Long, Long>> shardSamples = new TreeMap<>();
            long nextUid = 91303000L;

            listenerEndpointRegistry.stop();
            try {
                // 并发突发真实受理，确保 MonotonicSnowflake 生成真实覆盖全部 4 个分片 (0/1/2/3) 的 orderId
                for (int round = 0; round < 6 && shardSamples.size() < 4; round++) {
                    CountDownLatch gate = new CountDownLatch(1);
                    List<Future<Map.Entry<Long, Long>>> futs = new ArrayList<>();
                    for (int t = 0; t < 16; t++) {
                        final long uid = nextUid++;
                        futs.add(pool.submit(() -> {
                            gate.await();
                            long oid = acceptRealOrder(V_SAME_OID_REPLAY, uid);
                            return Map.entry(oid, uid);
                        }));
                    }
                    gate.countDown();
                    for (Future<Map.Entry<Long, Long>> f : futs) {
                        Map.Entry<Long, Long> pair = f.get(10, TimeUnit.SECONDS);
                        expectedWinners.put(pair.getKey(), pair.getValue());
                        int shard = Math.floorMod(pair.getKey(), 4);
                        shardSamples.putIfAbsent(shard, pair);
                    }
                }
                Assertions.assertEquals(4, shardSamples.size(),
                        "并发真实受理必须覆盖全部 4 个分片 0/1/2/3，实际命中分片: " + shardSamples.keySet());

                // 批内原 orderId 重投（4 个分片各 1 笔，模拟网络重试/重复投递进入各自原分片）
                for (Map.Entry<Long, Long> e : shardSamples.values()) {
                    String payload = "{\"orderId\":" + e.getKey() + ",\"userId\":" + e.getValue() + ",\"voucherId\":" + V_SAME_OID_REPLAY + "}";
                    rabbitTemplate.convertAndSend(
                            RabbitMqConfig.ORDER_EXCHANGE,
                            RabbitMqConfig.orderCreateRoutingKey(e.getKey(), 4),
                            payload
                    );
                }
            } finally {
                listenerEndpointRegistry.start();
            }

            final int expectedCount = expectedWinners.size();
            waitCondition(15, () -> Integer.valueOf(expectedCount).equals(
                    jdbc.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status=0", Integer.class, V_SAME_OID_REPLAY)
            ));
            waitAllNineQueuesAndPendingClean(V_SAME_OID_REPLAY, 12);

            // 提交后再次原 orderId 重投（4 个分片各 1 笔，模拟已提交但 ACK 丢失后的 Broker 重投）
            for (Map.Entry<Long, Long> e : shardSamples.values()) {
                String payload = "{\"orderId\":" + e.getKey() + ",\"userId\":" + e.getValue() + ",\"voucherId\":" + V_SAME_OID_REPLAY + "}";
                rabbitTemplate.convertAndSend(
                        RabbitMqConfig.ORDER_EXCHANGE,
                        RabbitMqConfig.orderCreateRoutingKey(e.getKey(), 4),
                        payload
                );
            }
            waitCondition(10, () -> countLogContaining(logs, "检测到重复消费消息，直接幂等跳过") >= 4);
            waitAllNineQueuesAndPendingClean(V_SAME_OID_REPLAY, 12);

            Assertions.assertEquals(0L, countLogContaining(logs, "批量落库回退至逐单处理"),
                    "纯原 orderId 重投不得触发逐单降级");
            Assertions.assertEquals(0L, countLogContaining(logs, "用户重复下单，已回滚DB并原子补偿Redis库存"),
                    "纯原 orderId 重投绝不得触发 Redis 库存补偿 INCR");
            assertFullEndToEndConservation(V_SAME_OID_REPLAY, initialStock, new TreeMap<>(expectedWinners));
        } finally {
            pool.shutdownNow();
            detachConsumerLogAppender(logs);
        }
    }

    @Test
    @DisplayName("4. 合法跨 orderId 冲突前置（DB 已有赢家 + Redis 用户标记缺失后走真实受理预扣）：精确补偿 1 次、全链路守恒")
    void legitimateCrossOrderIdConflictAfterRedisMarkerLossCompensatesOnceAndConservesAllState() throws Exception {
        int initialStock = BUCKETS * 8;
        seedVoucher(V_LEGIT_CONFLICT, 8);
        ListAppender<ILoggingEvent> logs = attachConsumerLogAppender();
        try {
            long userId = 91304001L;
            // 1) 真实首次受理并落库成为唯一赢家
            long winnerOrderId = acceptRealOrder(V_LEGIT_CONFLICT, userId);
            waitCondition(10, () -> Integer.valueOf(1).equals(
                    jdbc.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status=0", Integer.class, V_LEGIT_CONFLICT)
            ));
            waitAllNineQueuesAndPendingClean(V_LEGIT_CONFLICT, 12);

            // 2) 合法故障前置：模拟 Redis 用户去重标记缺失（库存仍与 DB 一致为 127），再走真实 seckillByRedis 入口预扣
            Long removed = redis.opsForSet().remove("seckill:order:" + V_LEGIT_CONFLICT, Long.toString(userId));
            Assertions.assertEquals(1L, removed);
            long dupOrderId = acceptRealOrder(V_LEGIT_CONFLICT, userId);
            createdCompOrderIds.add(dupOrderId);
            Assertions.assertNotEquals(winnerOrderId, dupOrderId, "二次合法受理应产生新 orderId");

            // 3) 等待消费冲突拦截并执行单次 Redis 补偿 + Pending 确认清理 + 全 9 队列归零
            waitCondition(12, () -> countLogContaining(logs, "用户重复下单，已回滚DB并原子补偿Redis库存") == 1L);
            waitAllNineQueuesAndPendingClean(V_LEGIT_CONFLICT, 12);

            Assertions.assertEquals(0L, countLogContaining(logs, "批量落库回退至逐单处理"),
                    "库存充足时冲突批次应在 executeConflictAwareBatchTx 内批处理完成，无需逐单降级");
            assertFullEndToEndConservation(V_LEGIT_CONFLICT, initialStock, Map.of(winnerOrderId, userId));
        } finally {
            detachConsumerLogAppender(logs);
        }
    }

    @Test
    @DisplayName("5. 真实批量换桶路径（executeBucketFallbackBatchTx）：32 单跨 16 桶耗尽换桶成功且零逐单回退、全链路守恒")
    void realBatchBucketExhaustionFallbackCommitsInBatchWithoutSingleFallback() throws Exception {
        int perBucket = 2;
        int initialStock = BUCKETS * perBucket; // 32
        seedVoucher(V_BATCH_BUCKET_FALLBACK, perBucket);
        ListAppender<ILoggingEvent> logs = attachConsumerLogAppender();
        try {
            Map<Long, Long> expectedWinners = new LinkedHashMap<>();
            listenerEndpointRegistry.stop();
            try {
                for (int i = 0; i < initialStock; i++) {
                    long uid = 91305000L + i;
                    long oid = acceptRealOrder(V_BATCH_BUCKET_FALLBACK, uid);
                    expectedWinners.put(oid, uid);
                }
                Assertions.assertEquals("手慢了，优惠券已抢光",
                        voucherOrderService.seckillByRedis(V_BATCH_BUCKET_FALLBACK, 91305999L));
            } finally {
                listenerEndpointRegistry.start();
            }

            waitCondition(15, () -> Integer.valueOf(initialStock).equals(
                    jdbc.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status=0", Integer.class, V_BATCH_BUCKET_FALLBACK)
            ));
            waitAllNineQueuesAndPendingClean(V_BATCH_BUCKET_FALLBACK, 12);

            Assertions.assertEquals(0L, countLogContaining(logs, "批量落库回退至逐单处理"),
                    "纯合法 32 单跨 16 桶耗尽必须走 executeBucketFallbackBatchTx 批提交，零逐单回退");
            Assertions.assertEquals(0L, countLogContaining(logs, "用户重复下单，已回滚DB并原子补偿Redis库存"),
                    "无重复用户时不得发生 Redis 补偿");
            List<Map<String, Object>> bucketDist = jdbc.queryForList(
                    "SELECT stock_bucket_id, COUNT(*) AS cnt FROM tb_voucher_order WHERE voucher_id = ? AND status = 0 GROUP BY stock_bucket_id ORDER BY stock_bucket_id",
                    V_BATCH_BUCKET_FALLBACK
            );
            Assertions.assertEquals(BUCKETS, bucketDist.size(), "32 单耗尽必须跨全部 16 个库存桶分配");
            for (Map<String, Object> row : bucketDist) {
                Assertions.assertEquals(perBucket, ((Number) row.get("cnt")).intValue(),
                        "每桶落库订单数必须精确等于每桶初始库存 " + perBucket);
            }
            assertFullEndToEndConservation(V_BATCH_BUCKET_FALLBACK, initialStock, expectedWinners);
        } finally {
            detachConsumerLogAppender(logs);
        }
    }

    @Test
    @DisplayName("6. 真实逐单回退路径（processSingleFallback）：合法预补偿冲突重放叠加尾单触发 PartialStockException 逐单收敛、零二次误补")
    void realSingleOrderFallbackPathUnderLegitimatePartialStockConflictConservesAllState() throws Exception {
        int perBucket = 1;
        int initialStock = BUCKETS * perBucket; // 16（每桶仅 1 件，确保同分片 >=2 有效单必走换桶）
        seedVoucher(V_SINGLE_FALLBACK, perBucket);
        ListAppender<ILoggingEvent> logs = attachConsumerLogAppender();
        try {
            Map<Long, Long> expectedWinners = new LinkedHashMap<>();
            // 1) 前 10 位用户真实受理并落库（剩余 6 件库存，6 桶各剩 1 件）
            for (int i = 0; i < 10; i++) {
                long uid = 91306000L + i;
                long oid = acceptRealOrder(V_SINGLE_FALLBACK, uid);
                expectedWinners.put(oid, uid);
            }
            waitCondition(12, () -> Integer.valueOf(10).equals(
                    jdbc.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status=0", Integer.class, V_SINGLE_FALLBACK)
            ));
            waitAllNineQueuesAndPendingClean(V_SINGLE_FALLBACK, 12);

            // 2) 合法故障前置：为已成单用户构造 6 条经真实预扣并已完成单次补偿的历史 dupOrderId（每次间隔 >=2ms 使雪花
            //    sequence=0 稳定命中 shard 0；后续作为消费者补偿后、ACK 前崩溃的真实 at-least-once 重放消息）
            List<Map.Entry<Long, Long>> shard0CompDups = new ArrayList<>();
            int totalCompDups = 0;
            int userIdx = 0;
            while (shard0CompDups.size() < 6) {
                Thread.sleep(2);
                long dupUser = 91306000L + (userIdx % 10);
                userIdx++;
                redis.opsForSet().remove("seckill:order:" + V_SINGLE_FALLBACK, Long.toString(dupUser));
                long dupOid = acceptRealOrder(V_SINGLE_FALLBACK, dupUser);
                createdCompOrderIds.add(dupOid);
                totalCompDups++;
                if (Math.floorMod(dupOid, 4) == 0) {
                    shard0CompDups.add(Map.entry(dupOid, dupUser));
                }
                final int expectedCompCount = totalCompDups;
                // 等待该笔真实预扣的冲突单完成补偿（库存归 6），避免连续预扣超过 6 件导致售罄
                waitCondition(8, () -> countLogContaining(logs, "用户重复下单，已回滚DB并原子补偿Redis库存") == expectedCompCount
                        && "6".equals(redis.opsForValue().get("seckill:stock:" + V_SINGLE_FALLBACK)));
            }
            waitAllNineQueuesAndPendingClean(V_SINGLE_FALLBACK, 12);
            // 核实补偿后库存严格回到 6（无漂移）
            Assertions.assertEquals("6", redis.opsForValue().get("seckill:stock:" + V_SINGLE_FALLBACK));

            // 3) 暂停消费，再真实受理 5 位新用户（每次间隔 >=2ms 使 5 笔均落 shard 0，留 1 件未售保证全程 dbStock>=1）；
            //    再将 6 条已补偿 shard 0 dupOrderId 合法重放入 shard 0，使该批次 candidates = 11 > totalAvailable(6)
            //    -> 100% 确定性触发 executeBucketFallbackBatchTx -> PartialStockException -> processSingleFallback！
            int shard0ValidCount = 0;
            listenerEndpointRegistry.stop();
            try {
                for (int i = 10; i < 15; i++) {
                    Thread.sleep(2);
                    long uid = 91306000L + i;
                    long oid = acceptRealOrder(V_SINGLE_FALLBACK, uid);
                    expectedWinners.put(oid, uid);
                    if (Math.floorMod(oid, 4) == 0) {
                        shard0ValidCount++;
                    }
                }
                Assertions.assertTrue(shard0ValidCount >= 2, "Expected >=2 valid orders on shard 0, got " + shard0ValidCount);

                for (Map.Entry<Long, Long> rep : shard0CompDups) {
                    String payload = "{\"orderId\":" + rep.getKey() + ",\"userId\":" + rep.getValue() + ",\"voucherId\":" + V_SINGLE_FALLBACK + "}";
                    rabbitTemplate.convertAndSend(
                            RabbitMqConfig.ORDER_EXCHANGE,
                            RabbitMqConfig.orderCreateRoutingKey(rep.getKey(), 4),
                            payload
                    );
                }
            } finally {
                listenerEndpointRegistry.start();
            }

            waitCondition(15, () -> Integer.valueOf(15).equals(
                    jdbc.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status=0", Integer.class, V_SINGLE_FALLBACK)
            ) && countLogContaining(logs, "用户重复下单，该订单已补偿过Redis库存，幂等跳过") >= 6L);
            waitAllNineQueuesAndPendingClean(V_SINGLE_FALLBACK, 12);

            Assertions.assertTrue(countLogContaining(logs, "批量落库回退至逐单处理") >= 1L,
                    "必须确定性触发 processSingleFallback 逐单回退路径");
            Assertions.assertTrue(countLogContaining(logs, "用户重复下单，该订单已补偿过Redis库存，幂等跳过") >= 6L,
                    "已补偿过的 6 条 dupOrderId 重放必须经 7 天幂等键跳过，零二次误补");
            Assertions.assertEquals(totalCompDups, countLogContaining(logs, "用户重复下单，已回滚DB并原子补偿Redis库存"),
                    "二次重放期间绝不得增加新的 Redis 库存补偿 INCR");
            assertFullEndToEndConservation(V_SINGLE_FALLBACK, initialStock, expectedWinners);
        } finally {
            detachConsumerLogAppender(logs);
        }
    }
}
