package com.engine.voucher;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.config.VoucherMetrics;
import com.engine.voucher.entity.LocalMessage;
import com.engine.voucher.mapper.LocalMessageMapper;
import com.engine.voucher.service.LocalMessageService;
import com.engine.voucher.service.PendingOrderTracker;
import com.engine.voucher.service.RabbitQueueInspector;
import com.engine.voucher.service.VoucherOrderService;
import com.engine.voucher.task.LocalMessageRelayTask;
import com.engine.voucher.task.OrderTimeoutScanTask;
import com.engine.voucher.task.RedisRefundRelayTask;
import com.engine.voucher.task.SeckillPendingRecoveryTask;
import com.engine.voucher.task.SeckillReconciliationTask;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

/**
 * VOUCHER-LEAN-CLOSEOUT-1231 三项可靠性修复的真实三件套（MySQL 8.0 双 1 + Redis 7 AOF + RabbitMQ 3.13）
 * 集成与真实故障注入验收测试：
 * - P1：Pending 恢复退库幂等（7天 seckill:rollback:{orderId} 守卫、并发重复扫描、中断墓碑续跑、迟到 ACK 先删 pending）；
 * - P2：RabbitQueueInspector 严格 fail-closed（真实 Broker 删除分片队列 + 真实回环 HTTP 200 缺队列/缺字段阻断补偿与对账）；
 * - P3：next_retry_time 整秒调度语义（真实 MySQL DATETIME(0) .500/.999 边界即时可见、退避绝不提前、重复扫描零双退）。
 * 每项故障注入均断言具体命中日志/返回码，绝不出现未触发故障却假绿。
 */
@SpringBootTest(properties = {
        "seckill.rate-limit.enabled=false",
        "seckill.timeout-scan.enabled=false",
        "seckill.pending-recovery.enabled=false",
        "seckill.reconcile.enabled=false",
        "seckill.refund-relay.enabled=false"
})
class ReliabilityCloseoutFaultInjectionTest {

    private static final long V_P1_REPLAY = 9131001L;
    private static final long V_P1_CONCURRENT = 9131002L;
    private static final long V_P2_BROKER_DEL = 9131003L;
    private static final long V_P2_HTTP_FAULT = 9131004L;
    private static final long V_P3_TIMEOUT = 9131005L;
    private static final long V_P3_BACKOFF = 9131006L;
    private static final List<Long> ALL_VOUCHERS = List.of(
            V_P1_REPLAY, V_P1_CONCURRENT, V_P2_BROKER_DEL, V_P2_HTTP_FAULT, V_P3_TIMEOUT, V_P3_BACKOFF
    );
    private static final int BUCKETS = 16;
    private static final DefaultRedisScript<Long> SECKILL_SCRIPT = LuaScripts.loadLong("lua/seckill.lua");
    private static final DefaultRedisScript<Long> ROLLBACK_SCRIPT = LuaScripts.loadLong("lua/seckill_rollback.lua");

    @Autowired JdbcTemplate jdbc;
    @Autowired StringRedisTemplate redis;
    @Autowired RabbitAdmin rabbitAdmin;
    @Autowired DirectExchange orderExchange;
    @Autowired RabbitListenerEndpointRegistry listenerEndpointRegistry;
    @Autowired RabbitQueueInspector rabbitQueueInspector;
    @Autowired SeckillPendingRecoveryTask pendingRecoveryTask;
    @Autowired SeckillReconciliationTask reconciliationTask;
    @Autowired VoucherOrderService voucherOrderService;
    @Autowired OrderTimeoutScanTask timeoutScanTask;
    @Autowired RedisRefundRelayTask refundRelayTask;
    @Autowired LocalMessageService localMessageService;
    @Autowired LocalMessageMapper localMessageMapper;
    @Autowired LocalMessageRelayTask localMessageRelayTask;
    @Autowired VoucherMetrics voucherMetrics;

    private final List<String> extraRedisKeysToClean = new ArrayList<>();
    private final List<Long> extraLocalMsgIdsToClean = new ArrayList<>();

    @BeforeEach
    void setup() {
        ReflectionTestUtils.setField(rabbitQueueInspector, "managementPort", 15672);
        ensureShard2DeclaredAndRunning();
        cleanup();
    }

    @AfterEach
    void cleanup() {
        ReflectionTestUtils.setField(rabbitQueueInspector, "managementPort", 15672);
        ensureShard2DeclaredAndRunning();
        for (long v : ALL_VOUCHERS) {
            jdbc.update("DELETE l FROM tb_local_message l JOIN tb_voucher_order o ON l.biz_id = CAST(o.id AS CHAR) WHERE o.voucher_id = ?", v);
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
        if (!extraLocalMsgIdsToClean.isEmpty()) {
            for (Long id : extraLocalMsgIdsToClean) {
                jdbc.update("DELETE FROM tb_local_message WHERE id = ?", id);
            }
            extraLocalMsgIdsToClean.clear();
        }
        if (!extraRedisKeysToClean.isEmpty()) {
            redis.delete(extraRedisKeysToClean);
            extraRedisKeysToClean.clear();
        }
    }

    private void ensureShard2DeclaredAndRunning() {
        Queue shard2 = QueueBuilder.durable(RabbitMqConfig.orderCreateQueueName(2))
                .deadLetterExchange(RabbitMqConfig.ORDER_DLX_EXCHANGE)
                .deadLetterRoutingKey(RabbitMqConfig.ORDER_DLQ_ROUTING_KEY)
                .build();
        Binding binding = BindingBuilder.bind(shard2).to(orderExchange)
                .with(RabbitMqConfig.orderCreateRoutingKeyForShard(2));
        rabbitAdmin.declareQueue(shard2);
        rabbitAdmin.declareBinding(binding);
        if (!listenerEndpointRegistry.isRunning()) {
            listenerEndpointRegistry.start();
        }
    }

    private void seedVoucher(long voucherId, int perBucket) {
        jdbc.update(
                "INSERT INTO tb_voucher (id, title, stock, stock_bucket_count, status, begin_time, end_time, expire_seconds) " +
                        "VALUES (?, ?, 0, ?, 1, '2020-01-01 00:00:00', '2099-12-31 23:59:59', 60)",
                voucherId, "closeout-test-" + voucherId, BUCKETS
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

    private void waitAllNineQueuesClean(int maxSec) throws InterruptedException {
        waitCondition(maxSec, () -> {
            RabbitQueueInspector.QueueAuditSnapshot snap = rabbitQueueInspector.inspect();
            return voucherMetrics.getInFlightOrderBatches() == 0
                    && snap.amqpVerified()
                    && snap.managementVerified()
                    && snap.perQueue().size() == 9
                    && snap.allSixTotal() == 0;
        });
    }

    private ListAppender<ILoggingEvent> attachAppender(Class<?> clazz) {
        Logger logger = (Logger) LoggerFactory.getLogger(clazz);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        return appender;
    }

    private void detachAppender(Class<?> clazz, ListAppender<ILoggingEvent> appender) {
        Logger logger = (Logger) LoggerFactory.getLogger(clazz);
        logger.detachAppender(appender);
        appender.stop();
    }

    private long countLog(ListAppender<ILoggingEvent> appender, String needle) {
        return appender.list.stream()
                .map(ILoggingEvent::getFormattedMessage)
                .filter(m -> m != null && m.contains(needle))
                .count();
    }

    // ========================= P1：Pending 恢复退库幂等（真实故障注入） =========================

    @Test
    @DisplayName("P1-Fault-1: O1 永久失败退库后同用户成功重抢 O2，再重放 O1 pending 恢复与直接回滚绝不误退 O2 库存与用户标记")
    void p1OrderIdGuardProtectsSubsequentOrderO2OnReplayAndLateAck() throws Exception {
        int perBucket = 5;
        int initialStock = BUCKETS * perBucket; // 80
        seedVoucher(V_P1_REPLAY, perBucket);
        waitAllNineQueuesClean(12);

        long userId = 91311001L;
        long orderIdO1 = 813100000000000001L;
        String memberO1 = PendingOrderTracker.member(orderIdO1, userId);
        String guardKeyO1 = PendingOrderTracker.rollbackGuardKey(orderIdO1);
        extraRedisKeysToClean.add(guardKeyO1);

        ListAppender<ILoggingEvent> recLogs = attachAppender(SeckillPendingRecoveryTask.class);
        try {
            // 1) 真实 seckill.lua 预扣 O1（模拟发布崩溃：未入 MQ，仅 Redis 预扣 + pending），并设重试耗尽
            Long luaO1 = redis.execute(SECKILL_SCRIPT,
                    Arrays.asList("seckill:stock:" + V_P1_REPLAY, "seckill:order:" + V_P1_REPLAY,
                            PendingOrderTracker.pendingKey(V_P1_REPLAY), PendingOrderTracker.reconcileFenceKey(V_P1_REPLAY)),
                    Long.toString(userId), Long.toString(orderIdO1), "1000");
            Assertions.assertEquals(0L, luaO1);
            Assertions.assertEquals(Integer.toString(initialStock - 1), redis.opsForValue().get("seckill:stock:" + V_P1_REPLAY));
            redis.opsForHash().put(PendingOrderTracker.pendingRetryKey(V_P1_REPLAY), memberO1, "5");

            // 2) 首次恢复：写 status=4 墓碑 + 执行 seckill_rollback.lua（返回 1，立起 7 天守卫 seckill:rollback:{O1}）
            SeckillPendingRecoveryTask.RecoveryStats first = pendingRecoveryTask.recoverVoucherOnce(V_P1_REPLAY, 2000L);
            Assertions.assertEquals(1, first.compensated());
            Assertions.assertEquals(Integer.toString(initialStock), redis.opsForValue().get("seckill:stock:" + V_P1_REPLAY));
            Assertions.assertEquals(Boolean.FALSE, redis.opsForSet().isMember("seckill:order:" + V_P1_REPLAY, Long.toString(userId)));
            Assertions.assertEquals("1", redis.opsForValue().get(guardKeyO1));
            Long ttl = redis.getExpire(guardKeyO1, TimeUnit.SECONDS);
            Assertions.assertTrue(ttl != null && ttl > TimeUnit.DAYS.toSeconds(6), "7天退库守卫 TTL 必须 > 6天, actual=" + ttl);

            // 3) 服务恢复：同一用户走真实 HTTP 业务入口 seckillByRedis 重抢成功得到新单 O2 并落库！
            String respO2 = voucherOrderService.seckillByRedis(V_P1_REPLAY, userId);
            Assertions.assertTrue(respO2.startsWith("抢券成功，订单号："), "O1 墓碑退库后同用户必须可合法重抢 O2: " + respO2);
            long orderIdO2 = Long.parseLong(respO2.substring("抢券成功，订单号：".length()).trim());
            Assertions.assertNotEquals(orderIdO1, orderIdO2);
            waitCondition(12, () -> Integer.valueOf(1).equals(
                    jdbc.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE id=? AND status=0", Integer.class, orderIdO2)
            ));
            waitAllNineQueuesClean(12);

            // 4) 故障注入：模拟旧扫描/锁过期重放把 O1 重新塞回 pending 并再次调用 recoverVoucherOnce + 直接重放 seckill_rollback.lua
            redis.opsForHash().put(PendingOrderTracker.pendingKey(V_P1_REPLAY), memberO1, "1000");
            SeckillPendingRecoveryTask.RecoveryStats replay = pendingRecoveryTask.recoverVoucherOnce(V_P1_REPLAY, 2000L);
            Assertions.assertEquals(0, replay.compensated(), "命中 7天 orderId 守卫绝不可二次计入补偿");
            Assertions.assertTrue(countLog(recLogs, "[PENDING_RECOVERY_ROLLBACK_ALREADY_APPLIED]") >= 1L,
                    "必须有真实守卫命中日志证据");

            // 再直接重放 Lua（即使 pending 已不存在，模拟迟到重放）必须返回 3 且零改动 O2！
            Long directReplay = redis.execute(ROLLBACK_SCRIPT,
                    Arrays.asList("seckill:stock:" + V_P1_REPLAY, "seckill:order:" + V_P1_REPLAY,
                            PendingOrderTracker.pendingKey(V_P1_REPLAY), PendingOrderTracker.reconcileFenceKey(V_P1_REPLAY),
                            guardKeyO1),
                    Long.toString(userId), memberO1, "604800");
            Assertions.assertEquals(3L, directReplay, "已退库 orderId 重放必须返回 3 (幂等跳过)");

            // 5) 全链路守恒断言：O2 丝毫无损，库存严格为 initialStock - 1，无二次退库！
            Assertions.assertEquals(Integer.toString(initialStock - 1), redis.opsForValue().get("seckill:stock:" + V_P1_REPLAY));
            Assertions.assertEquals(initialStock - 1,
                    jdbc.queryForObject("SELECT SUM(stock) FROM tb_voucher_stock_bucket WHERE voucher_id=?", Integer.class, V_P1_REPLAY));
            Assertions.assertEquals(Set.of(Long.toString(userId)), redis.opsForSet().members("seckill:order:" + V_P1_REPLAY));
            Assertions.assertEquals(0L, redis.opsForHash().size(PendingOrderTracker.pendingKey(V_P1_REPLAY)));

            // 6) 补充边界：迟到 ACK 先删 pending 后再执行 O3 回滚，仍必须成功退库（不依赖 HDEL==1），二次重放返回 3
            long userIdO3 = 91311003L;
            long orderIdO3 = 813100000000000003L;
            String memberO3 = PendingOrderTracker.member(orderIdO3, userIdO3);
            String guardKeyO3 = PendingOrderTracker.rollbackGuardKey(orderIdO3);
            extraRedisKeysToClean.add(guardKeyO3);
            Assertions.assertEquals(0L, redis.execute(SECKILL_SCRIPT,
                    Arrays.asList("seckill:stock:" + V_P1_REPLAY, "seckill:order:" + V_P1_REPLAY,
                            PendingOrderTracker.pendingKey(V_P1_REPLAY), PendingOrderTracker.reconcileFenceKey(V_P1_REPLAY)),
                    Long.toString(userIdO3), Long.toString(orderIdO3), "1000"));
            // 模拟迟到 ACK 先清掉 pending
            Assertions.assertEquals(1L, redis.opsForHash().delete(PendingOrderTracker.pendingKey(V_P1_REPLAY), memberO3));
            // 首次回滚必须返回 1（防库存泄漏），二次回滚必须返回 3（防重复退库）
            Long rbFirst = redis.execute(ROLLBACK_SCRIPT,
                    Arrays.asList("seckill:stock:" + V_P1_REPLAY, "seckill:order:" + V_P1_REPLAY,
                            PendingOrderTracker.pendingKey(V_P1_REPLAY), PendingOrderTracker.reconcileFenceKey(V_P1_REPLAY),
                            guardKeyO3),
                    Long.toString(userIdO3), memberO3, "604800");
            Long rbSecond = redis.execute(ROLLBACK_SCRIPT,
                    Arrays.asList("seckill:stock:" + V_P1_REPLAY, "seckill:order:" + V_P1_REPLAY,
                            PendingOrderTracker.pendingKey(V_P1_REPLAY), PendingOrderTracker.reconcileFenceKey(V_P1_REPLAY),
                            guardKeyO3),
                    Long.toString(userIdO3), memberO3, "604800");
            Assertions.assertEquals(1L, rbFirst, "迟到 ACK 已删 pending 时首次回滚仍须成功防库存泄漏");
            Assertions.assertEquals(3L, rbSecond, "二次回滚必须命中守卫返回 3");
            Assertions.assertEquals(Integer.toString(initialStock - 1), redis.opsForValue().get("seckill:stock:" + V_P1_REPLAY));
        } finally {
            detachAppender(SeckillPendingRecoveryTask.class, recLogs);
        }
    }

    @Test
    @DisplayName("P1-Fault-2: 中断 status=4 墓碑叠加 8 线程并发重复扫描 recoverVoucherOnce，Redis 库存严格只回滚 1 次")
    void p1ConcurrentRecoveryOnInterruptedTombstoneRollsBackStrictlyOnce() throws Exception {
        int perBucket = 5;
        int initialStock = BUCKETS * perBucket; // 80
        seedVoucher(V_P1_CONCURRENT, perBucket);
        waitAllNineQueuesClean(12);

        long userId = 91312001L;
        long orderId = 813100000000000002L;
        String guardKey = PendingOrderTracker.rollbackGuardKey(orderId);
        extraRedisKeysToClean.add(guardKey);

        // 真实预扣 + 预置已提交但崩溃中断的 status=4 墓碑（模拟墓碑提交后、Redis 回滚前进程宕机）
        Assertions.assertEquals(0L, redis.execute(SECKILL_SCRIPT,
                Arrays.asList("seckill:stock:" + V_P1_CONCURRENT, "seckill:order:" + V_P1_CONCURRENT,
                        PendingOrderTracker.pendingKey(V_P1_CONCURRENT), PendingOrderTracker.reconcileFenceKey(V_P1_CONCURRENT)),
                Long.toString(userId), Long.toString(orderId), "1000"));
        jdbc.update("INSERT INTO tb_voucher_order(id, user_id, voucher_id, stock_bucket_id, status, create_time) VALUES (?, ?, ?, NULL, 4, NOW())",
                orderId, userId, V_P1_CONCURRENT);

        // 8 线程同时并发触发 recoverVoucherOnce（模拟锁过期重叠扫描）
        int threads = 8;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch gate = new CountDownLatch(1);
        List<Future<SeckillPendingRecoveryTask.RecoveryStats>> futs = new ArrayList<>();
        try {
            for (int i = 0; i < threads; i++) {
                futs.add(pool.submit(() -> {
                    gate.await();
                    return pendingRecoveryTask.recoverVoucherOnce(V_P1_CONCURRENT, 2000L);
                }));
            }
            gate.countDown();
            int totalComp = 0;
            for (Future<SeckillPendingRecoveryTask.RecoveryStats> f : futs) {
                totalComp += f.get(15, TimeUnit.SECONDS).compensated();
            }
            Assertions.assertEquals(1, totalComp, "8 线程并发扫描中断墓碑，仅允许 1 个线程完成有效回滚计数");
            Assertions.assertEquals(Integer.toString(initialStock), redis.opsForValue().get("seckill:stock:" + V_P1_CONCURRENT),
                    "Redis 库存必须精确回到 80，零二次退库");
            Assertions.assertEquals(Boolean.FALSE, redis.opsForSet().isMember("seckill:order:" + V_P1_CONCURRENT, Long.toString(userId)));
            Assertions.assertEquals(0L, redis.opsForHash().size(PendingOrderTracker.pendingKey(V_P1_CONCURRENT)));
            Assertions.assertEquals("1", redis.opsForValue().get(guardKey));
        } finally {
            pool.shutdownNow();
        }
    }

    // ========================= P2：RabbitQueueInspector 真实 Broker + 真实 HTTP 故障注入 =========================

    @Test
    @DisplayName("P2-Fault-1: 真实 Broker 删除分片队列 order.create.queue.2，恢复补偿与静默对账双双 fail-closed 拦截，重建后恢复收敛")
    void p2RealBrokerDeletedShardQueueBlocksCompensationAndReconciliation() throws Exception {
        int perBucket = 5;
        int initialStock = BUCKETS * perBucket;
        seedVoucher(V_P2_BROKER_DEL, perBucket);
        waitAllNineQueuesClean(12);

        long userId = 91313001L;
        long orderId = 813100000000000010L;
        String member = PendingOrderTracker.member(orderId, userId);
        extraRedisKeysToClean.add(PendingOrderTracker.rollbackGuardKey(orderId));

        Assertions.assertEquals(0L, redis.execute(SECKILL_SCRIPT,
                Arrays.asList("seckill:stock:" + V_P2_BROKER_DEL, "seckill:order:" + V_P2_BROKER_DEL,
                        PendingOrderTracker.pendingKey(V_P2_BROKER_DEL), PendingOrderTracker.reconcileFenceKey(V_P2_BROKER_DEL)),
                Long.toString(userId), Long.toString(orderId), "1000"));
        redis.opsForHash().put(PendingOrderTracker.pendingRetryKey(V_P2_BROKER_DEL), member, "5");

        ListAppender<ILoggingEvent> recLogs = attachAppender(SeckillPendingRecoveryTask.class);
        try {
            // 暂停消费并真实在 RabbitMQ Broker 删除分片队列 order.create.queue.2
            listenerEndpointRegistry.stop();
            Assertions.assertTrue(rabbitAdmin.deleteQueue(RabbitMqConfig.orderCreateQueueName(2)),
                    "必须在真实 RabbitMQ 上成功删除 order.create.queue.2 以注入真实缺队列故障");

            waitCondition(8, () -> {
                RabbitQueueInspector.QueueAuditSnapshot s = rabbitQueueInspector.inspect();
                return !s.amqpVerified() && !s.managementVerified();
            });
            RabbitQueueInspector.QueueAuditSnapshot brokenSnap = rabbitQueueInspector.inspect();
            Assertions.assertFalse(brokenSnap.amqpVerified(), "真实缺分片队列 AMQP 必须 fail-closed");
            Assertions.assertFalse(brokenSnap.managementVerified(), "真实缺分片队列 Management 必须 fail-closed");
            Assertions.assertTrue(brokenSnap.errorReason() != null && brokenSnap.errorReason().contains("order.create.queue.2"),
                    "errorReason 必须指明缺失队列: " + brokenSnap.errorReason());

            // 1) 真实 SeckillPendingRecoveryTask 必须延后补偿、零墓碑、零改动 Redis！
            SeckillPendingRecoveryTask.RecoveryStats deferred = pendingRecoveryTask.recoverVoucherOnce(V_P2_BROKER_DEL, 2000L);
            Assertions.assertEquals(0, deferred.compensated(), "缺队列时严禁执行退库补偿");
            Assertions.assertEquals(1, deferred.deferred(), "缺队列时必须延后补偿");
            Assertions.assertTrue(countLog(recLogs, "[PENDING_RECOVERY_DEFER_COMPENSATION]") >= 1L,
                    "必须命中延后补偿日志");
            Assertions.assertEquals(Integer.toString(initialStock - 1), redis.opsForValue().get("seckill:stock:" + V_P2_BROKER_DEL));

            // 2) 暂时移开 pending 制造纯对账漂移，真实 SeckillReconciliationTask 仍必须因缺队列 fail-closed 拒绝改写 Redis！
            redis.opsForHash().delete(PendingOrderTracker.pendingKey(V_P2_BROKER_DEL), member);
            try {
                SeckillReconciliationTask.ReconciliationReport skipped = reconciliationTask.reconcileVoucher(V_P2_BROKER_DEL, true);
                Assertions.assertFalse(skipped.executed(), "真实缺队列时对账必须 fail-closed 拒绝执行");
                Assertions.assertEquals(Integer.toString(initialStock - 1), redis.opsForValue().get("seckill:stock:" + V_P2_BROKER_DEL),
                        "对账跳过时绝不得修改 Redis 库存");
            } finally {
                redis.opsForHash().put(PendingOrderTracker.pendingKey(V_P2_BROKER_DEL), member, "1000");
            }

            // 3) 恢复重建 order.create.queue.2 并启动消费者 -> 等待全 9 队列验证通过 -> 恢复收敛
            ensureShard2DeclaredAndRunning();
            waitAllNineQueuesClean(12);
            SeckillPendingRecoveryTask.RecoveryStats converged = pendingRecoveryTask.recoverVoucherOnce(V_P2_BROKER_DEL, 2000L);
            Assertions.assertEquals(1, converged.compensated());
            Assertions.assertEquals(Integer.toString(initialStock), redis.opsForValue().get("seckill:stock:" + V_P2_BROKER_DEL));
            Assertions.assertEquals(0L, redis.opsForHash().size(PendingOrderTracker.pendingKey(V_P2_BROKER_DEL)));
        } finally {
            detachAppender(SeckillPendingRecoveryTask.class, recLogs);
            ensureShard2DeclaredAndRunning();
        }
    }

    @Test
    @DisplayName("P2-Fault-2: 真实回环 HTTP Server 返回 200 缺追踪队列与缺计数字段，生产 Inspector/恢复/对账全链路 fail-closed")
    void p2RealHttp200MissingQueueAndMissingFieldBlockRecoveryAndReconcile() throws Exception {
        int perBucket = 5;
        int initialStock = BUCKETS * perBucket;
        seedVoucher(V_P2_HTTP_FAULT, perBucket);
        waitAllNineQueuesClean(12);

        long userId = 91314001L;
        long orderId = 813100000000000011L;
        String member = PendingOrderTracker.member(orderId, userId);
        extraRedisKeysToClean.add(PendingOrderTracker.rollbackGuardKey(orderId));

        Assertions.assertEquals(0L, redis.execute(SECKILL_SCRIPT,
                Arrays.asList("seckill:stock:" + V_P2_HTTP_FAULT, "seckill:order:" + V_P2_HTTP_FAULT,
                        PendingOrderTracker.pendingKey(V_P2_HTTP_FAULT), PendingOrderTracker.reconcileFenceKey(V_P2_HTTP_FAULT)),
                Long.toString(userId), Long.toString(orderId), "1000"));
        redis.opsForHash().put(PendingOrderTracker.pendingRetryKey(V_P2_HTTP_FAULT), member, "5");

        List<String> allNine = rabbitQueueInspector.allTrackedQueues();
        Assertions.assertEquals(9, allNine.size());
        String missingQueueBody = "[" + allNine.stream()
                .filter(q -> !q.equals("order.create.queue.3"))
                .map(q -> "{\"name\":\"" + q + "\",\"durable\":true,\"messages_ready\":0,\"messages_unacknowledged\":0,\"messages\":0}")
                .collect(Collectors.joining(",")) + "]";
        String missingFieldBody = "[" + allNine.stream()
                .map(q -> q.equals("order.create.queue.1")
                        ? "{\"name\":\"" + q + "\",\"durable\":true,\"messages_ready\":0}"
                        : "{\"name\":\"" + q + "\",\"durable\":true,\"messages_ready\":0,\"messages_unacknowledged\":0,\"messages\":0}")
                .collect(Collectors.joining(",")) + "]";

        AtomicReference<String> responseBody = new AtomicReference<>(missingQueueBody);
        HttpServer stubMgmt = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 8);
        stubMgmt.createContext("/api/queues/", ex -> {
            byte[] bytes = responseBody.get().getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(200, bytes.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(bytes);
            }
        });
        stubMgmt.start();
        try {
            ReflectionTestUtils.setField(rabbitQueueInspector, "managementPort", stubMgmt.getAddress().getPort());

            // Case A: 真实 TCP HTTP 200 缺少 order.create.queue.3
            RabbitQueueInspector.QueueAuditSnapshot snapA = rabbitQueueInspector.inspect();
            Assertions.assertTrue(snapA.amqpVerified());
            Assertions.assertFalse(snapA.managementVerified());
            Assertions.assertEquals("mgmt_queue_missing:order.create.queue.3", snapA.errorReason());
            SeckillPendingRecoveryTask.RecoveryStats defA = pendingRecoveryTask.recoverVoucherOnce(V_P2_HTTP_FAULT, 2000L);
            Assertions.assertEquals(0, defA.compensated());
            Assertions.assertEquals(1, defA.deferred());

            // Case B: 真实 TCP HTTP 200 全部 9 队列存在但 order.create.queue.1 缺 messages_unacknowledged
            responseBody.set(missingFieldBody);
            RabbitQueueInspector.QueueAuditSnapshot snapB = rabbitQueueInspector.inspect();
            Assertions.assertTrue(snapB.amqpVerified());
            Assertions.assertFalse(snapB.managementVerified());
            Assertions.assertEquals("mgmt_fields_missing:order.create.queue.1", snapB.errorReason());
            // Case A 延后时已将 pending 时间戳推进至 nowMs + retryBackoffMs，故 Case B 使用 Long.MAX_VALUE 触发立即复检
            SeckillPendingRecoveryTask.RecoveryStats defB = pendingRecoveryTask.recoverVoucherOnce(V_P2_HTTP_FAULT, Long.MAX_VALUE);
            Assertions.assertEquals(0, defB.compensated());
            Assertions.assertEquals(1, defB.deferred());

            // 同故障下对账亦必须拒绝改写 Redis
            redis.opsForHash().delete(PendingOrderTracker.pendingKey(V_P2_HTTP_FAULT), member);
            try {
                SeckillReconciliationTask.ReconciliationReport skipB = reconciliationTask.reconcileVoucher(V_P2_HTTP_FAULT, true);
                Assertions.assertFalse(skipB.executed());
                Assertions.assertEquals(Integer.toString(initialStock - 1), redis.opsForValue().get("seckill:stock:" + V_P2_HTTP_FAULT));
            } finally {
                redis.opsForHash().put(PendingOrderTracker.pendingKey(V_P2_HTTP_FAULT), member, "1000");
            }
        } finally {
            stubMgmt.stop(0);
            ReflectionTestUtils.setField(rabbitQueueInspector, "managementPort", 15672);
        }

        // 切回真实 RabbitMQ 15672 后正常恢复收敛
        waitAllNineQueuesClean(12);
        SeckillPendingRecoveryTask.RecoveryStats ok = pendingRecoveryTask.recoverVoucherOnce(V_P2_HTTP_FAULT, 2000L);
        Assertions.assertEquals(1, ok.compensated());
        Assertions.assertEquals(Integer.toString(initialStock), redis.opsForValue().get("seckill:stock:" + V_P2_HTTP_FAULT));
    }

    // ========================= P3：next_retry_time 真实 MySQL DATETIME(0) 精度与调度语义 =========================

    @Test
    @DisplayName("P3-Fault-1: 真实 MySQL .500/.999 纳秒写入立即扫描不因 DATETIME(0) 进位漏拉取，重复扫描零双退")
    void p3SubSecondNanosecondImmediateVisibilityAndDuplicateScanIdempotency() {
        int perBucket = 5;
        int initialStock = BUCKETS * perBucket; // 80
        int expiredCount = 10;
        seedVoucher(V_P3_TIMEOUT, perBucket);

        // 构造 10 笔已过期订单（120s 前创建，expire_seconds=60），扣减 DB 与 Redis 保持初始一致
        jdbc.update("UPDATE tb_voucher_stock_bucket SET stock = 0 WHERE voucher_id = ? AND bucket_id = 0", V_P3_TIMEOUT);
        jdbc.update("UPDATE tb_voucher_stock_bucket SET stock = 0 WHERE voucher_id = ? AND bucket_id = 1", V_P3_TIMEOUT);
        redis.opsForValue().set("seckill:stock:" + V_P3_TIMEOUT, Integer.toString(initialStock - expiredCount));
        for (int i = 0; i < expiredCount; i++) {
            long oid = 813150000000L + i;
            long uid = 91315000L + i;
            int bucket = i < 5 ? 0 : 1;
            jdbc.update("INSERT INTO tb_voucher_order(id,user_id,voucher_id,stock_bucket_id,status,create_time) " +
                    "VALUES (?,?,?,?,0,DATE_SUB(NOW(), INTERVAL 120 SECOND))", oid, uid, V_P3_TIMEOUT, bucket);
            redis.opsForSet().add("seckill:order:" + V_P3_TIMEOUT, Long.toString(uid));
        }

        // 在最易触发 MySQL DATETIME(0) 向上进位 +1s 的 .999_999_999 纳秒边界执行超时扫描！
        LocalDateTime boundary999 = LocalDateTime.of(2026, 12, 31, 12, 0, 10, 999_999_999);
        int scanned = timeoutScanTask.processOneBatch(boundary999);
        Assertions.assertEquals(expiredCount, scanned);

        // 核验真实 MySQL 落盘的 next_retry_time 严格等于 12:00:10（绝未进位至 12:00:11！）
        List<Timestamp> storedTimes = jdbc.queryForList(
                "SELECT l.next_retry_time FROM tb_local_message l JOIN tb_voucher_order o ON l.biz_id = CAST(o.id AS CHAR) WHERE o.voucher_id = ?",
                Timestamp.class, V_P3_TIMEOUT
        );
        Assertions.assertEquals(expiredCount, storedTimes.size());
        for (Timestamp ts : storedTimes) {
            Assertions.assertEquals(LocalDateTime.of(2026, 12, 31, 12, 0, 10, 0), ts.toLocalDateTime(),
                    "MySQL DATETIME(0) 存储值必须为整秒 12:00:10，绝不可进位至 12:00:11");
        }

        // 同一 .999_999_999 时间戳立即执行补偿扫描：必须一次性全额拉取 10 条并回补 Redis！
        int relayedFirst = refundRelayTask.relayOneBatch(boundary999);
        Assertions.assertEquals(expiredCount, relayedFirst, "同秒 .999 立即扫描必须 100% 拉取全部 10 条，零漏扫");

        // 重复扫描 2 次（到期后重复扫）：返回 0，零二次退库！
        Assertions.assertEquals(0, refundRelayTask.relayOneBatch(boundary999));
        Assertions.assertEquals(0, refundRelayTask.relayOneBatch(boundary999.plusSeconds(1)));

        // 全链路守恒验证：DB 16 桶、Redis 库存、用户集、已退集合严格一致
        Assertions.assertEquals(initialStock,
                jdbc.queryForObject("SELECT SUM(stock) FROM tb_voucher_stock_bucket WHERE voucher_id=?", Integer.class, V_P3_TIMEOUT));
        Assertions.assertEquals(Integer.toString(initialStock), redis.opsForValue().get("seckill:stock:" + V_P3_TIMEOUT));
        Assertions.assertEquals(0L, redis.opsForSet().size("seckill:order:" + V_P3_TIMEOUT));
        Assertions.assertEquals((long) expiredCount, redis.opsForSet().size("seckill:refund:" + V_P3_TIMEOUT));
    }

    @Test
    @DisplayName("P3-Fault-2: 真实 MySQL 延迟退避与 LocalMessageService 秒边界（到期前绝不提前拉取，到点精确拉取一次）")
    void p3DelayedBackoffAndLocalMessageSecondBoundariesInRealMysql() {
        int perBucket = 5;
        int initialStock = BUCKETS * perBucket;
        seedVoucher(V_P3_BACKOFF, perBucket);

        // A) LocalMessageService.saveMessage 在 .999_999_999 纳秒写入，立即按同秒查询必须可见
        LocalDateTime tSave999 = LocalDateTime.of(2026, 12, 31, 14, 30, 10, 999_999_999);
        LocalMessage saved = localMessageService.saveMessage(
                "TEST_P3_MSG", "p3-biz-1", RabbitMqConfig.ORDER_EXCHANGE, "test.p3", "{}", tSave999);
        extraLocalMsgIdsToClean.add(saved.getId());
        Timestamp storedSave = jdbc.queryForObject(
                "SELECT next_retry_time FROM tb_local_message WHERE id = ?", Timestamp.class, saved.getId());
        Assertions.assertEquals(LocalDateTime.of(2026, 12, 31, 14, 30, 10, 0), storedSave.toLocalDateTime());
        List<LocalMessage> dueNow = localMessageMapper.selectPendingMessages(
                LocalMessageService.immediateRetryTime(tSave999), 100);
        Assertions.assertTrue(dueNow.stream().anyMatch(m -> saved.getId().equals(m.getId())),
                "saveMessage 在 .999 边界写入后同秒查询必须立即可见");
        // 到期前 1 毫秒（14:30:09.999）查询不得提前拉取
        List<LocalMessage> beforeDue = localMessageMapper.selectPendingMessages(
                LocalMessageService.immediateRetryTime(LocalDateTime.of(2026, 12, 31, 14, 30, 9, 999_999_999)), 100);
        Assertions.assertTrue(beforeDue.stream().noneMatch(m -> saved.getId().equals(m.getId())),
                "到期前 1ms 严禁提前拉取");

        // B) 延迟退避：在 14:30:10.001 失败并退避 10s -> 落盘应为 14:30:21（而非截断到 14:30:20 提前 0.999s 触发！）
        LocalDateTime tFail001 = LocalDateTime.of(2026, 12, 31, 14, 30, 10, 1_000_000);
        LocalDateTime retryAt = LocalMessageService.delayedRetryTime(tFail001, 10L);
        Assertions.assertEquals(LocalDateTime.of(2026, 12, 31, 14, 30, 21, 0), retryAt);
        localMessageMapper.markFailed(5, retryAt, saved.getId());

        // 在 14:30:20.999（距失败仅 10.998s -> 不，距 14:30:10.001 已 10.998s；验证 14:30:20.000 距失败仅 9.999s 不得提前！）
        List<LocalMessage> earlyAt20 = localMessageMapper.selectPendingMessages(
                LocalMessageService.immediateRetryTime(LocalDateTime.of(2026, 12, 31, 14, 30, 20, 999_999_999)), 100);
        Assertions.assertTrue(earlyAt20.stream().noneMatch(m -> saved.getId().equals(m.getId())),
                "含毫秒退避 10s 在第 20 秒不得提前触发");

        // 到点 14:30:21.000 精确拉取
        List<LocalMessage> exactAt21 = localMessageMapper.selectPendingMessages(
                LocalMessageService.immediateRetryTime(LocalDateTime.of(2026, 12, 31, 14, 30, 21, 0)), 100);
        Assertions.assertTrue(exactAt21.stream().anyMatch(m -> saved.getId().equals(m.getId())),
                "到点 14:30:21.000 必须精确拉取");

        // C) 真实 REDIS_REFUND 退避故障路径：先删 seckill:stock key 触发真实补偿失败退避（10s），验证退避前扫描返回 0，恢复 stock key 且到点后精确补偿 1 次
        long oid = 813160000001L;
        long uid = 91316001L;
        redis.opsForSet().add("seckill:order:" + V_P3_BACKOFF, Long.toString(uid));
        redis.delete("seckill:stock:" + V_P3_BACKOFF); // 故障注入：库存 key 缺失导致脚本返回 2 触发 retry 退避
        LocalMessage refundMsg = localMessageService.saveMessage(
                LocalMessageService.REDIS_REFUND, Long.toString(oid), "", "",
                "{\"voucherId\":\"" + V_P3_BACKOFF + "\",\"userId\":\"" + uid + "\"}",
                tFail001);
        extraLocalMsgIdsToClean.add(refundMsg.getId());

        // 首次扫描命中故障 -> 触发 retry(msg, tFail001) -> next_retry_time 设为 14:30:21，status 保持 0
        Assertions.assertEquals(1, refundRelayTask.relayOneBatch(tFail001));
        Map<String, Object> rowAfterFail = jdbc.queryForMap(
                "SELECT status, retry_count, next_retry_time FROM tb_local_message WHERE id = ?", refundMsg.getId());
        Assertions.assertEquals(0, ((Number) rowAfterFail.get("status")).intValue());
        Assertions.assertEquals(1, ((Number) rowAfterFail.get("retry_count")).intValue());
        Object rawNextRetry = rowAfterFail.get("next_retry_time");
        LocalDateTime actualNextRetry = rawNextRetry instanceof Timestamp ts ? ts.toLocalDateTime() : (LocalDateTime) rawNextRetry;
        Assertions.assertEquals(LocalDateTime.of(2026, 12, 31, 14, 30, 21, 0), actualNextRetry);

        // 恢复 Redis stock key，在退避到期前（14:30:20.999）扫描必须返回 0（不提前！）
        redis.opsForValue().set("seckill:stock:" + V_P3_BACKOFF, Integer.toString(initialStock - 1));
        Assertions.assertEquals(0, refundRelayTask.relayOneBatch(LocalDateTime.of(2026, 12, 31, 14, 30, 20, 999_999_999)));
        Assertions.assertEquals(Integer.toString(initialStock - 1), redis.opsForValue().get("seckill:stock:" + V_P3_BACKOFF));

        // 到点 14:30:21.000 扫描：精确回补 1 次，且再次扫描返回 0！
        Assertions.assertEquals(1, refundRelayTask.relayOneBatch(LocalDateTime.of(2026, 12, 31, 14, 30, 21, 0)));
        Assertions.assertEquals(0, refundRelayTask.relayOneBatch(LocalDateTime.of(2026, 12, 31, 14, 30, 22, 0)));
        Assertions.assertEquals(Integer.toString(initialStock), redis.opsForValue().get("seckill:stock:" + V_P3_BACKOFF));
        Assertions.assertEquals(0L, redis.opsForSet().size("seckill:order:" + V_P3_BACKOFF));
    }
}
