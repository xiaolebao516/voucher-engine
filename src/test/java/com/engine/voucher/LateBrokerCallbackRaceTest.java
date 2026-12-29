package com.engine.voucher;

import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.config.StripedPublisherConnectionFactory;
import com.engine.voucher.config.VoucherMetrics;
import com.engine.voucher.mapper.VoucherMapper;
import com.engine.voucher.mapper.VoucherOrderMapper;
import com.engine.voucher.service.LocalMessageService;
import com.engine.voucher.service.PendingOrderTracker;
import com.engine.voucher.service.RabbitQueueInspector;
import com.engine.voucher.service.RateLimiter;
import com.engine.voucher.service.StockBucketService;
import com.engine.voucher.service.VoucherOrderServiceImpl;
import com.engine.voucher.task.SeckillPendingRecoveryTask;
import com.engine.voucher.task.SeckillReconciliationTask;
import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpIOException;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.connection.ChannelProxy;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.connection.PendingConfirm;
import org.springframework.amqp.rabbit.connection.PublisherCallbackChannel;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 真实 Broker 迟到回调竞态与同步发送异常竞态集成验证（真实 MySQL 8.0 双 1 + Redis 7 AOF + RabbitMQ 3.13）：
 * 明确区分三类确认信号，绝不混称：
 * 1) 真实 Broker basic.nack（reject-publish 队列满拒收）：ack=false, cause=null, returned=null；
 * 2) 真实 Broker mandatory basic.return 后 basic.ack（NO_ROUTE 312）：ack=true, cause=null, returned!=null；
 * 3) 客户端合成 NACK（PublisherCallbackChannelImpl.shutdownCompleted 通道/连接强制中止）：ack=false, cause!=null, returned=null；
 * 4) 同步 convertAndSend 异常与并发恢复/半写竞态：验证不盲回滚 Redis，由 Pending 恢复 + MySQL 唯一裁决收敛；
 * 5) 真实失败未成单路径：验证临时失败可恢复落库，永久不可恢复时经 6 队列围栏 + status=4 墓碑安全补偿。
 */
@SpringBootTest(properties = {
        "seckill.rate-limit.enabled=false",
        "seckill.timeout-scan.enabled=false",
        "seckill.pending-recovery.enabled=false",
        "seckill.reconcile.enabled=false"
})
class LateBrokerCallbackRaceTest {

    private static final long BASE_VOUCHER = 9129000L;
    private static final int BUCKETS = 16;
    private static final int STOCK_PER_BUCKET = 8;
    private static final int INITIAL_STOCK = BUCKETS * STOCK_PER_BUCKET; // 128
    private static final DefaultRedisScript<Long> SECKILL_SCRIPT = LuaScripts.loadLong("lua/seckill.lua");

    @Autowired JdbcTemplate jdbc;
    @Autowired StringRedisTemplate redis;
    @Autowired RabbitTemplate liveRabbitTemplate;
    @Autowired RabbitAdmin rabbitAdmin;
    @Autowired RabbitListenerEndpointRegistry listenerEndpointRegistry;
    @Autowired RabbitQueueInspector rabbitQueueInspector;
    @Autowired SeckillPendingRecoveryTask pendingRecoveryTask;
    @Autowired SeckillReconciliationTask reconciliationTask;
    @Autowired PendingOrderTracker pendingOrderTracker;
    @Autowired VoucherOrderMapper voucherOrderMapper;
    @Autowired VoucherMapper voucherMapper;
    @Autowired RateLimiter rateLimiter;
    @Autowired StockBucketService stockBucketService;
    @Autowired VoucherMetrics voucherMetrics;
    @Autowired LocalMessageService localMessageService;

    private record CapturedConfirm(CorrelationData correlationData, boolean ack, String cause) {}
    private record LedgerSnapshot(int redisStock, int dbStock, boolean userInRedisSet, boolean pendingPresent, int activeDbOrders) {}

    private final List<Long> testVouchers = List.of(
            BASE_VOUCHER + 1,
            BASE_VOUCHER + 2,
            BASE_VOUCHER + 3,
            BASE_VOUCHER + 4,
            BASE_VOUCHER + 5,
            BASE_VOUCHER + 6,
            BASE_VOUCHER + 7,
            BASE_VOUCHER + 8,
            BASE_VOUCHER + 9,
            BASE_VOUCHER + 10,
            BASE_VOUCHER + 11
    );

    @BeforeEach
    void setup() {
        cleanupAll();
    }

    @AfterEach
    void cleanupAll() {
        rabbitAdmin.purgeQueue(RabbitMqConfig.ORDER_RETRY_5S_QUEUE, false);
        rabbitAdmin.purgeQueue(RabbitMqConfig.ORDER_RETRY_30S_QUEUE, false);
        rabbitAdmin.purgeQueue(RabbitMqConfig.ORDER_DELAY_QUEUE, false);
        rabbitAdmin.purgeQueue(RabbitMqConfig.ORDER_DLQ_QUEUE, false);
        rabbitAdmin.purgeQueue(RabbitMqConfig.ORDER_TIMEOUT_DLQ, false);
        waitAllSixQueuesClean(15);
        for (long v : testVouchers) {
            jdbc.update("DELETE l FROM tb_local_message l JOIN tb_voucher_order o ON l.biz_id=CAST(o.id AS CHAR) WHERE o.voucher_id=?", v);
            jdbc.update("DELETE FROM tb_voucher_order WHERE voucher_id=?", v);
            jdbc.update("DELETE FROM tb_voucher_stock_bucket WHERE voucher_id=?", v);
            jdbc.update("DELETE FROM tb_voucher WHERE id=?", v);
            redis.delete(List.of(
                    "seckill:stock:" + v,
                    "seckill:order:" + v,
                    "seckill:refund:" + v,
                    PendingOrderTracker.pendingKey(v),
                    PendingOrderTracker.pendingRetryKey(v),
                    PendingOrderTracker.reconcileFenceKey(v)
            ));
        }
        var rbKeys = redis.keys(PendingOrderTracker.ROLLBACK_GUARD_PREFIX + "*");
        if (rbKeys != null && !rbKeys.isEmpty()) {
            redis.delete(rbKeys);
        }
    }

    private void seedVoucher(long voucherId) {
        jdbc.update("INSERT INTO tb_voucher(id,title,stock,stock_bucket_count,status,begin_time,end_time,expire_seconds) "
                + "VALUES (?, 'late-cb-race-it', 0, ?, 1, '2020-01-01', '2099-12-31', 3600)", voucherId, BUCKETS);
        for (int b = 0; b < BUCKETS; b++) {
            jdbc.update("INSERT INTO tb_voucher_stock_bucket(voucher_id,bucket_id,stock) VALUES (?,?,?)",
                    voucherId, b, STOCK_PER_BUCKET);
        }
        redis.opsForValue().set("seckill:stock:" + voucherId, String.valueOf(INITIAL_STOCK));
    }

    private void reserveViaRealLua(long voucherId, long userId, long orderId, long tsMs) {
        Long res = redis.execute(
                SECKILL_SCRIPT,
                List.of("seckill:stock:" + voucherId, "seckill:order:" + voucherId,
                        PendingOrderTracker.pendingKey(voucherId), PendingOrderTracker.reconcileFenceKey(voucherId)),
                Long.toString(userId), Long.toString(orderId), Long.toString(tsMs)
        );
        Assertions.assertEquals(0L, res, "seckill.lua 预扣必须返回 0");
    }

    private LedgerSnapshot snapshot(long voucherId, long userId, long orderId) {
        String rStockStr = redis.opsForValue().get("seckill:stock:" + voucherId);
        int rStock = rStockStr != null ? Integer.parseInt(rStockStr) : -1;
        Integer dStock = jdbc.queryForObject(
                "SELECT COALESCE(SUM(stock), 0) FROM tb_voucher_stock_bucket WHERE voucher_id=?",
                Integer.class, voucherId);
        boolean inSet = Boolean.TRUE.equals(redis.opsForSet().isMember("seckill:order:" + voucherId, Long.toString(userId)));
        boolean pending = Boolean.TRUE.equals(redis.opsForHash().hasKey(
                PendingOrderTracker.pendingKey(voucherId), PendingOrderTracker.member(orderId, userId)));
        Integer orders = jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND id=? AND status IN (0,1,2)",
                Integer.class, voucherId, orderId);
        return new LedgerSnapshot(rStock, dStock != null ? dStock : -1, inSet, pending, orders != null ? orders : 0);
    }

    private RabbitTemplate.ConfirmCallback liveBusinessConfirmCallback() {
        RabbitTemplate.ConfirmCallback cb =
                (RabbitTemplate.ConfirmCallback) ReflectionTestUtils.getField(liveRabbitTemplate, "confirmCallback");
        Assertions.assertNotNull(cb, "生产 RabbitConfirmConfig 必须已注册 ConfirmCallback");
        return cb;
    }

    private void waitCondition(int timeoutSec, java.util.function.BooleanSupplier cond) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSec);
        while (System.nanoTime() < deadline) {
            if (cond.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(30);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private void waitAllSixQueuesClean(int seconds) {
        waitCondition(seconds, () -> {
            RabbitQueueInspector.QueueAuditSnapshot snap = rabbitQueueInspector.inspect();
            return snap.amqpVerified() && snap.managementVerified() && snap.allSixTotal() == 0;
        });
    }

    @Test
    @DisplayName("1. 真实 Broker basic.nack(ack=false, cause=null, returned=null) 迟到竞态：恢复落库后不准错补 Redis")
    void lateRealBrokerBasicNackAfterRecoveryCommitMustNotCorruptInventory() throws Exception {
        long v = BASE_VOUCHER + 1;
        long u = 91290101L;
        long orderId = 800000122900000001L;
        seedVoucher(v);
        reserveViaRealLua(v, u, orderId, 1000L);

        Assertions.assertInstanceOf(StripedPublisherConnectionFactory.class, liveRabbitTemplate.getConnectionFactory());
        RabbitTemplate.ConfirmCallback liveHandler = liveBusinessConfirmCallback();

        // 1. 通过真实 RabbitMQ 满队列 reject-publish 捕获真实协议帧 basic.nack，并暂扣其向业务回调的投递
        String queueName = "test.late.nack.queue." + System.currentTimeMillis();
        String route = "test.late.nack.rk." + System.currentTimeMillis();
        Queue q = new Queue(queueName, false, false, true, Map.of(
                "x-max-length", 1,
                "x-overflow", "reject-publish"
        ));
        DirectExchange ex = new DirectExchange(RabbitMqConfig.ORDER_EXCHANGE, true, false);
        Binding binding = BindingBuilder.bind(q).to(ex).with(route);
        rabbitAdmin.declareQueue(q);
        rabbitAdmin.declareBinding(binding);

        try {
            RabbitTemplate probeTemplate = new RabbitTemplate(liveRabbitTemplate.getConnectionFactory());
            probeTemplate.setMandatory(true);
            CompletableFuture<CapturedConfirm> held = new CompletableFuture<>();
            probeTemplate.setConfirmCallback((cd, ack, cause) -> {
                if (cd != null && cd.getId() != null && cd.getId().startsWith("SECKILL:")) {
                    held.complete(new CapturedConfirm(cd, ack, cause));
                }
            });

            CorrelationData fill = new CorrelationData("FILL_NACK_FIXTURE");
            probeTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE, route, "{\"fill\":1}", fill);
            Assertions.assertTrue(fill.getFuture().get(5, TimeUnit.SECONDS).isAck(), "占位消息必须收到 ACK");

            CorrelationData origCd = new CorrelationData("SECKILL:" + orderId + ":" + v + ":" + u);
            probeTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE, route,
                    "{\"orderId\":" + orderId + ",\"userId\":" + u + ",\"voucherId\":" + v + "}", origCd);

            CapturedConfirm signal = held.get(5, TimeUnit.SECONDS);
            // 严格断言：这是真实 Broker AMQP basic.nack（区别于 mandatory return 和客户端合成 NACK）
            Assertions.assertFalse(signal.ack(), "真实 basic.nack 的 ack 必须为 false");
            Assertions.assertNull(signal.cause(), "真实 AMQP basic.nack 的 cause 必须为 null（非客户端合成 NACK）");
            Assertions.assertNull(signal.correlationData().getReturned(), "真实 basic.nack 不应附带 basic.return");

            LedgerSnapshot beforeRecovery = snapshot(v, u, orderId);
            Assertions.assertEquals(127, beforeRecovery.redisStock());
            Assertions.assertEquals(128, beforeRecovery.dbStock());

            // 2. 在迟到回调抵达前，真实 Pending 恢复任务以同 orderId 安全重投，真实消费者完成 MySQL 落库
            SeckillPendingRecoveryTask.RecoveryStats retried = pendingRecoveryTask.recoverVoucherOnce(v, 2000L);
            Assertions.assertEquals(1, retried.republished(), "恢复任务必须重投该 pending 订单");
            waitCondition(10, () -> snapshot(v, u, orderId).activeDbOrders() == 1);

            LedgerSnapshot afterCommitBeforeLateCb = snapshot(v, u, orderId);
            Assertions.assertEquals(1, afterCommitBeforeLateCb.activeDbOrders());
            Assertions.assertEquals(127, afterCommitBeforeLateCb.dbStock());
            Assertions.assertTrue(afterCommitBeforeLateCb.pendingPresent(), "重投落库后 pending 尚待恢复任务核库清理");

            // 3. 释放迟到的真实 Broker basic.nack 给线上业务回调
            liveHandler.confirm(signal.correlationData(), signal.ack(), signal.cause());
            LedgerSnapshot afterLateCb = snapshot(v, u, orderId);
            System.out.println("RACE_REAL_BROKER_NACK before=" + beforeRecovery
                    + " committed=" + afterCommitBeforeLateCb
                    + " afterLateCallback=" + afterLateCb);

            // 4. 严格账本守恒断言（未修复版此处会暴露 Redis=128/DB=127 超卖且用户去重丢失！）
            Assertions.assertEquals(127, afterLateCb.redisStock(),
                    "迟到真实 basic.nack 不得将 Redis 库存错补为 128（DB 已落库扣至 127）");
            Assertions.assertEquals(127, afterLateCb.dbStock());
            Assertions.assertTrue(afterLateCb.userInRedisSet(), "迟到真实 basic.nack 不得误删已购用户去重记录");
            Assertions.assertTrue(afterLateCb.pendingPresent(), "迟到真实 basic.nack 不得提前破坏 pending 凭据");

            // 5. 最终由恢复任务查 MySQL 确认已落库并清理 pending，且静默对账 0 漂移
            SeckillPendingRecoveryTask.RecoveryStats cleaned = pendingRecoveryTask.recoverVoucherOnce(v, Long.MAX_VALUE);
            Assertions.assertEquals(1, cleaned.alreadyCommittedCleared());
            LedgerSnapshot finalSnap = snapshot(v, u, orderId);
            Assertions.assertEquals(127, finalSnap.redisStock());
            Assertions.assertEquals(127, finalSnap.dbStock());
            Assertions.assertTrue(finalSnap.userInRedisSet());
            Assertions.assertFalse(finalSnap.pendingPresent());
            Assertions.assertEquals(1, finalSnap.activeDbOrders());

            waitAllSixQueuesClean(10);
            SeckillReconciliationTask.ReconciliationReport report = reconciliationTask.reconcileVoucher(v, true);
            Assertions.assertTrue(report.executed() && report.consistentAfter(), "skipReason=" + report.skipReason());
            Assertions.assertEquals(0, report.redisOnlyFound());
            Assertions.assertEquals(0, report.dbOnlyFound());
            Assertions.assertFalse(report.stockCasAligned());
        } finally {
            rabbitAdmin.removeBinding(binding);
            rabbitAdmin.deleteQueue(queueName);
        }
    }

    @Test
    @DisplayName("2. 真实 Broker mandatory basic.return(312 NO_ROUTE) 后 basic.ack(ack=true) 迟到竞态：恢复落库后不准错补 Redis")
    void lateRealBrokerMandatoryReturnThenAckAfterRecoveryCommitMustNotCorruptInventory() throws Exception {
        long v = BASE_VOUCHER + 2;
        long u = 91290201L;
        long orderId = 800000122900000002L;
        seedVoucher(v);
        reserveViaRealLua(v, u, orderId, 1000L);

        RabbitTemplate.ConfirmCallback liveHandler = liveBusinessConfirmCallback();
        RabbitTemplate probeTemplate = new RabbitTemplate(liveRabbitTemplate.getConnectionFactory());
        probeTemplate.setMandatory(true);
        CompletableFuture<CapturedConfirm> held = new CompletableFuture<>();
        probeTemplate.setConfirmCallback((cd, ack, cause) -> {
            if (cd != null && cd.getId() != null && cd.getId().startsWith("SECKILL:")) {
                held.complete(new CapturedConfirm(cd, ack, cause));
            }
        });

        // 1. 向无匹配队列的路由键发送 mandatory=true 消息，捕获真实 Broker basic.return + basic.ack
        CorrelationData origCd = new CorrelationData("SECKILL:" + orderId + ":" + v + ":" + u);
        probeTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE, "test.late.unroutable." + System.currentTimeMillis(),
                "{\"orderId\":" + orderId + ",\"userId\":" + u + ",\"voucherId\":" + v + "}", origCd);

        CapturedConfirm signal = held.get(5, TimeUnit.SECONDS);
        // 严格断言：AMQP 0-9-1 mandatory 退回语义为先 basic.return(312 NO_ROUTE) 后 basic.ack(ack=true, cause=null)
        Assertions.assertTrue(signal.ack(), "mandatory basic.return 后的 broker confirm 帧为 basic.ack (ack=true)");
        Assertions.assertNull(signal.cause(), "真实 mandatory return + ack 的 cause 必须为 null");
        Assertions.assertNotNull(signal.correlationData().getReturned(), "必须收到真实 Broker basic.return");
        Assertions.assertEquals(312, signal.correlationData().getReturned().getReplyCode());
        Assertions.assertEquals("NO_ROUTE", signal.correlationData().getReturned().getReplyText());

        // 2. 真实恢复重投并落库
        SeckillPendingRecoveryTask.RecoveryStats retried = pendingRecoveryTask.recoverVoucherOnce(v, 2000L);
        Assertions.assertEquals(1, retried.republished());
        waitCondition(10, () -> snapshot(v, u, orderId).activeDbOrders() == 1);
        LedgerSnapshot committed = snapshot(v, u, orderId);

        // 3. 释放迟到的真实 mandatory return + ack 给线上业务回调
        liveHandler.confirm(signal.correlationData(), signal.ack(), signal.cause());
        LedgerSnapshot afterLateCb = snapshot(v, u, orderId);
        System.out.println("RACE_REAL_BROKER_RETURN committed=" + committed + " afterLateCallback=" + afterLateCb);

        Assertions.assertEquals(127, afterLateCb.redisStock(),
                "迟到真实 mandatory basic.return 不得将 Redis 库存错补为 128");
        Assertions.assertEquals(127, afterLateCb.dbStock());
        Assertions.assertTrue(afterLateCb.userInRedisSet(), "迟到真实 mandatory basic.return 不得误删用户去重");
        Assertions.assertTrue(afterLateCb.pendingPresent());

        SeckillPendingRecoveryTask.RecoveryStats cleaned = pendingRecoveryTask.recoverVoucherOnce(v, Long.MAX_VALUE);
        Assertions.assertEquals(1, cleaned.alreadyCommittedCleared());
        LedgerSnapshot finalSnap = snapshot(v, u, orderId);
        Assertions.assertEquals(127, finalSnap.redisStock());
        Assertions.assertEquals(127, finalSnap.dbStock());
        Assertions.assertTrue(finalSnap.userInRedisSet());
        Assertions.assertFalse(finalSnap.pendingPresent());

        waitAllSixQueuesClean(10);
        SeckillReconciliationTask.ReconciliationReport report = reconciliationTask.reconcileVoucher(v, true);
        Assertions.assertTrue(report.executed() && report.consistentAfter(), "skipReason=" + report.skipReason());
        Assertions.assertEquals(0, report.redisOnlyFound());
        Assertions.assertEquals(0, report.dbOnlyFound());
    }

    @Test
    @DisplayName("3. 客户端合成 NACK(shutdownCompleted: ack=false, cause!=null, returned=null) 明确区分于真实 Broker NACK")
    void clientSynthesizedShutdownNackIsDistinctAndPreservesPending() throws Exception {
        long v = BASE_VOUCHER + 3;
        long u = 91290301L;
        long orderId = 800000122900000003L;
        seedVoucher(v);
        reserveViaRealLua(v, u, orderId, 1000L);

        RabbitTemplate.ConfirmCallback liveHandler = liveBusinessConfirmCallback();
        StripedPublisherConnectionFactory striped = (StripedPublisherConnectionFactory) liveRabbitTemplate.getConnectionFactory();

        // 在真实 PublisherCallbackChannelImpl 上挂起一条未确认记录，随即强制 abort 底层 AMQP 通道触发真实 shutdownCompleted 合成 NACK
        CorrelationData cd = new CorrelationData("SECKILL:" + orderId + ":" + v + ":" + u);
        CompletableFuture<CapturedConfirm> synthFuture = new CompletableFuture<>();
        Connection conn = striped.createConnection();
        Channel leased = conn.createChannel(false);
        try {
            PublisherCallbackChannel pcb = (PublisherCallbackChannel) leased;
            PublisherCallbackChannel.Listener listener = new PublisherCallbackChannel.Listener() {
                @Override
                public void handleConfirm(PendingConfirm pendingConfirm, boolean ack) {
                    synthFuture.complete(new CapturedConfirm(
                            pendingConfirm.getCorrelationData(), ack, pendingConfirm.getCause()));
                }

                @Override
                public void handleReturn(com.rabbitmq.client.Return returnMessage) {}

                @Override
                public void revoke(Channel channel) {}

                @Override
                public String getUUID() {
                    return "synth-nack-probe-" + orderId;
                }

                @Override
                public boolean isConfirmListener() {
                    return true;
                }

                @Override
                public boolean isReturnListener() {
                    return false;
                }
            };
            pcb.addListener(listener);
            pcb.addPendingConfirm(listener, 999_999L, new PendingConfirm(cd, System.currentTimeMillis()));
            Channel target = ((ChannelProxy) leased).getTargetChannel();
            target.abort();
        } finally {
            leased.close();
        }

        CapturedConfirm synth = synthFuture.get(5, TimeUnit.SECONDS);
        // 严格断言：客户端合成 NACK 必带非空 cause 且无 returned，明确区别于真实 Broker basic.nack(cause==null)
        Assertions.assertFalse(synth.ack(), "客户端合成 NACK 的 ack 必须为 false");
        Assertions.assertNotNull(synth.cause(), "客户端合成 NACK 必须携带非空 shutdown cause，不得与真实 basic.nack 混淆");
        Assertions.assertFalse(synth.cause().isBlank());
        Assertions.assertNull(synth.correlationData().getReturned());
        System.out.println("SIGNAL_CLIENT_SYNTH_NACK ack=" + synth.ack() + " cause=" + synth.cause());

        // 无论在恢复前还是恢复后送达，都必须保留 pending 且不误改库存
        liveHandler.confirm(synth.correlationData(), synth.ack(), synth.cause());
        LedgerSnapshot afterEarlySynth = snapshot(v, u, orderId);
        Assertions.assertEquals(127, afterEarlySynth.redisStock());
        Assertions.assertTrue(afterEarlySynth.userInRedisSet());
        Assertions.assertTrue(afterEarlySynth.pendingPresent());

        SeckillPendingRecoveryTask.RecoveryStats retried = pendingRecoveryTask.recoverVoucherOnce(v, 2000L);
        Assertions.assertEquals(1, retried.republished());
        waitCondition(10, () -> snapshot(v, u, orderId).activeDbOrders() == 1);

        liveHandler.confirm(synth.correlationData(), synth.ack(), synth.cause());
        SeckillPendingRecoveryTask.RecoveryStats cleaned = pendingRecoveryTask.recoverVoucherOnce(v, Long.MAX_VALUE);
        Assertions.assertEquals(1, cleaned.alreadyCommittedCleared());

        LedgerSnapshot fin = snapshot(v, u, orderId);
        Assertions.assertEquals(127, fin.redisStock());
        Assertions.assertEquals(127, fin.dbStock());
        Assertions.assertTrue(fin.userInRedisSet());
        Assertions.assertFalse(fin.pendingPresent());
    }

    @Test
    @DisplayName("4. 同步发送异常竞态（发包后连接重置 / 恢复并发落库）：不得直接回滚 Redis，返回待确认并由 Pending 恢复收敛")
    void synchronousSendExceptionAfterBrokerAcceptedMustNotRollbackRedis() {
        long v = BASE_VOUCHER + 4;
        long u = 91290401L;
        seedVoucher(v);

        AtomicBoolean injected = new AtomicBoolean(false);
        RabbitTemplate failingAfterSend = new RabbitTemplate(liveRabbitTemplate.getConnectionFactory()) {
            @Override
            public void convertAndSend(String exchange, String routingKey, Object object,
                                       MessagePostProcessor messagePostProcessor, CorrelationData correlationData) {
                // 模拟真实半写/响应丢失场景：消息已经发出并进入 Broker，随后本地同步抛出 IO 异常！
                liveRabbitTemplate.convertAndSend(exchange, routingKey, object, messagePostProcessor, correlationData);
                injected.set(true);
                // 等待消费者真把这笔单落库，或直接抛异常制造并发竞态
                waitCondition(10, () -> {
                    Integer c = jdbc.queryForObject(
                            "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND user_id=? AND status=0",
                            Integer.class, v, u);
                    return c != null && c == 1;
                });
                throw new AmqpIOException(new IOException("simulated TCP reset after broker accepted publish"));
            }
        };

        VoucherOrderServiceImpl svc = new VoucherOrderServiceImpl(
                redis, failingAfterSend, voucherOrderMapper, voucherMapper,
                rateLimiter, stockBucketService, voucherMetrics, localMessageService
        );

        String resp = svc.seckillByRedis(v, u);
        Assertions.assertTrue(injected.get());
        Assertions.assertEquals("系统繁忙，抢券结果待确认，请稍后查询", resp);

        Long orderId = jdbc.queryForObject(
                "SELECT id FROM tb_voucher_order WHERE voucher_id=? AND user_id=? AND status=0",
                Long.class, v, u);
        Assertions.assertNotNull(orderId, "半写场景下真实订单已落库");

        LedgerSnapshot afterSyncEx = snapshot(v, u, orderId);
        System.out.println("RACE_SYNC_SEND_EXCEPTION afterSyncEx=" + afterSyncEx);
        // 未修复版此处会直接执行 seckill_rollback.lua -> Redis=128 vs DB=127 超卖 + 删去重！
        Assertions.assertEquals(127, afterSyncEx.redisStock(),
                "同步发送异常绝不可直接回滚 Redis 库存（消息可能已入队或被恢复重投落库）");
        Assertions.assertEquals(127, afterSyncEx.dbStock());
        Assertions.assertTrue(afterSyncEx.userInRedisSet(), "同步发送异常绝不可误删用户去重集合");

        // 随后恢复任务清理 pending，账本完全一致
        pendingOrderTracker.flushNow();
        pendingRecoveryTask.recoverVoucherOnce(v, Long.MAX_VALUE);
        LedgerSnapshot fin = snapshot(v, u, orderId);
        Assertions.assertEquals(127, fin.redisStock());
        Assertions.assertEquals(127, fin.dbStock());
        Assertions.assertTrue(fin.userInRedisSet());
        Assertions.assertFalse(fin.pendingPresent());

        // 同用户再次请求必须被一人一单拦住，零重复订单、零超卖
        String dupResp = svc.seckillByRedis(v, u);
        Assertions.assertEquals("每人限领一张，请勿重复抢购", dupResp);
    }

    @Test
    @DisplayName("5. 无直接回滚后，真实失败未入队场景仍能正确收敛：临时失败恢复成单、永久失败墓碑退库零泄漏")
    void realFailureWithoutDirectRollbackStillConvergesOnBothTransientAndPermanentPaths() throws Exception {
        // 5A: 同步发送真正未离开本机（临时故障）-> 保留 pending -> 恢复重投 -> 零丢单落库
        long vA = BASE_VOUCHER + 5;
        long uA = 91290501L;
        seedVoucher(vA);

        RabbitTemplate failingBeforeSend = new RabbitTemplate(liveRabbitTemplate.getConnectionFactory()) {
            @Override
            public void convertAndSend(String exchange, String routingKey, Object object,
                                       MessagePostProcessor messagePostProcessor, CorrelationData correlationData) {
                throw new AmqpIOException(new IOException("simulated transient broker unavailable before wire write"));
            }
        };
        VoucherOrderServiceImpl svcA = new VoucherOrderServiceImpl(
                redis, failingBeforeSend, voucherOrderMapper, voucherMapper,
                rateLimiter, stockBucketService, voucherMetrics, localMessageService
        );
        String respA = svcA.seckillByRedis(vA, uA);
        Assertions.assertEquals("系统繁忙，抢券结果待确认，请稍后查询", respA);
        Assertions.assertEquals("127", redis.opsForValue().get("seckill:stock:" + vA));
        Assertions.assertEquals(1L, redis.opsForHash().size(PendingOrderTracker.pendingKey(vA)));

        SeckillPendingRecoveryTask.RecoveryStats rA1 = pendingRecoveryTask.recoverVoucherOnce(vA, Long.MAX_VALUE);
        Assertions.assertEquals(1, rA1.republished());
        waitCondition(10, () -> {
            Integer c = jdbc.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status=0", Integer.class, vA);
            return c != null && c == 1;
        });
        SeckillPendingRecoveryTask.RecoveryStats rA2 = pendingRecoveryTask.recoverVoucherOnce(vA, Long.MAX_VALUE);
        Assertions.assertEquals(1, rA2.alreadyCommittedCleared());
        Assertions.assertEquals(0L, redis.opsForHash().size(PendingOrderTracker.pendingKey(vA)));
        Assertions.assertEquals("127", redis.opsForValue().get("seckill:stock:" + vA));
        Assertions.assertEquals(127, jdbc.queryForObject("SELECT SUM(stock) FROM tb_voucher_stock_bucket WHERE voucher_id=?", Integer.class, vA));

        // 5B: 永久不可恢复（真实 mandatory return 后达到最大重试且 MQ 全 6 队列空）-> MySQL status=4 墓碑 + 安全退库
        long vB = BASE_VOUCHER + 6;
        long uB = 91290601L;
        long orderIdB = 800000122900000006L;
        seedVoucher(vB);
        reserveViaRealLua(vB, uB, orderIdB, 1000L);

        CorrelationData cdB = new CorrelationData("SECKILL:" + orderIdB + ":" + vB + ":" + uB);
        liveRabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE, "test.perm.unroutable." + System.currentTimeMillis(),
                "{\"orderId\":" + orderIdB + ",\"userId\":" + uB + ",\"voucherId\":" + vB + "}", cdB);
        CorrelationData.Confirm confirmB = cdB.getFuture().get(5, TimeUnit.SECONDS);
        Assertions.assertTrue(confirmB.isAck());
        Assertions.assertNotNull(cdB.getReturned());
        // 等待回调线程执行完毕，确认未提前回滚
        Thread.sleep(300);
        Assertions.assertEquals("127", redis.opsForValue().get("seckill:stock:" + vB));
        Assertions.assertEquals(1L, redis.opsForHash().size(PendingOrderTracker.pendingKey(vB)));

        // 模拟已耗尽重试次数且全 6 队列清空 -> 恢复任务写入 status=4 墓碑并原子回滚 Redis
        redis.opsForHash().put(PendingOrderTracker.pendingRetryKey(vB), PendingOrderTracker.member(orderIdB, uB), "5");
        waitAllSixQueuesClean(10);
        SeckillPendingRecoveryTask.RecoveryStats rB = pendingRecoveryTask.recoverVoucherOnce(vB, 2000L);
        Assertions.assertEquals(1, rB.compensated());
        Assertions.assertEquals(0L, redis.opsForHash().size(PendingOrderTracker.pendingKey(vB)));
        Assertions.assertEquals("128", redis.opsForValue().get("seckill:stock:" + vB));
        Assertions.assertEquals(Boolean.FALSE, redis.opsForSet().isMember("seckill:order:" + vB, Long.toString(uB)));
        Assertions.assertEquals(SeckillPendingRecoveryTask.STATUS_COMPENSATED_CANCELLED,
                jdbc.queryForObject("SELECT status FROM tb_voucher_order WHERE id=?", Integer.class, orderIdB));
    }

    @Test
    @DisplayName("6. [墓碑复购语义] 永久发布失败写 status=4 墓碑并退库后，服务恢复同用户再次抢券必须落出真实有效订单（绝不可返回成功却无有效订单）")
    void tombstoneAfterPermanentFailureMustAllowSameUserRepurchaseAfterRecovery() throws Exception {
        long v = BASE_VOUCHER + 7;
        long u = 91290701L;
        long firstOrderId = 800000122900000007L;
        seedVoucher(v);
        reserveViaRealLua(v, u, firstOrderId, 1000L);

        // 1. 首次永久发布失败（真实 mandatory basic.return NO_ROUTE + 耗尽重试）-> 写入 status=4 墓碑并退库
        CorrelationData cd1 = new CorrelationData("SECKILL:" + firstOrderId + ":" + v + ":" + u);
        liveRabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE, "test.tomb.perm1." + System.currentTimeMillis(),
                "{\"orderId\":" + firstOrderId + ",\"userId\":" + u + ",\"voucherId\":" + v + "}", cd1);
        CorrelationData.Confirm c1 = cd1.getFuture().get(5, TimeUnit.SECONDS);
        Assertions.assertTrue(c1.isAck() && cd1.getReturned() != null);

        redis.opsForHash().put(PendingOrderTracker.pendingRetryKey(v), PendingOrderTracker.member(firstOrderId, u), "5");
        waitAllSixQueuesClean(10);
        SeckillPendingRecoveryTask.RecoveryStats comp1 = pendingRecoveryTask.recoverVoucherOnce(v, 2000L);
        Assertions.assertEquals(1, comp1.compensated());
        Assertions.assertEquals("128", redis.opsForValue().get("seckill:stock:" + v));
        Assertions.assertEquals(Boolean.FALSE, redis.opsForSet().isMember("seckill:order:" + v, Long.toString(u)));
        Assertions.assertEquals(SeckillPendingRecoveryTask.STATUS_COMPENSATED_CANCELLED,
                jdbc.queryForObject("SELECT status FROM tb_voucher_order WHERE id=?", Integer.class, firstOrderId));

        // 2. 服务恢复后，同一用户再次走真实业务路径抢券 -> 返回 HTTP 成功订单号 O2
        VoucherOrderServiceImpl liveSvc = new VoucherOrderServiceImpl(
                redis, liveRabbitTemplate, voucherOrderMapper, voucherMapper,
                rateLimiter, stockBucketService, voucherMetrics, localMessageService
        );
        String resp2 = liveSvc.seckillByRedis(v, u);
        Assertions.assertTrue(resp2.startsWith("抢券成功，订单号："), "恢复后同用户再次抢券应受理成功: " + resp2);
        long secondOrderId = Long.parseLong(resp2.substring("抢券成功，订单号：".length()));
        Assertions.assertNotEquals(firstOrderId, secondOrderId);

        // 等待消费者完成落库、队列排空与 pending 清理
        waitCondition(10, () -> Integer.valueOf(1).equals(jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND id=? AND status=0",
                Integer.class, v, secondOrderId)));
        waitAllSixQueuesClean(10);
        waitCondition(5, () -> {
            pendingOrderTracker.flushNow();
            Long hl = redis.opsForHash().size(PendingOrderTracker.pendingKey(v));
            return hl == null || hl == 0L;
        });

        Integer activeOrders = jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND user_id=? AND status IN (0,1,2)",
                Integer.class, v, u);
        Integer secondOrderStatus = jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE id=? AND status=0",
                Integer.class, secondOrderId);
        Integer dbStock = jdbc.queryForObject(
                "SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket WHERE voucher_id=?",
                Integer.class, v);
        String redisStock = redis.opsForValue().get("seckill:stock:" + v);
        boolean inRedisSet = Boolean.TRUE.equals(redis.opsForSet().isMember("seckill:order:" + v, Long.toString(u)));

        System.out.println("TOMBSTONE_REPURCHASE_OK firstOid=" + firstOrderId + " secondOid=" + secondOrderId
                + " activeOrders=" + activeOrders + " secondOrderStatus=" + secondOrderStatus
                + " dbStock=" + dbStock + " redisStock=" + redisStock + " inRedisSet=" + inRedisSet);

        // 严格断言：不能返回成功却无有效订单！
        Assertions.assertEquals(1, activeOrders, "服务恢复后同用户再次抢券成功，MySQL 必须存在 1 笔有效订单");
        Assertions.assertEquals(1, secondOrderStatus, "返回的 secondOrderId 必须实际落库且为 status=0");
        Assertions.assertEquals(127, dbStock, "DB 分桶库存必须扣减为 127");
        Assertions.assertEquals("127", redisStock, "Redis 库存必须与 DB 一致为 127");
        Assertions.assertTrue(inRedisSet, "Redis 用户集合必须保留该用户");

        // 3. 迟到僵尸 O1 消息即使在 O2 落库后再到达，也必须仍被 PRIMARY(firstOrderId) 墓碑拦截，零扣库零二次补库
        liveRabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE, RabbitMqConfig.ORDER_CREATE_ROUTING_KEY,
                "{\"orderId\":" + firstOrderId + ",\"userId\":" + u + ",\"voucherId\":" + v + "}");
        Thread.sleep(500);
        waitAllSixQueuesClean(10);
        Assertions.assertEquals(1, jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status IN (0,1,2)", Integer.class, v));
        Assertions.assertEquals(127, jdbc.queryForObject(
                "SELECT SUM(stock) FROM tb_voucher_stock_bucket WHERE voucher_id=?", Integer.class, v));
        Assertions.assertEquals("127", redis.opsForValue().get("seckill:stock:" + v));

        // 4. 一人一单仍严格生效：第 3 次下单被拒 + 静默对账零漂移
        Assertions.assertEquals("每人限领一张，请勿重复抢购", liveSvc.seckillByRedis(v, u));
        SeckillReconciliationTask.ReconciliationReport report = reconciliationTask.reconcileVoucher(v, true);
        Assertions.assertTrue(report.executed() && report.consistentAfter(), "skipReason=" + report.skipReason());
        Assertions.assertEquals(0, report.redisOnlyFound());
        Assertions.assertEquals(0, report.dbOnlyFound());
        Assertions.assertFalse(report.stockCasAligned());
    }

    @Test
    @DisplayName("7. [二次失败墓碑] 首次永久失败写墓碑后，同用户二次发布继续失败耗尽重试，绝不可误判为并发已成单而泄漏库存")
    void secondPermanentFailureForSameUserMustTombstoneAndCompensateWithoutLeakingStock() throws Exception {
        long v = BASE_VOUCHER + 8;
        long u = 91290801L;
        long firstOrderId = 800000122900000008L;
        long secondOrderId = 800000122900000018L;
        seedVoucher(v);

        // 1. 首次永久失败 -> 写入 O1 status=4 墓碑并退库
        reserveViaRealLua(v, u, firstOrderId, 1000L);
        redis.opsForHash().put(PendingOrderTracker.pendingRetryKey(v), PendingOrderTracker.member(firstOrderId, u), "5");
        waitAllSixQueuesClean(10);
        SeckillPendingRecoveryTask.RecoveryStats comp1 = pendingRecoveryTask.recoverVoucherOnce(v, 2000L);
        Assertions.assertEquals(1, comp1.compensated());
        Assertions.assertEquals("128", redis.opsForValue().get("seckill:stock:" + v));
        Assertions.assertEquals(Boolean.FALSE, redis.opsForSet().isMember("seckill:order:" + v, Long.toString(u)));

        // 2. 同用户再次预扣 O2，并再次遭遇永久发布失败（耗尽最大重试且全 6 队列空）
        reserveViaRealLua(v, u, secondOrderId, 1500L);
        redis.opsForHash().put(PendingOrderTracker.pendingRetryKey(v), PendingOrderTracker.member(secondOrderId, u), "5");
        waitAllSixQueuesClean(10);

        SeckillPendingRecoveryTask.RecoveryStats comp2 = pendingRecoveryTask.recoverVoucherOnce(v, 2000L);
        Integer activeOrders = jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status IN (0,1,2)", Integer.class, v);
        Integer tombstones = jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status=4", Integer.class, v);
        Integer dbStock = jdbc.queryForObject(
                "SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket WHERE voucher_id=?", Integer.class, v);
        String redisStock = redis.opsForValue().get("seckill:stock:" + v);
        boolean inRedisSet = Boolean.TRUE.equals(redis.opsForSet().isMember("seckill:order:" + v, Long.toString(u)));
        Long pendingSize = redis.opsForHash().size(PendingOrderTracker.pendingKey(v));

        System.out.println("TOMBSTONE_SECOND_FAIL comp2=" + comp2 + " activeOrders=" + activeOrders
                + " tombstones=" + tombstones + " dbStock=" + dbStock + " redisStock=" + redisStock
                + " inRedisSet=" + inRedisSet + " pending=" + pendingSize);

        // 未修复版此处会因 uk_user_voucher 撞上 O1 墓碑而返回 alreadyCommittedCleared=1, compensated=0, redisStock=127 泄漏库存！
        Assertions.assertEquals(1, comp2.compensated(), "二次永久失败必须真实写入 O2 墓碑并补偿 Redis，不得误判为已成单");
        Assertions.assertEquals(0, comp2.alreadyCommittedCleared(), "库中并无有效订单，绝不可记为 alreadyCommittedCleared");
        Assertions.assertEquals(0, activeOrders);
        Assertions.assertEquals(2, tombstones, "O1 与 O2 两个作废订单均应保留 status=4 墓碑以拦截各自僵尸消息");
        Assertions.assertEquals(128, dbStock);
        Assertions.assertEquals("128", redisStock, "Redis 库存必须完整退回 128，零泄漏");
        Assertions.assertFalse(inRedisSet, "Redis 用户集合必须移除该用户，允许服务恢复后再抢");
        Assertions.assertEquals(0L, pendingSize);

        // 3. 静默对账 0 漂移，且第 3 次服务恢复后仍可正常抢券成单
        SeckillReconciliationTask.ReconciliationReport report1 = reconciliationTask.reconcileVoucher(v, true);
        Assertions.assertTrue(report1.executed() && report1.consistentAfter(), "skipReason=" + report1.skipReason());
        Assertions.assertEquals(0, report1.redisOnlyFound());
        Assertions.assertEquals(0, report1.dbOnlyFound());

        VoucherOrderServiceImpl liveSvc = new VoucherOrderServiceImpl(
                redis, liveRabbitTemplate, voucherOrderMapper, voucherMapper,
                rateLimiter, stockBucketService, voucherMetrics, localMessageService
        );
        String resp3 = liveSvc.seckillByRedis(v, u);
        Assertions.assertTrue(resp3.startsWith("抢券成功，订单号："), "两次失败退库后第 3 次恢复抢券应成功: " + resp3);
        waitCondition(10, () -> Integer.valueOf(1).equals(jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status=0", Integer.class, v)));
        waitAllSixQueuesClean(10);
        waitCondition(5, () -> {
            pendingOrderTracker.flushNow();
            Long hl = redis.opsForHash().size(PendingOrderTracker.pendingKey(v));
            return hl == null || hl == 0L;
        });
        Assertions.assertEquals("127", redis.opsForValue().get("seckill:stock:" + v));
        Assertions.assertEquals(127, jdbc.queryForObject(
                "SELECT SUM(stock) FROM tb_voucher_stock_bucket WHERE voucher_id=?", Integer.class, v));
    }

    @Test
    @DisplayName("8. [退库幂等防重放] 迟到 ACK 先删 pending 仍能首退不漏库，且同 O1 重复重放绝不误退同用户新单 O2")
    void rollbackIdempotencyGuardProtectsNewOrderEvenOnDuplicateReplayAndLateAckHdel() {
        long v = BASE_VOUCHER + 9;
        long u = 91290901L;
        long firstOrderId = 800000122900000009L;
        seedVoucher(v);
        reserveViaRealLua(v, u, firstOrderId, 1000L);

        DefaultRedisScript<Long> rollbackScript = LuaScripts.loadLong("lua/seckill_rollback.lua");
        List<String> keysO1 = List.of(
                "seckill:stock:" + v,
                "seckill:order:" + v,
                PendingOrderTracker.pendingKey(v),
                PendingOrderTracker.reconcileFenceKey(v),
                PendingOrderTracker.rollbackGuardKey(firstOrderId)
        );
        String memberO1 = PendingOrderTracker.member(firstOrderId, u);

        // 8A: 模拟迟到 ACK 的 PendingOrderTracker 已提前 HDEL 删除 pending 中的 O1:U，
        // 首次执行 O1 回滚脚本（不依赖 HDEL==1）仍必须正确退库并置位 seckill:rollback:O1！
        redis.opsForHash().delete(PendingOrderTracker.pendingKey(v), memberO1);
        Long rb1 = redis.execute(rollbackScript, keysO1, Long.toString(u), memberO1, "604800");
        Assertions.assertEquals(1L, rb1, "迟到 ACK 先删 pending 后首次回滚 O1 仍必须执行退库，防止库存泄漏");
        Assertions.assertEquals("128", redis.opsForValue().get("seckill:stock:" + v));
        Assertions.assertEquals(Boolean.FALSE, redis.opsForSet().isMember("seckill:order:" + v, Long.toString(u)));

        // 8B: 用户立即用新订单 O2 再次抢券并落库成功
        VoucherOrderServiceImpl liveSvc = new VoucherOrderServiceImpl(
                redis, liveRabbitTemplate, voucherOrderMapper, voucherMapper,
                rateLimiter, stockBucketService, voucherMetrics, localMessageService
        );
        String resp2 = liveSvc.seckillByRedis(v, u);
        Assertions.assertTrue(resp2.startsWith("抢券成功，订单号："), resp2);
        long secondOrderId = Long.parseLong(resp2.substring("抢券成功，订单号：".length()));
        waitCondition(10, () -> Integer.valueOf(1).equals(jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND id=? AND status=0",
                Integer.class, v, secondOrderId)));
        waitAllSixQueuesClean(10);
        waitCondition(5, () -> {
            pendingOrderTracker.flushNow();
            Long hl = redis.opsForHash().size(PendingOrderTracker.pendingKey(v));
            return hl == null || hl == 0L;
        });

        // 8C: 模拟 HSCAN 重复字段或锁过期后的过期恢复线程重放旧 O1 的回滚脚本 -> 必须被 seckill:rollback:O1 拦住返回 3，
        // 绝不得误删用户去重或把 O2 的库存 127 错补成 128！
        Long rbReplay = redis.execute(rollbackScript, keysO1, Long.toString(u), memberO1, "604800");
        System.out.println("ROLLBACK_GUARD_REPLAY rb1=" + rb1 + " rbReplay=" + rbReplay
                + " redisStock=" + redis.opsForValue().get("seckill:stock:" + v)
                + " inRedisSet=" + redis.opsForSet().isMember("seckill:order:" + v, Long.toString(u)));
        Assertions.assertEquals(3L, rbReplay, "同一 orderId 重复回滚必须命中幂等保护返回 3");
        Assertions.assertEquals("127", redis.opsForValue().get("seckill:stock:" + v), "重放 O1 回滚绝不得误退 O2 库存");
        Assertions.assertEquals(Boolean.TRUE, redis.opsForSet().isMember("seckill:order:" + v, Long.toString(u)),
                "重放 O1 回滚绝不得误删 O2 用户去重集合");
        Assertions.assertEquals(127, jdbc.queryForObject(
                "SELECT SUM(stock) FROM tb_voucher_stock_bucket WHERE voucher_id=?", Integer.class, v));

        SeckillReconciliationTask.ReconciliationReport report = reconciliationTask.reconcileVoucher(v, true);
        Assertions.assertTrue(report.executed() && report.consistentAfter(), "skipReason=" + report.skipReason());
        Assertions.assertEquals(0, report.redisOnlyFound());
        Assertions.assertEquals(0, report.dbOnlyFound());
    }

    @Test
    @DisplayName("9. [分片持久化队列] 全部 4 分片纳入 fail-closed 队列巡检：非 0 分片在途消息阻止提前补偿与对账，恢复消费后正常落库收敛")
    void shardedOrderQueuesAreAuditedFailClosedAndConsumedEndToEnd() throws Exception {
        long v = BASE_VOUCHER + 10;
        long u = 91291001L;
        long orderId = 800000122900000010L;
        seedVoucher(v);
        reserveViaRealLua(v, u, orderId, 1000L);

        RabbitQueueInspector.QueueAuditSnapshot baselineSnap = rabbitQueueInspector.inspect();
        Assertions.assertTrue(baselineSnap.amqpVerified() && baselineSnap.managementVerified());
        for (String shardQ : RabbitMqConfig.allOrderCreateQueueNames(4)) {
            Assertions.assertTrue(baselineSnap.perQueue().containsKey(shardQ),
                    "RabbitQueueInspector 必须覆盖全部分片队列: " + shardQ);
        }

        // 暂停消费者，将真实订单路由至非 0 分片 order.create.queue.2，并模拟 pending 已达重试上限
        String shard2Queue = RabbitMqConfig.orderCreateQueueName(2);
        String shard2Rk = RabbitMqConfig.orderCreateRoutingKeyForShard(2);
        redis.opsForHash().put(PendingOrderTracker.pendingRetryKey(v), PendingOrderTracker.member(orderId, u), "5");

        listenerEndpointRegistry.stop();
        try {
            CorrelationData cd = new CorrelationData("SHARD2_TEST:" + orderId);
            String payload = "{\"orderId\":" + orderId + ",\"userId\":" + u + ",\"voucherId\":" + v + "}";
            liveRabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE, shard2Rk, payload, cd);
            CorrelationData.Confirm confirm = cd.getFuture().get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(confirm.isAck() && cd.getReturned() == null, "分片 2 队列必须已声明绑定并确认入队");

            waitCondition(5, () -> {
                RabbitQueueInspector.QueueAuditSnapshot s = rabbitQueueInspector.inspect();
                RabbitQueueInspector.QueueCounts c = s.perQueue().get(shard2Queue);
                return c != null && c.ready() >= 1 && s.orderPipelineTotal() >= 1;
            });

            // fail-closed 1: 恢复任务不得提前把在途订单写墓碑退库
            SeckillPendingRecoveryTask.RecoveryStats deferred = pendingRecoveryTask.recoverVoucherOnce(v, 2000L);
            Assertions.assertEquals(0, deferred.compensated(), "非 0 分片有在途消息时严禁提前补偿退库");
            Assertions.assertEquals(1, deferred.deferred(), "非 0 分片有在途消息时必须延迟补偿");

            // fail-closed 2: 即使 pending 已空，只要非 0 分片有在途消息，对账任务也必须按 mq_backlog_non_empty 拦截执行
            String member = PendingOrderTracker.member(orderId, u);
            redis.opsForHash().delete(PendingOrderTracker.pendingKey(v), member);
            try {
                SeckillReconciliationTask.ReconciliationReport blocked = reconciliationTask.reconcileVoucher(v, true);
                Assertions.assertFalse(blocked.executed(), "非 0 分片有在途消息时对账必须跳过");
                Assertions.assertTrue(blocked.skipReason().contains("mq_backlog_non_empty"), blocked.skipReason());
            } finally {
                redis.opsForHash().put(PendingOrderTracker.pendingKey(v), member, "1000");
            }
        } finally {
            listenerEndpointRegistry.start();
        }

        // 恢复消费后，分片 2 的真实订单应正常落库并全量收敛
        waitCondition(10, () -> snapshot(v, u, orderId).activeDbOrders() == 1);
        waitAllSixQueuesClean(10);
        SeckillPendingRecoveryTask.RecoveryStats cleared = pendingRecoveryTask.recoverVoucherOnce(v, Long.MAX_VALUE);
        Assertions.assertEquals(1, cleared.alreadyCommittedCleared());

        LedgerSnapshot fin = snapshot(v, u, orderId);
        Assertions.assertEquals(1, fin.activeDbOrders());
        Assertions.assertEquals(127, fin.dbStock());
        Assertions.assertEquals(127, fin.redisStock());
        Assertions.assertTrue(fin.userInRedisSet());
        Assertions.assertFalse(fin.pendingPresent());

        SeckillReconciliationTask.ReconciliationReport report = reconciliationTask.reconcileVoucher(v, true);
        Assertions.assertTrue(report.executed() && report.consistentAfter(), "skipReason=" + report.skipReason());
        Assertions.assertEquals(0, report.redisOnlyFound());
        Assertions.assertEquals(0, report.dbOnlyFound());
    }

    @Test
    @DisplayName("10. [巡检缺项 fail-closed] 真实缺失队列(AMQP null/Mgmt 缺项)与 HTTP 200 缺计数字段均必须拒绝恢复补偿与静默对账")
    void missingTrackedQueueOrCounterFieldMustBlockCompensationAndReconciliation() {
        long v = BASE_VOUCHER + 11;
        long u = 91291101L;
        long orderId = 800000122900000011L;
        seedVoucher(v);
        reserveViaRealLua(v, u, orderId, 1000L);
        String member = PendingOrderTracker.member(orderId, u);
        redis.opsForHash().put(PendingOrderTracker.pendingRetryKey(v), member, "5");
        waitAllSixQueuesClean(10);

        // 10A: 真实 RabbitMQ 缺少追踪队列（将 inspector 追踪分片数临时扩为 5，order.create.queue.4 在真实 Broker 不存在：
        //      真实 AMQP getQueueInfo=null 且真实 Management HTTP 200 响应缺少该队列）
        Object origShards = ReflectionTestUtils.getField(rabbitQueueInspector, "orderQueueShards");
        ReflectionTestUtils.setField(rabbitQueueInspector, "orderQueueShards", 5);
        try {
            RabbitQueueInspector.QueueAuditSnapshot snapMissing = rabbitQueueInspector.inspect();
            Assertions.assertFalse(snapMissing.amqpVerified(), "真实缺失队列必须使 amqpVerified=false");
            Assertions.assertFalse(snapMissing.managementVerified(), "真实 HTTP 200 缺队列必须使 managementVerified=false");
            Assertions.assertEquals("amqp_queue_missing:order.create.queue.4", snapMissing.errorReason());

            // 拒绝提前补偿退库
            SeckillPendingRecoveryTask.RecoveryStats recA = pendingRecoveryTask.recoverVoucherOnce(v, 2000L);
            Assertions.assertEquals(0, recA.compensated(), "缺队列时严禁写入墓碑并补偿退库");
            Assertions.assertEquals(1, recA.deferred());
            Assertions.assertEquals("127", redis.opsForValue().get("seckill:stock:" + v));

            // 即使 pending 为空也必须拒绝静默对账
            redis.opsForHash().delete(PendingOrderTracker.pendingKey(v), member);
            try {
                SeckillReconciliationTask.ReconciliationReport repA = reconciliationTask.reconcileVoucher(v, true);
                Assertions.assertFalse(repA.executed(), "缺队列时必须拒绝静默对账");
                Assertions.assertTrue(repA.skipReason().contains("mq_amqp_unverifiable"), repA.skipReason());
            } finally {
                redis.opsForHash().put(PendingOrderTracker.pendingKey(v), member, "1000");
            }
        } finally {
            ReflectionTestUtils.setField(rabbitQueueInspector, "orderQueueShards", origShards);
        }

        // 10B: AMQP 全部正常，但 Management HTTP 200 缺少 messages_unacknowledged 计数字段 -> 同样拒绝补偿与对账
        Object origFetcher = ReflectionTestUtils.getField(rabbitQueueInspector, "managementFetcher");
        try {
            String incompleteJson = "["
                    + "{\"name\":\"order.create.queue\",\"messages_ready\":0,\"messages_unacknowledged\":0},"
                    + "{\"name\":\"order.create.queue.1\",\"messages_ready\":0,\"messages_unacknowledged\":0},"
                    + "{\"name\":\"order.create.queue.2\",\"messages_ready\":0},"
                    + "{\"name\":\"order.create.queue.3\",\"messages_ready\":0,\"messages_unacknowledged\":0},"
                    + "{\"name\":\"order.retry.5s.queue\",\"messages_ready\":0,\"messages_unacknowledged\":0},"
                    + "{\"name\":\"order.retry.30s.queue\",\"messages_ready\":0,\"messages_unacknowledged\":0},"
                    + "{\"name\":\"order.dlq.queue\",\"messages_ready\":0,\"messages_unacknowledged\":0},"
                    + "{\"name\":\"order.delay.queue\",\"messages_ready\":0,\"messages_unacknowledged\":0},"
                    + "{\"name\":\"order.timeout.dlq\",\"messages_ready\":0,\"messages_unacknowledged\":0}"
                    + "]";
            Object stubFetcher = java.lang.reflect.Proxy.newProxyInstance(
                    RabbitQueueInspector.class.getClassLoader(),
                    new Class<?>[]{Class.forName("com.engine.voucher.service.RabbitQueueInspector$ManagementQueuesFetcher")},
                    (proxy, method, args) -> {
                        var ctor = Class.forName("com.engine.voucher.service.RabbitQueueInspector$ManagementHttpResult")
                                .getDeclaredConstructor(int.class, String.class);
                        ctor.setAccessible(true);
                        return ctor.newInstance(200, incompleteJson);
                    }
            );
            ReflectionTestUtils.setField(rabbitQueueInspector, "managementFetcher", stubFetcher);

            RabbitQueueInspector.QueueAuditSnapshot snapField = rabbitQueueInspector.inspect();
            Assertions.assertTrue(snapField.amqpVerified());
            Assertions.assertFalse(snapField.managementVerified(), "HTTP 200 缺计数字段必须使 managementVerified=false");
            Assertions.assertEquals("mgmt_fields_missing:order.create.queue.2", snapField.errorReason());

            SeckillPendingRecoveryTask.RecoveryStats recB = pendingRecoveryTask.recoverVoucherOnce(v, 2000L);
            Assertions.assertEquals(0, recB.compensated(), "缺计数字段时严禁补偿退库");
            Assertions.assertEquals(1, recB.deferred());

            redis.opsForHash().delete(PendingOrderTracker.pendingKey(v), member);
            try {
                SeckillReconciliationTask.ReconciliationReport repB = reconciliationTask.reconcileVoucher(v, true);
                Assertions.assertFalse(repB.executed(), "缺计数字段时必须拒绝静默对账");
                Assertions.assertTrue(repB.skipReason().contains("mq_unacked_unverifiable"), repB.skipReason());
            } finally {
                redis.opsForHash().put(PendingOrderTracker.pendingKey(v), member, "1000");
            }
        } catch (ReflectiveOperationException e) {
            Assertions.fail("构造测试 stub 失败", e);
        } finally {
            ReflectionTestUtils.setField(rabbitQueueInspector, "managementFetcher", origFetcher);
        }
    }
}
