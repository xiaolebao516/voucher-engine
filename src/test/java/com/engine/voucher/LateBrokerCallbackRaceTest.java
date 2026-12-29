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
            BASE_VOUCHER + 6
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
        long deadline = System.currentTimeMillis() + timeoutSec * 1000L;
        while (System.currentTimeMillis() < deadline) {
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
}
