package com.engine.voucher;

import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.service.PendingOrderTracker;
import com.engine.voucher.service.RabbitQueueInspector;
import com.engine.voucher.service.VoucherOrderService;
import com.engine.voucher.task.SeckillPendingRecoveryTask;
import com.engine.voucher.task.SeckillReconciliationTask;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.Arrays;
import java.util.List;
import java.util.Set;

/**
 * 初始下单链路三道闭环防线 + 补偿/对账防竞态集成测试（真实 MySQL 8.0 + Redis 7 + RabbitMQ 3.13）：
 * 1-6. 基础闭环：持久化 pending、崩溃自动重投、断连不确定态分流、超时退库幂等、基础对账；
 * 7. 补偿竞态证明（迟到/僵尸 MQ 消息）：重试耗尽写 status=4 墓碑补偿后，迟到同 orderId 消息进入消费者被主键拦截，0 扣库 0 超卖 0 二次补库存；
 * 8. 补偿竞态证明（积压/30s 重试延迟护栏）：重试耗尽但 MQ 下单/重试队列仍有在途消息时延迟补偿，绝不提前作废有效单；
 * 9. 对账竞态证明（全 6 队列 + unacked 检查）：队列 ready=0 但存在 unacked 消息时（含非 create 队列），对账必须拒绝执行；
 * 10. 对账竞态证明（扫描期间突发流量 + ABA）：对账窗口内突发新秒杀并恢复原库存（ABA），乐观栅栏原子击碎，零写入安全中止。
 */
@SpringBootTest(properties = {
        "seckill.rate-limit.enabled=false",
        "seckill.timeout-scan.enabled=false",
        "seckill.pending-recovery.enabled=false",
        "seckill.reconcile.enabled=false"
})
class SeckillRecoveryAndReconciliationTest {

    private static final long VOUCHER = 8800000188L;
    private static final int BUCKETS = 16;
    private static final int STOCK_PER_BUCKET = 50;
    private static final int INITIAL_STOCK = BUCKETS * STOCK_PER_BUCKET;
    private static final DefaultRedisScript<Long> SECKILL_SCRIPT = LuaScripts.loadLong("lua/seckill.lua");
    private static final DefaultRedisScript<Long> RECONCILE_APPLY_SCRIPT =
            LuaScripts.loadLong("lua/seckill_reconcile_apply.lua");

    @Autowired JdbcTemplate jdbc;
    @Autowired StringRedisTemplate redis;
    @Autowired RabbitAdmin rabbitAdmin;
    @Autowired RabbitTemplate rabbitTemplate;
    @Autowired ConnectionFactory connectionFactory;
    @Autowired RabbitQueueInspector rabbitQueueInspector;
    @Autowired VoucherOrderService voucherOrderService;
    @Autowired PendingOrderTracker pendingOrderTracker;
    @Autowired SeckillPendingRecoveryTask pendingRecoveryTask;
    @Autowired SeckillReconciliationTask reconciliationTask;

    @BeforeEach
    void setup() {
        cleanup();
        jdbc.update("INSERT INTO tb_voucher(id,title,stock,stock_bucket_count,status,begin_time,end_time,expire_seconds) "
                + "VALUES (?, 'recovery-reconcile-it', 0, ?, 1, '2020-01-01', '2099-12-31', 600)", VOUCHER, BUCKETS);
        for (int b = 0; b < BUCKETS; b++) {
            jdbc.update("INSERT INTO tb_voucher_stock_bucket(voucher_id,bucket_id,stock) VALUES (?,?,?)",
                    VOUCHER, b, STOCK_PER_BUCKET);
        }
        redis.opsForValue().set("seckill:stock:" + VOUCHER, String.valueOf(INITIAL_STOCK));
        redis.delete(List.of(
                "seckill:order:" + VOUCHER,
                "seckill:refund:" + VOUCHER,
                PendingOrderTracker.pendingKey(VOUCHER),
                PendingOrderTracker.pendingRetryKey(VOUCHER),
                PendingOrderTracker.reconcileFenceKey(VOUCHER)
        ));
    }

    @AfterEach
    void cleanup() {
        rabbitAdmin.purgeQueue(RabbitMqConfig.ORDER_RETRY_5S_QUEUE, false);
        rabbitAdmin.purgeQueue(RabbitMqConfig.ORDER_RETRY_30S_QUEUE, false);
        rabbitAdmin.purgeQueue(RabbitMqConfig.ORDER_DELAY_QUEUE, false);
        rabbitAdmin.purgeQueue(RabbitMqConfig.ORDER_DLQ_QUEUE, false);
        rabbitAdmin.purgeQueue(RabbitMqConfig.ORDER_TIMEOUT_DLQ, false);
        waitAllSixQueuesClean(15);
        jdbc.update("DELETE l FROM tb_local_message l JOIN tb_voucher_order o ON l.biz_id=CAST(o.id AS CHAR) WHERE o.voucher_id=?", VOUCHER);
        jdbc.update("DELETE FROM tb_voucher_order WHERE voucher_id=?", VOUCHER);
        jdbc.update("DELETE FROM tb_voucher_stock_bucket WHERE voucher_id=?", VOUCHER);
        jdbc.update("DELETE FROM tb_voucher WHERE id=?", VOUCHER);
        redis.delete(List.of(
                "seckill:stock:" + VOUCHER,
                "seckill:order:" + VOUCHER,
                "seckill:refund:" + VOUCHER,
                PendingOrderTracker.pendingKey(VOUCHER),
                PendingOrderTracker.pendingRetryKey(VOUCHER),
                PendingOrderTracker.reconcileFenceKey(VOUCHER)
        ));
    }

    private void waitAllSixQueuesClean(int seconds) {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(seconds);
        while (System.nanoTime() < deadline) {
            RabbitQueueInspector.QueueAuditSnapshot snap = rabbitQueueInspector.inspect();
            if (snap.amqpVerified() && snap.managementVerified() && snap.allSixTotal() == 0) {
                return;
            }
            sleep(200);
        }
    }

    private void waitCondition(int seconds, java.util.function.BooleanSupplier cond) {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(seconds);
        while (System.nanoTime() < deadline) {
            if (cond.getAsBoolean()) {
                return;
            }
            sleep(50);
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private int dbStock() {
        Integer s = jdbc.queryForObject(
                "SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket WHERE voucher_id=?",
                Integer.class, VOUCHER);
        return s != null ? s : 0;
    }

    private int dbOrders() {
        Integer c = jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?",
                Integer.class, VOUCHER);
        return c != null ? c : 0;
    }

    private int dbActiveOrders() {
        Integer c = jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status IN (0,1,2)",
                Integer.class, VOUCHER);
        return c != null ? c : 0;
    }

    @Test
    @DisplayName("1. 正常快路径：Lua 原子写入 pending，Broker Confirm 后自动批量 HDEL 清空且最终对账全一致")
    void normalFastPathCreatesAndClearsPendingAtomically() {
        int n = 50;
        for (int i = 0; i < n; i++) {
            String resp = voucherOrderService.seckillByRedis(VOUCHER, 88100000L + i);
            Assertions.assertTrue(resp.startsWith("抢券成功，订单号："), "正常下单应成功: " + resp);
        }
        waitCondition(10, () -> dbOrders() == n);
        waitCondition(5, () -> {
            pendingOrderTracker.flushNow();
            Long hl = redis.opsForHash().size(PendingOrderTracker.pendingKey(VOUCHER));
            return hl == null || hl == 0L;
        });
        waitAllSixQueuesClean(10);

        Assertions.assertEquals(0L, redis.opsForHash().size(PendingOrderTracker.pendingKey(VOUCHER)),
                "正常快路径 Confirm 后 seckill:pending 必须清空");
        Assertions.assertEquals(n, dbOrders());
        Assertions.assertEquals(INITIAL_STOCK - n, dbStock());
        Assertions.assertEquals(String.valueOf(INITIAL_STOCK - n), redis.opsForValue().get("seckill:stock:" + VOUCHER));

        SeckillReconciliationTask.ReconciliationReport report = reconciliationTask.reconcileVoucher(VOUCHER, true);
        Assertions.assertTrue(report.executed(), "对账应正常执行，skipReason=" + report.skipReason());
        Assertions.assertTrue(report.consistentAfter());
        Assertions.assertEquals(0, report.redisOnlyFound());
        Assertions.assertEquals(0, report.dbOnlyFound());
        Assertions.assertFalse(report.stockCasAligned());
    }

    @Test
    @DisplayName("2. Redis 预扣后 MQ 发送前崩溃：持久化 pending 凭据触发自动重投落库，DB 与 Redis 精确收敛")
    void crashBetweenRedisLuaAndMqSendAutoRecoversOrder() {
        long orderId = 9802000001L;
        long userId = 88200001L;
        long syntheticTs = System.currentTimeMillis() + 60_000L;

        Long code = redis.execute(SECKILL_SCRIPT,
                Arrays.asList("seckill:stock:" + VOUCHER, "seckill:order:" + VOUCHER,
                        PendingOrderTracker.pendingKey(VOUCHER), PendingOrderTracker.reconcileFenceKey(VOUCHER)),
                String.valueOf(userId), String.valueOf(orderId), String.valueOf(syntheticTs));
        Assertions.assertEquals(0L, code);
        Assertions.assertEquals(0, dbOrders(), "崩溃前尚未发 MQ，DB 应为 0 单");

        SeckillPendingRecoveryTask.RecoveryStats s1 = pendingRecoveryTask.recoverVoucherOnce(VOUCHER, syntheticTs + 1_000L);
        Assertions.assertEquals(0, s1.alreadyCommittedCleared());
        Assertions.assertEquals(1, s1.republished());
        Assertions.assertEquals(0, s1.compensated());

        waitCondition(10, () -> dbOrders() == 1);
        Long persistedOrderId = jdbc.queryForObject(
                "SELECT id FROM tb_voucher_order WHERE voucher_id=? AND user_id=?", Long.class, VOUCHER, userId);
        Assertions.assertEquals(orderId, persistedOrderId, "重投恢复后的订单号必须与原预扣 orderId 一致");

        SeckillPendingRecoveryTask.RecoveryStats s2 = pendingRecoveryTask.recoverVoucherOnce(VOUCHER, System.currentTimeMillis() + 30_000L);
        Assertions.assertEquals(1, s2.alreadyCommittedCleared());
        Assertions.assertEquals(0, s2.republished());
        Assertions.assertEquals(0L, redis.opsForHash().size(PendingOrderTracker.pendingKey(VOUCHER)));
        Assertions.assertEquals(INITIAL_STOCK - 1, dbStock());
        Assertions.assertEquals(String.valueOf(INITIAL_STOCK - 1), redis.opsForValue().get("seckill:stock:" + VOUCHER));

        waitAllSixQueuesClean(10);
        SeckillReconciliationTask.ReconciliationReport report = reconciliationTask.reconcileVoucher(VOUCHER, true);
        Assertions.assertTrue(report.executed() && report.consistentAfter(), "skipReason=" + report.skipReason());
    }

    @Test
    @DisplayName("3. MQ 断连不确定态（3 笔已入队落库 + 2 笔丢在断连 TCP）：自动分流清理与安全重投，5/5 全量收敛零超卖")
    void ambiguousDisconnectMixedCommittedAndLostOrdersAutoConverge() {
        long syntheticTs = System.currentTimeMillis() + 60_000L;
        for (int i = 0; i < 5; i++) {
            long orderId = 9803000000L + i;
            long userId = 88300000L + i;
            Long code = redis.execute(SECKILL_SCRIPT,
                    Arrays.asList("seckill:stock:" + VOUCHER, "seckill:order:" + VOUCHER,
                            PendingOrderTracker.pendingKey(VOUCHER), PendingOrderTracker.reconcileFenceKey(VOUCHER)),
                    String.valueOf(userId), String.valueOf(orderId), String.valueOf(syntheticTs));
            Assertions.assertEquals(0L, code);
            if (i < 3) {
                jdbc.update("INSERT INTO tb_voucher_order(id,user_id,voucher_id,stock_bucket_id,status,create_time) VALUES (?,?,?,?,0,NOW())",
                        orderId, userId, VOUCHER, i);
                jdbc.update("UPDATE tb_voucher_stock_bucket SET stock = stock - 1 WHERE voucher_id=? AND bucket_id=?", VOUCHER, i);
            }
        }

        SeckillPendingRecoveryTask.RecoveryStats s1 = pendingRecoveryTask.recoverVoucherOnce(VOUCHER, syntheticTs + 1_000L);
        Assertions.assertEquals(3, s1.alreadyCommittedCleared());
        Assertions.assertEquals(2, s1.republished());
        Assertions.assertEquals(0, s1.compensated());

        waitCondition(10, () -> dbOrders() == 5);
        SeckillPendingRecoveryTask.RecoveryStats s2 = pendingRecoveryTask.recoverVoucherOnce(VOUCHER, System.currentTimeMillis() + 30_000L);
        Assertions.assertEquals(2, s2.alreadyCommittedCleared());
        Assertions.assertEquals(0L, redis.opsForHash().size(PendingOrderTracker.pendingKey(VOUCHER)));

        Assertions.assertEquals(5, dbOrders());
        Assertions.assertEquals(INITIAL_STOCK - 5, dbStock());
        Assertions.assertEquals(String.valueOf(INITIAL_STOCK - 5), redis.opsForValue().get("seckill:stock:" + VOUCHER));

        waitAllSixQueuesClean(10);
        SeckillReconciliationTask.ReconciliationReport report = reconciliationTask.reconcileVoucher(VOUCHER, true);
        Assertions.assertTrue(report.executed() && report.consistentAfter(), "skipReason=" + report.skipReason());
    }

    @Test
    @DisplayName("4. 重试耗尽的不可恢复 pending：DB 无单则写 status=4 墓碑并原子补偿 Redis，DB 已有同用户单则仅清 pending 防超卖")
    void unrecoverablePendingAfterMaxRetriesSafelyCompensatesRedis() {
        waitAllSixQueuesClean(10);
        long syntheticTs = System.currentTimeMillis() + 60_000L;
        String pendingKey = PendingOrderTracker.pendingKey(VOUCHER);
        String retryKey = PendingOrderTracker.pendingRetryKey(VOUCHER);

        // Case A：重试次数已达上限且 DB 无单、MQ 队列排空 -> 写 status=4 作废墓碑 + 原子回滚 Redis
        long oidA = 9804000001L;
        long uidA = 88400001L;
        Assertions.assertEquals(0L, redis.execute(SECKILL_SCRIPT,
                Arrays.asList("seckill:stock:" + VOUCHER, "seckill:order:" + VOUCHER, pendingKey),
                String.valueOf(uidA), String.valueOf(oidA), String.valueOf(syntheticTs)));
        redis.opsForHash().put(retryKey, PendingOrderTracker.member(oidA, uidA), "5");

        // Case B：重试耗尽但同用户已在 DB 以另一 orderId 成单 -> 墓碑占位被 uk_user_voucher 挡住，绝不可回滚 Redis
        long oidBWin = 9804000002L;
        long oidBDup = 9804000003L;
        long uidB = 88400002L;
        Assertions.assertEquals(0L, redis.execute(SECKILL_SCRIPT,
                Arrays.asList("seckill:stock:" + VOUCHER, "seckill:order:" + VOUCHER, pendingKey),
                String.valueOf(uidB), String.valueOf(oidBDup), String.valueOf(syntheticTs)));
        jdbc.update("INSERT INTO tb_voucher_order(id,user_id,voucher_id,stock_bucket_id,status,create_time) VALUES (?,?,?,?,0,NOW())",
                oidBWin, uidB, VOUCHER, 0);
        jdbc.update("UPDATE tb_voucher_stock_bucket SET stock = stock - 1 WHERE voucher_id=? AND bucket_id=0", VOUCHER);
        redis.opsForHash().put(retryKey, PendingOrderTracker.member(oidBDup, uidB), "5");

        SeckillPendingRecoveryTask.RecoveryStats stats = pendingRecoveryTask.recoverVoucherOnce(VOUCHER, syntheticTs + 1_000L);
        Assertions.assertEquals(1, stats.compensated(), "Case A 应精确补偿 1 笔");
        Assertions.assertEquals(1, stats.alreadyCommittedCleared(), "Case B 同用户已成单应仅清 pending 不补偿");
        Assertions.assertEquals(0L, redis.opsForHash().size(pendingKey));
        Assertions.assertEquals(Boolean.FALSE, redis.opsForSet().isMember("seckill:order:" + VOUCHER, String.valueOf(uidA)));
        Assertions.assertEquals(Boolean.TRUE, redis.opsForSet().isMember("seckill:order:" + VOUCHER, String.valueOf(uidB)));
        Assertions.assertEquals(String.valueOf(INITIAL_STOCK - 1), redis.opsForValue().get("seckill:stock:" + VOUCHER));
        Assertions.assertEquals(INITIAL_STOCK - 1, dbStock());
        Integer statusA = jdbc.queryForObject("SELECT status FROM tb_voucher_order WHERE id=?", Integer.class, oidA);
        Assertions.assertEquals(SeckillPendingRecoveryTask.STATUS_COMPENSATED_CANCELLED, statusA,
                "Case A 必须在 MySQL 留下 status=4 作废墓碑以拦截迟到 MQ 消息");
    }

    @Test
    @DisplayName("5. 最终对账闭环：pending 非空时拒绝误改，静默期乐观栅栏原子修复 redisOnly/dbOnly 用户并对齐库存")
    void finalReconciliationRepairsRedisOnlyDbOnlyAndStockDriftWithQuiescenceGuard() {
        waitAllSixQueuesClean(10);
        String pendingKey = PendingOrderTracker.pendingKey(VOUCHER);

        redis.opsForHash().put(pendingKey, "9805000099:88500099", Long.toString(System.currentTimeMillis()));
        SeckillReconciliationTask.ReconciliationReport guarded = reconciliationTask.reconcileVoucher(VOUCHER, true);
        Assertions.assertFalse(guarded.executed());
        Assertions.assertTrue(guarded.skipReason().startsWith("pending_non_empty"));
        redis.delete(pendingKey);

        jdbc.update("INSERT INTO tb_voucher_order(id,user_id,voucher_id,stock_bucket_id,status,create_time) VALUES (?,?,?,?,0,NOW())",
                9805000002L, 88500002L, VOUCHER, 0);
        jdbc.update("UPDATE tb_voucher_stock_bucket SET stock = stock - 1 WHERE voucher_id=? AND bucket_id=0", VOUCHER);
        redis.opsForSet().add("seckill:order:" + VOUCHER, "88500001");
        redis.opsForValue().set("seckill:stock:" + VOUCHER, String.valueOf(INITIAL_STOCK + 2));

        SeckillReconciliationTask.ReconciliationReport report = reconciliationTask.reconcileVoucher(VOUCHER, true);
        Assertions.assertTrue(report.executed(), "skipReason=" + report.skipReason());
        Assertions.assertEquals(1, report.redisOnlyFound());
        Assertions.assertEquals(1, report.dbOnlyFound());
        Assertions.assertEquals(1, report.repairedRedisOnly());
        Assertions.assertEquals(1, report.repairedDbOnly());
        Assertions.assertTrue(report.stockCasAligned());
        Assertions.assertTrue(report.consistentAfter());
        Assertions.assertEquals(INITIAL_STOCK - 1, report.dbStock());
        Assertions.assertEquals(INITIAL_STOCK - 1, report.redisStockAfter());

        Assertions.assertEquals(Set.of("88500002"), redis.opsForSet().members("seckill:order:" + VOUCHER));
        Assertions.assertEquals(String.valueOf(INITIAL_STOCK - 1), redis.opsForValue().get("seckill:stock:" + VOUCHER));
        Assertions.assertNull(redis.opsForValue().get(PendingOrderTracker.reconcileFenceKey(VOUCHER)),
                "对账结束后乐观栅栏必须被清理");
    }

    @Test
    @DisplayName("6. 已超时退库（status=3）订单残留 pending 凭据时：直接清理不重投、不二次退库")
    void timedOutRefundedOrderInPendingIsClearedWithoutRepublishOrDoubleRefund() {
        long oid = 9806000001L;
        long uid = 88600001L;
        String pendingKey = PendingOrderTracker.pendingKey(VOUCHER);
        jdbc.update("INSERT INTO tb_voucher_order(id,user_id,voucher_id,stock_bucket_id,status,create_time,refund_time) "
                        + "VALUES (?,?,?,?,3,DATE_SUB(NOW(), INTERVAL 120 SECOND),NOW())",
                oid, uid, VOUCHER, 0);
        long syntheticTs = System.currentTimeMillis() + 60_000L;
        redis.opsForHash().put(pendingKey, PendingOrderTracker.member(oid, uid), Long.toString(syntheticTs));

        SeckillPendingRecoveryTask.RecoveryStats stats = pendingRecoveryTask.recoverVoucherOnce(VOUCHER, syntheticTs + 1_000L);
        Assertions.assertEquals(1, stats.alreadyCommittedCleared());
        Assertions.assertEquals(0, stats.republished());
        Assertions.assertEquals(0, stats.compensated());
        Assertions.assertEquals(0L, redis.opsForHash().size(pendingKey));
        Assertions.assertEquals(String.valueOf(INITIAL_STOCK), redis.opsForValue().get("seckill:stock:" + VOUCHER));
    }

    @Test
    @DisplayName("7. [补偿竞态证明] 补偿写下 status=4 墓碑并退还 Redis 后，迟到/僵尸同 orderId MQ 消息再消费也 0 扣库 0 超卖 0 二次补库存")
    void lateZombieMqMessageAfterCompensationIsFencedByStatus4Tombstone() {
        waitAllSixQueuesClean(10);
        long oid = 9807000001L;
        long uid = 88700001L;
        long syntheticTs = System.currentTimeMillis() + 60_000L;
        String pendingKey = PendingOrderTracker.pendingKey(VOUCHER);
        String retryKey = PendingOrderTracker.pendingRetryKey(VOUCHER);

        // 1. 预扣 Redis 并把重试计数设为已耗尽(5)
        Assertions.assertEquals(0L, redis.execute(SECKILL_SCRIPT,
                Arrays.asList("seckill:stock:" + VOUCHER, "seckill:order:" + VOUCHER, pendingKey),
                String.valueOf(uid), String.valueOf(oid), String.valueOf(syntheticTs)));
        redis.opsForHash().put(retryKey, PendingOrderTracker.member(oid, uid), "5");

        // 2. 恢复任务在 MQ 清空时写入 status=4 墓碑并原子回滚 Redis
        SeckillPendingRecoveryTask.RecoveryStats stats = pendingRecoveryTask.recoverVoucherOnce(VOUCHER, syntheticTs + 1_000L);
        Assertions.assertEquals(1, stats.compensated());
        Assertions.assertEquals(String.valueOf(INITIAL_STOCK), redis.opsForValue().get("seckill:stock:" + VOUCHER));
        Assertions.assertEquals(INITIAL_STOCK, dbStock());

        // 3. 模拟补偿完成后，迟到/网络分区/手工 DLQ 重放的同 orderId 消息才到达 RabbitMQ 并被消费者消费！
        String zombiePayload = String.format("{\"orderId\":%d,\"userId\":%d,\"voucherId\":%d}", oid, uid, VOUCHER);
        rabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE, RabbitMqConfig.ORDER_CREATE_ROUTING_KEY, zombiePayload);

        // 等待消费者处理完并排空队列（再附带一笔正常单做消费进度屏障）
        String probeResp = voucherOrderService.seckillByRedis(VOUCHER, 88700099L);
        Assertions.assertTrue(probeResp.startsWith("抢券成功"));
        waitCondition(10, () -> dbActiveOrders() == 1);
        waitCondition(5, () -> {
            pendingOrderTracker.flushNow();
            Long hl = redis.opsForHash().size(pendingKey);
            return hl == null || hl == 0L;
        });
        waitAllSixQueuesClean(10);

        // 4. 严格断言：僵尸消息被 status=4 墓碑彻底拦截——0 扣 DB 库存、0 变成有效单、0 二次加 Redis 库存！
        Integer statusAfter = jdbc.queryForObject("SELECT status FROM tb_voucher_order WHERE id=?", Integer.class, oid);
        Assertions.assertEquals(SeckillPendingRecoveryTask.STATUS_COMPENSATED_CANCELLED, statusAfter,
                "迟到僵尸消息不得覆盖 status=4 作废墓碑");
        Assertions.assertEquals(1, dbActiveOrders(), "除探针单外不应多出任何有效单");
        Assertions.assertEquals(INITIAL_STOCK - 1, dbStock(), "僵尸消息绝不可扣减 MySQL 分桶库存");
        Assertions.assertEquals(String.valueOf(INITIAL_STOCK - 1), redis.opsForValue().get("seckill:stock:" + VOUCHER),
                "僵尸消息绝不可触发二次补偿增加 Redis 库存");
        Assertions.assertEquals(Boolean.FALSE, redis.opsForSet().isMember("seckill:order:" + VOUCHER, String.valueOf(uid)));

        SeckillReconciliationTask.ReconciliationReport report = reconciliationTask.reconcileVoucher(VOUCHER, true);
        Assertions.assertTrue(report.executed() && report.consistentAfter(), "最终对账必须全一致，skipReason=" + report.skipReason());
    }

    @Test
    @DisplayName("8. [补偿竞态证明] 重试耗尽但 order.retry.30s.queue 仍有在途消息时，延迟补偿绝不提前作废有效单")
    void exhaustedRetriesDeferCompensationWhileOrderRetryQueueHasInFlightMessage() {
        waitAllSixQueuesClean(10);
        long oid = 9808000001L;
        long uid = 88800001L;
        long syntheticTs = System.currentTimeMillis() + 60_000L;
        String pendingKey = PendingOrderTracker.pendingKey(VOUCHER);
        String retryKey = PendingOrderTracker.pendingRetryKey(VOUCHER);

        Assertions.assertEquals(0L, redis.execute(SECKILL_SCRIPT,
                Arrays.asList("seckill:stock:" + VOUCHER, "seckill:order:" + VOUCHER, pendingKey),
                String.valueOf(uid), String.valueOf(oid), String.valueOf(syntheticTs)));
        redis.opsForHash().put(retryKey, PendingOrderTracker.member(oid, uid), "5");

        // 放 1 条在途延迟重试消息进入 order.retry.30s.queue，模拟慢消费 / 30s 退避尚未回到主队列
        String retryPayload = String.format("{\"orderId\":%d,\"userId\":%d,\"voucherId\":%d}", oid, uid, VOUCHER);
        rabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_RETRY_EXCHANGE, RabbitMqConfig.ORDER_RETRY_30S_ROUTING_KEY, retryPayload);
        waitCondition(5, () -> rabbitQueueInspector.inspect().orderPipelineTotal() >= 1);

        // 触发恢复：虽已达重试上限，但因 MQ 下单/重试管道仍有在途消息，必须 deferred=1、compensated=0！
        SeckillPendingRecoveryTask.RecoveryStats stats = pendingRecoveryTask.recoverVoucherOnce(VOUCHER, syntheticTs + 1_000L);
        Assertions.assertEquals(0, stats.compensated(), "MQ 重试队列有在途消息时严禁提前补偿退库");
        Assertions.assertEquals(1, stats.deferred(), "应记为延迟等待消费收敛");
        Assertions.assertEquals(1L, redis.opsForHash().size(pendingKey), "pending 凭据必须保留");
        Assertions.assertEquals(String.valueOf(INITIAL_STOCK - 1), redis.opsForValue().get("seckill:stock:" + VOUCHER));
        Assertions.assertEquals(0, dbOrders(), "不应提前写入 status=4 墓碑");
    }

    @Test
    @DisplayName("9. [对账竞态证明] 队列 ready=0 但存在 unacked 消息时（含 order.delay.queue），全 6 队列 unacked 守卫必须拦截对账")
    void reconciliationSkipsWhenAnyOfSixQueuesHasUnackedMessageEvenWithZeroReady() throws Exception {
        waitAllSixQueuesClean(10);
        // 人为制造 1 条 Redis 漂移，验证 unacked 守卫下绝不会改写 Redis
        redis.opsForSet().add("seckill:order:" + VOUCHER, "88900001");
        redis.opsForValue().set("seckill:stock:" + VOUCHER, String.valueOf(INITIAL_STOCK - 1));

        // 向 order.delay.queue（旧代码漏查的 3 条队列之一！）发 1 条消息并用手动通道 basicGet(autoAck=false) 挂成 unacked=1, ready=0！
        rabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_DELAY_EXCHANGE, RabbitMqConfig.ORDER_DELAY_ROUTING_KEY, "probe-unacked");
        try (Connection conn = connectionFactory.createConnection();
             Channel ch = conn.createChannel(false)) {
            GetResponse resp = null;
            long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5);
            while (resp == null && System.nanoTime() < deadline) {
                resp = ch.basicGet(RabbitMqConfig.ORDER_DELAY_QUEUE, false);
                if (resp == null) {
                    sleep(50);
                }
            }
            Assertions.assertNotNull(resp, "应成功拉取并持有 1 条 unacked 消息");

            // 等待 RabbitMQ Management API 发射最新统计（最多 ~5s），确认 ready==0 且 allSixUnacked>=1
            waitCondition(8, () -> {
                RabbitQueueInspector.QueueAuditSnapshot snap = rabbitQueueInspector.inspect();
                return snap.managementVerified() && snap.allSixReady() == 0 && snap.allSixUnacked() >= 1;
            });
            RabbitQueueInspector.QueueAuditSnapshot snap = rabbitQueueInspector.inspect();
            Assertions.assertEquals(0, snap.allSixReady(), "此时所有队列 ready 应为 0");
            Assertions.assertTrue(snap.allSixUnacked() >= 1, "Management API 必须观测到 order.delay.queue 的 unacked>=1");

            // 此时即便 bypassQuiescence=true，对账也必须因 unacked>0 拒绝执行，绝不修改 Redis！
            SeckillReconciliationTask.ReconciliationReport skipped = reconciliationTask.reconcileVoucher(VOUCHER, true);
            Assertions.assertFalse(skipped.executed(), "存在 unacked 消息时必须跳过对账");
            Assertions.assertTrue(skipped.skipReason().contains("mq_backlog_non_empty") && skipped.skipReason().contains("unacked="),
                    "skipReason 应明确指出 unacked 积压: " + skipped.skipReason());
            Assertions.assertEquals(String.valueOf(INITIAL_STOCK - 1), redis.opsForValue().get("seckill:stock:" + VOUCHER),
                    "跳过期间不得修改 Redis 库存");

            // ACK 释放该 unacked 消息后，等待 6 队列统计全归 0，对账恢复正常并精确修复漂移
            ch.basicAck(resp.getEnvelope().getDeliveryTag(), false);
        }

        waitAllSixQueuesClean(10);
        SeckillReconciliationTask.ReconciliationReport repaired = reconciliationTask.reconcileVoucher(VOUCHER, true);
        Assertions.assertTrue(repaired.executed() && repaired.consistentAfter(), "排空后对账应收敛，skipReason=" + repaired.skipReason());
        Assertions.assertEquals(1, repaired.repairedRedisOnly());
        Assertions.assertEquals(String.valueOf(INITIAL_STOCK), redis.opsForValue().get("seckill:stock:" + VOUCHER));
    }

    @Test
    @DisplayName("10. [对账竞态证明] 对账扫描期间突然恢复流量并发生 ABA（stock 与 pending 均回归原值），乐观栅栏原子击碎零写入中止")
    void reconciliationAbortsAtomicallyWithZeroWritesOnConcurrentTrafficAndAba() {
        waitAllSixQueuesClean(10);
        String stockKey = "seckill:stock:" + VOUCHER;
        String orderKey = "seckill:order:" + VOUCHER;
        String pendingKey = PendingOrderTracker.pendingKey(VOUCHER);
        String fenceKey = PendingOrderTracker.reconcileFenceKey(VOUCHER);

        // 构造初始漂移：DB 实际售出 1 单（stock = INITIAL - 1），Redis 滞留错误用户且库存多 +2（INITIAL + 1）
        jdbc.update("INSERT INTO tb_voucher_order(id,user_id,voucher_id,stock_bucket_id,status,create_time) VALUES (?,?,?,?,0,NOW())",
                9810000001L, 88950001L, VOUCHER, 0);
        jdbc.update("UPDATE tb_voucher_stock_bucket SET stock = stock - 1 WHERE voucher_id=? AND bucket_id=0", VOUCHER);
        redis.opsForSet().add(orderKey, "88950099");
        redis.opsForValue().set(stockKey, String.valueOf(INITIAL_STOCK + 1));

        // 场景 10A：在扫描之后、提交之前注入「跨节点突发流量 + 极端 ABA」：
        // 1) 另一节点执行 seckill.lua（扣库存 + 加新用户 88950777 + 写 pending + 原子击碎 fenceKey）
        // 2) 瞬间清空 pending 并把库存改回原值 INITIAL_STOCK + 1（让 pending==0 且 stock==redisStockBefore，模拟最极端 ABA！）
        long liveOrderId = 9810000777L;
        long liveUserId = 88950777L;
        SeckillReconciliationTask.ReconciliationReport aborted = reconciliationTask.reconcileVoucherWithHook(
                VOUCHER,
                true,
                () -> {
                    Long luaRes = redis.execute(SECKILL_SCRIPT,
                            Arrays.asList(stockKey, orderKey, pendingKey, fenceKey),
                            String.valueOf(liveUserId), String.valueOf(liveOrderId), Long.toString(System.currentTimeMillis()));
                    Assertions.assertEquals(0L, luaRes, "突发秒杀应成功执行并原子击碎对账栅栏");
                    // 故意清空 pending 且把库存加回扫描前快照，验证即便发生极端 ABA，栅栏依然拦截！
                    redis.opsForHash().delete(pendingKey, PendingOrderTracker.member(liveOrderId, liveUserId));
                    redis.opsForValue().set(stockKey, String.valueOf(INITIAL_STOCK + 1));
                }
        );

        Assertions.assertFalse(aborted.executed(), "扫描期间突发流量（即使发生 ABA）也必须中止对账");
        Assertions.assertEquals("fence_invalidated_concurrent_traffic", aborted.skipReason());
        // 断言零副作用：新用户 88950777 未被误删，库存未被旧快照覆写！
        Assertions.assertEquals(Boolean.TRUE, redis.opsForSet().isMember(orderKey, String.valueOf(liveUserId)),
                "对账中止不得破坏并发新用户的集合记录");
        Assertions.assertEquals(Boolean.TRUE, redis.opsForSet().isMember(orderKey, "88950099"),
                "对账中止不得产生部分写入");
        Assertions.assertEquals(String.valueOf(INITIAL_STOCK + 1), redis.opsForValue().get(stockKey),
                "对账中止不得用旧 DB 快照覆写库存");

        // 场景 10B：直接验证 seckill_reconcile_apply.lua 脚本本身在提交瞬间栅栏已被击碎时返回 -1 且零写入
        Long directApply = redis.execute(
                RECONCILE_APPLY_SCRIPT,
                Arrays.asList(stockKey, orderKey, pendingKey, fenceKey),
                "stale-token-already-shattered",
                String.valueOf(INITIAL_STOCK + 1),
                String.valueOf(INITIAL_STOCK - 1),
                "1", "1", "88950099", "88950001"
        );
        Assertions.assertEquals(-1L, directApply, "提交瞬间栅栏失效必须由 Lua 原子返回 -1 且零写入");
        Assertions.assertEquals(String.valueOf(INITIAL_STOCK + 1), redis.opsForValue().get(stockKey));
    }
}
