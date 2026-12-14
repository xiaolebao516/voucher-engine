package com.engine.voucher;

import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.service.PendingOrderTracker;
import com.engine.voucher.service.VoucherOrderService;
import com.engine.voucher.task.SeckillPendingRecoveryTask;
import com.engine.voucher.task.SeckillReconciliationTask;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.Arrays;
import java.util.List;
import java.util.Set;

/**
 * 初始下单链路三道闭环防线集成测试（真实 MySQL 8.0 + Redis 7 + RabbitMQ 3.13）：
 * 1. 持久化恢复依据：seckill.lua 同条 Redis AOF 原子写入 seckill:pending:{v}，正常快路径 Confirm 后批量 ZREM 清理；
 * 2. 安全重试或补偿：SeckillPendingRecoveryTask 自动闭环「Redis 预扣后 MQ 发送前崩溃」与「MQ 断连不确定态」，
 *    未落库且可恢复订单按原 orderId 幂等重投落库，超重试上限/已下架订单按 DB 二次确认后原子补偿 Redis；
 * 3. 最终对账闭环：SeckillReconciliationTask 在静默期护栏下双向修复 redisOnly/dbOnly 用户并 CAS 对齐库存。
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

    @Autowired JdbcTemplate jdbc;
    @Autowired StringRedisTemplate redis;
    @Autowired RabbitAdmin rabbitAdmin;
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
                PendingOrderTracker.pendingRetryKey(VOUCHER)
        ));
    }

    @AfterEach
    void cleanup() {
        waitQueueDrained(15);
        jdbc.update("DELETE l FROM tb_local_message l JOIN tb_voucher_order o ON l.biz_id=CAST(o.id AS CHAR) WHERE o.voucher_id=?", VOUCHER);
        jdbc.update("DELETE FROM tb_voucher_order WHERE voucher_id=?", VOUCHER);
        jdbc.update("DELETE FROM tb_voucher_stock_bucket WHERE voucher_id=?", VOUCHER);
        jdbc.update("DELETE FROM tb_voucher WHERE id=?", VOUCHER);
        redis.delete(List.of(
                "seckill:stock:" + VOUCHER,
                "seckill:order:" + VOUCHER,
                "seckill:refund:" + VOUCHER,
                PendingOrderTracker.pendingKey(VOUCHER),
                PendingOrderTracker.pendingRetryKey(VOUCHER)
        ));
    }

    private void waitQueueDrained(int seconds) {
        long deadline = System.currentTimeMillis() + seconds * 1000L;
        while (System.currentTimeMillis() < deadline) {
            QueueInformation info = rabbitAdmin.getQueueInfo(RabbitMqConfig.ORDER_CREATE_QUEUE);
            if (info != null && info.getMessageCount() == 0) {
                return;
            }
            sleep(50);
        }
    }

    private void waitCondition(int seconds, java.util.function.BooleanSupplier cond) {
        long deadline = System.currentTimeMillis() + seconds * 1000L;
        while (System.currentTimeMillis() < deadline) {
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

    @Test
    @DisplayName("1. 正常快路径：Lua 原子写入 pending，Broker Confirm 后自动批量 ZREM 清空且最终对账全一致")
    void normalFastPathCreatesAndClearsPendingAtomically() {
        int n = 50;
        for (int i = 0; i < n; i++) {
            String resp = voucherOrderService.seckillByRedis(VOUCHER, 88100000L + i);
            Assertions.assertTrue(resp.startsWith("抢券成功，订单号："), "正常下单应成功: " + resp);
        }
        waitCondition(10, () -> dbOrders() == n);
        // 等待 Broker Confirm 回调入队并主动 flush
        waitCondition(5, () -> {
            pendingOrderTracker.flushNow();
            Long hl = redis.opsForHash().size(PendingOrderTracker.pendingKey(VOUCHER));
            return hl == null || hl == 0L;
        });

        Assertions.assertEquals(0L, redis.opsForHash().size(PendingOrderTracker.pendingKey(VOUCHER)),
                "正常快路径 Confirm 后 seckill:pending 必须清空");
        Assertions.assertEquals(n, dbOrders());
        Assertions.assertEquals(INITIAL_STOCK - n, dbStock());
        Assertions.assertEquals(String.valueOf(INITIAL_STOCK - n), redis.opsForValue().get("seckill:stock:" + VOUCHER));

        SeckillReconciliationTask.ReconciliationReport report = reconciliationTask.reconcileVoucher(VOUCHER, true);
        Assertions.assertTrue(report.executed());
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
        // 使用未来时间戳 + 显式 cutoff 驱动 recoverVoucherOnce，避免同 JVM 内其它缓存 Spring Context 的定时调度抢先恢复
        long syntheticTs = System.currentTimeMillis() + 60_000L;

        // 模拟：只执行了 seckill.lua（扣库存 + 加集合 + 写 pending），尚未发 MQ 即 SIGKILL
        Long code = redis.execute(SECKILL_SCRIPT,
                Arrays.asList("seckill:stock:" + VOUCHER, "seckill:order:" + VOUCHER, PendingOrderTracker.pendingKey(VOUCHER)),
                String.valueOf(userId), String.valueOf(orderId), String.valueOf(syntheticTs));
        Assertions.assertEquals(0L, code);
        Assertions.assertEquals(0, dbOrders(), "崩溃前尚未发 MQ，DB 应为 0 单");

        // 第一轮恢复：查库无单 -> 按原 orderId 安全重投 MQ
        SeckillPendingRecoveryTask.RecoveryStats s1 = pendingRecoveryTask.recoverVoucherOnce(VOUCHER, syntheticTs + 1_000L);
        Assertions.assertEquals(0, s1.alreadyCommittedCleared());
        Assertions.assertEquals(1, s1.republished());
        Assertions.assertEquals(0, s1.compensated());

        // 等待消费者消费重投消息并落库
        waitCondition(10, () -> dbOrders() == 1);
        Assertions.assertEquals(1, dbOrders());
        Long persistedOrderId = jdbc.queryForObject(
                "SELECT id FROM tb_voucher_order WHERE voucher_id=? AND user_id=?", Long.class, VOUCHER, userId);
        Assertions.assertEquals(orderId, persistedOrderId, "重投恢复后的订单号必须与原预扣 orderId 一致");

        // 第二轮恢复（推后 cutoff 覆盖退避时间）：查库已落库 -> 清理 pending 与 retry hash
        SeckillPendingRecoveryTask.RecoveryStats s2 = pendingRecoveryTask.recoverVoucherOnce(VOUCHER, System.currentTimeMillis() + 30_000L);
        Assertions.assertEquals(1, s2.alreadyCommittedCleared());
        Assertions.assertEquals(0, s2.republished());
        Assertions.assertEquals(0L, redis.opsForHash().size(PendingOrderTracker.pendingKey(VOUCHER)));
        Assertions.assertEquals(INITIAL_STOCK - 1, dbStock());
        Assertions.assertEquals(String.valueOf(INITIAL_STOCK - 1), redis.opsForValue().get("seckill:stock:" + VOUCHER));

        SeckillReconciliationTask.ReconciliationReport report = reconciliationTask.reconcileVoucher(VOUCHER, true);
        Assertions.assertTrue(report.executed() && report.consistentAfter());
    }

    @Test
    @DisplayName("3. MQ 断连不确定态（3 笔已入队落库 + 2 笔丢在断连 TCP）：自动分流清理与安全重投，5/5 全量收敛零超卖")
    void ambiguousDisconnectMixedCommittedAndLostOrdersAutoConverge() {
        long syntheticTs = System.currentTimeMillis() + 60_000L;
        // 5 笔都走过 seckill.lua 写进 pending；其中前 3 笔已落库，后 2 笔未落库
        for (int i = 0; i < 5; i++) {
            long orderId = 9803000000L + i;
            long userId = 88300000L + i;
            Long code = redis.execute(SECKILL_SCRIPT,
                    Arrays.asList("seckill:stock:" + VOUCHER, "seckill:order:" + VOUCHER, PendingOrderTracker.pendingKey(VOUCHER)),
                    String.valueOf(userId), String.valueOf(orderId), String.valueOf(syntheticTs));
            Assertions.assertEquals(0L, code);
            if (i < 3) {
                jdbc.update("INSERT INTO tb_voucher_order(id,user_id,voucher_id,stock_bucket_id,status,create_time) VALUES (?,?,?,?,0,NOW())",
                        orderId, userId, VOUCHER, i);
                jdbc.update("UPDATE tb_voucher_stock_bucket SET stock = stock - 1 WHERE voucher_id=? AND bucket_id=?", VOUCHER, i);
            }
        }

        // 第一轮恢复：3 笔已落库直接清理，2 笔未落库安全重投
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

        SeckillReconciliationTask.ReconciliationReport report = reconciliationTask.reconcileVoucher(VOUCHER, true);
        Assertions.assertTrue(report.executed() && report.consistentAfter());
    }

    @Test
    @DisplayName("4. 重试耗尽的不可恢复 pending：DB 无单则原子补偿 Redis，DB 已有同用户单则仅清 pending 防超卖")
    void unrecoverablePendingAfterMaxRetriesSafelyCompensatesRedis() {
        long syntheticTs = System.currentTimeMillis() + 60_000L;
        String pendingKey = PendingOrderTracker.pendingKey(VOUCHER);
        String retryKey = PendingOrderTracker.pendingRetryKey(VOUCHER);

        // Case A：重试次数已达上限且 DB 确实无单 -> 必须原子回滚 Redis 库存与用户集合
        long oidA = 9804000001L;
        long uidA = 88400001L;
        Assertions.assertEquals(0L, redis.execute(SECKILL_SCRIPT,
                Arrays.asList("seckill:stock:" + VOUCHER, "seckill:order:" + VOUCHER, pendingKey),
                String.valueOf(uidA), String.valueOf(oidA), String.valueOf(syntheticTs)));
        redis.opsForHash().put(retryKey, PendingOrderTracker.member(oidA, uidA), "5");

        // Case B：重试耗尽但同用户已在 DB 以另一 orderId 成单 -> 绝不可回滚 Redis 库存或移除用户集合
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
    }

    @Test
    @DisplayName("5. 最终对账闭环：pending 非空时拒绝误改，静默期双向修复 redisOnly/dbOnly 用户并 CAS 对齐库存")
    void finalReconciliationRepairsRedisOnlyDbOnlyAndStockDriftWithQuiescenceGuard() {
        String pendingKey = PendingOrderTracker.pendingKey(VOUCHER);

        // 先放 1 条 pending 验证护栏：对账必须跳过，绝不与在途请求竞争
        redis.opsForHash().put(pendingKey, "9805000099:88500099", Long.toString(System.currentTimeMillis()));
        SeckillReconciliationTask.ReconciliationReport guarded = reconciliationTask.reconcileVoucher(VOUCHER, true);
        Assertions.assertFalse(guarded.executed());
        Assertions.assertTrue(guarded.skipReason().startsWith("pending_non_empty"));
        redis.delete(pendingKey);

        // 构造三种复合漂移：
        // 1) redisOnly 滞留用户 88500001（仅在 Redis 集合中，DB 无单）
        // 2) dbOnly 缺失用户 88500002（DB 已落单扣 1 桶库存，但 Redis 集合遗漏）
        // 3) Redis 库存人为偏差 +3（dbStock = INITIAL - 1，设 Redis = INITIAL + 2）
        jdbc.update("INSERT INTO tb_voucher_order(id,user_id,voucher_id,stock_bucket_id,status,create_time) VALUES (?,?,?,?,0,NOW())",
                9805000002L, 88500002L, VOUCHER, 0);
        jdbc.update("UPDATE tb_voucher_stock_bucket SET stock = stock - 1 WHERE voucher_id=? AND bucket_id=0", VOUCHER);
        redis.opsForSet().add("seckill:order:" + VOUCHER, "88500001");
        redis.opsForValue().set("seckill:stock:" + VOUCHER, String.valueOf(INITIAL_STOCK + 2));

        SeckillReconciliationTask.ReconciliationReport report = reconciliationTask.reconcileVoucher(VOUCHER, true);
        Assertions.assertTrue(report.executed());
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
    }

    @Test
    @DisplayName("6. 已超时退库（status=3）订单残留 pending 凭据时：直接清理不重投、不二次退库")
    void timedOutRefundedOrderInPendingIsClearedWithoutRepublishOrDoubleRefund() {
        long oid = 9806000001L;
        long uid = 88600001L;
        String pendingKey = PendingOrderTracker.pendingKey(VOUCHER);
        // DB 中订单已处于 status=3（已过期退还），DB 桶库存与 Redis 库存均已全额退还为 INITIAL_STOCK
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
}
