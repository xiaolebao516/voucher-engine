package com.engine.voucher;

import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.config.VoucherMetrics;
import com.engine.voucher.mapper.VoucherMapper;
import com.engine.voucher.mapper.VoucherOrderMapper;
import com.engine.voucher.service.PendingOrderTracker;
import com.engine.voucher.service.RabbitQueueInspector;
import com.engine.voucher.task.SeckillPendingRecoveryTask;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.redisson.api.RedissonClient;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * VOUCHER-RETRY-CLEANUP-1231 定向竞态复现与回归测试（真实 MySQL 8.0 + Redis 7 + RabbitMQ 3.13）：
 * 1. 复现 Exp B 21 条残留根因：恢复任务递增 retry 后，迟到 Confirm ACK 清理必须同时清掉 pending 与 retry；
 * 2. 反向交错（Branch C）：恢复任务 HSCAN 之后、写回退避之前 Confirm ACK 先清理，绝不复活 pending、不写孤立 retry；
 * 3. 反向交错（Branch D MQ 护栏延后）：MQ 巡检期间 Confirm ACK 先清理，绝不复活 pending、不遗留 retry；
 * 4. 不误删有效重试：同券其他已确认单清理时，未确认且仍在重试中的有效记录（pending + retry 计数）完好无损并可正常恢复；
 * 5. Redis 失败可恢复：Confirm flush 遇 Redis 瞬时异常时放回队列重刷清零，且队列丢失时恢复任务查库兜底双清；
 * 6. 重复调用幂等 + 真实多线程并发交错压测：Confirm ACK 批量清理与恢复扫描并发交错，终态 pending=0 且 retry=0。
 */
@SpringBootTest(properties = {
        "seckill.rate-limit.enabled=false",
        "seckill.timeout-scan.enabled=false",
        "seckill.pending-recovery.enabled=false",
        "seckill.reconcile.enabled=false"
})
class PendingRetryCleanupRaceTest {

    private static final long VOUCHER = 8800001231L;
    private static final int BUCKETS = 16;
    private static final int STOCK_PER_BUCKET = 50;
    private static final int INITIAL_STOCK = BUCKETS * STOCK_PER_BUCKET;
    private static final DefaultRedisScript<Long> SECKILL_SCRIPT = LuaScripts.loadLong("lua/seckill.lua");

    @Autowired JdbcTemplate jdbc;
    @Autowired StringRedisTemplate redis;
    @Autowired RabbitAdmin rabbitAdmin;
    @Autowired RabbitTemplate rabbitTemplate;
    @Autowired RabbitQueueInspector rabbitQueueInspector;
    @Autowired PendingOrderTracker pendingOrderTracker;
    @Autowired SeckillPendingRecoveryTask pendingRecoveryTask;
    @Autowired VoucherMapper voucherMapper;
    @Autowired VoucherOrderMapper voucherOrderMapper;
    @Autowired RedissonClient redissonClient;
    @Autowired VoucherMetrics voucherMetrics;
    @Autowired TransactionTemplate transactionTemplate;

    @BeforeEach
    void setup() {
        cleanup();
        jdbc.update("INSERT INTO tb_voucher(id,title,stock,stock_bucket_count,status,begin_time,end_time,expire_seconds) "
                + "VALUES (?, 'retry-cleanup-race-it', 0, ?, 1, '2020-01-01', '2099-12-31', 600)", VOUCHER, BUCKETS);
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
        pendingOrderTracker.flushNow();
        rabbitAdmin.purgeQueue(RabbitMqConfig.ORDER_RETRY_5S_QUEUE, false);
        rabbitAdmin.purgeQueue(RabbitMqConfig.ORDER_RETRY_30S_QUEUE, false);
        rabbitAdmin.purgeQueue(RabbitMqConfig.ORDER_DELAY_QUEUE, false);
        rabbitAdmin.purgeQueue(RabbitMqConfig.ORDER_DLQ_QUEUE, false);
        rabbitAdmin.purgeQueue(RabbitMqConfig.ORDER_TIMEOUT_DLQ, false);
        waitAllQueuesClean(15);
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

    private void preDeductWithPending(long orderId, long userId, long tsEpochMs) {
        Long code = redis.execute(
                SECKILL_SCRIPT,
                Arrays.asList(
                        "seckill:stock:" + VOUCHER,
                        "seckill:order:" + VOUCHER,
                        PendingOrderTracker.pendingKey(VOUCHER),
                        PendingOrderTracker.reconcileFenceKey(VOUCHER)
                ),
                Long.toString(userId),
                Long.toString(orderId),
                Long.toString(tsEpochMs)
        );
        Assertions.assertEquals(0L, code, "seckill.lua 预扣必须返回 0");
    }

    private void waitAllQueuesClean(int seconds) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        while (System.nanoTime() < deadline) {
            RabbitQueueInspector.QueueAuditSnapshot snap = rabbitQueueInspector.inspect();
            if (snap.amqpVerified() && snap.managementVerified() && snap.allSixTotal() == 0) {
                return;
            }
            sleep(150);
        }
    }

    private void waitCondition(int seconds, java.util.function.BooleanSupplier cond) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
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

    private int dbActiveOrders() {
        Integer c = jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status IN (0,1,2)",
                Integer.class, VOUCHER);
        return c != null ? c : 0;
    }

    private int dbStock() {
        Integer s = jdbc.queryForObject(
                "SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket WHERE voucher_id=?",
                Integer.class, VOUCHER);
        return s != null ? s : 0;
    }

    private SeckillPendingRecoveryTask newCustomRecoveryTask(
            VoucherOrderMapper customOrderMapper,
            RabbitTemplate customRabbitTemplate,
            RabbitQueueInspector customInspector
    ) {
        SeckillPendingRecoveryTask task = new SeckillPendingRecoveryTask(
                voucherMapper,
                customOrderMapper,
                redis,
                customRabbitTemplate,
                customInspector,
                redissonClient,
                voucherMetrics,
                transactionTemplate
        );
        ReflectionTestUtils.setField(task, "enabled", true);
        ReflectionTestUtils.setField(task, "graceMs", 3000L);
        ReflectionTestUtils.setField(task, "batchSize", 200);
        ReflectionTestUtils.setField(task, "maxRetries", 5);
        ReflectionTestUtils.setField(task, "retryBackoffMs", 3000L);
        ReflectionTestUtils.setField(task, "requireManagementUnackedCheck", true);
        ReflectionTestUtils.setField(task, "orderQueueShards", 4);
        return task;
    }

    @Test
    @DisplayName("1. 复现 Exp B 根因：恢复任务递增 retry 后迟到 Confirm ACK 清理，必须同步清空 pending 与 retry")
    void confirmAckFlushAfterRecoveryIncrementClearsBothPendingAndRetry() {
        long orderId = 993100000001L;
        long userId = 661001L;
        long oldTs = 1_000_000L;
        String pendingKey = PendingOrderTracker.pendingKey(VOUCHER);
        String retryKey = PendingOrderTracker.pendingRetryKey(VOUCHER);
        String member = PendingOrderTracker.member(orderId, userId);

        preDeductWithPending(orderId, userId, oldTs);

        // 步骤 1：恢复任务先扫到未落库 pending，重投 MQ、递增 retry=1 并延后 pending 时间戳
        SeckillPendingRecoveryTask.RecoveryStats stats = pendingRecoveryTask.recoverVoucherOnce(VOUCHER, oldTs + 1000L);
        Assertions.assertEquals(1, stats.republished());
        Assertions.assertEquals("1", redis.opsForHash().get(retryKey, member), "恢复重投后应存在 retry=1");

        // 步骤 2：紧接着原下单请求的 ConfirmCallback ACK 到达并刷新 PendingOrderTracker
        pendingOrderTracker.markConfirmed(VOUCHER, member);
        pendingOrderTracker.flushNow();

        // 步骤 3：等待消费者落库完成
        waitCondition(10, () -> dbActiveOrders() == 1);
        waitAllQueuesClean(10);

        Assertions.assertEquals(1, dbActiveOrders(), "MySQL 应精确落库 1 笔有效订单");
        Assertions.assertEquals(INITIAL_STOCK - 1, dbStock(), "DB 分桶库存应守恒");
        Assertions.assertEquals(String.valueOf(INITIAL_STOCK - 1), redis.opsForValue().get("seckill:stock:" + VOUCHER));
        Assertions.assertEquals(0L, redis.opsForHash().size(pendingKey), "pending 应清空");
        Assertions.assertEquals(0L, redis.opsForHash().size(retryKey),
                "Confirm ACK 清理 pending 时必须同步清掉对应 retry 计数，不能残留 7 天");
    }

    @Test
    @DisplayName("2. 反向交错（Branch C）：恢复任务 HSCAN 之后、写入退避之前 Confirm ACK 先清理，绝不复活 pending 或泄露 retry")
    void confirmAckDuringRecoveryScanDoesNotResurrectPendingOrRetry() {
        long orderId = 993100000002L;
        long userId = 661002L;
        long oldTs = 1_000_000L;
        String pendingKey = PendingOrderTracker.pendingKey(VOUCHER);
        String retryKey = PendingOrderTracker.pendingRetryKey(VOUCHER);
        String member = PendingOrderTracker.member(orderId, userId);

        preDeductWithPending(orderId, userId, oldTs);

        // 确定性注入交错：当恢复任务在 HSCAN 之后调用 selectIdAndStatusByIds 时，先让 Confirm ACK 完成清理
        VoucherOrderMapper hookedMapper = Mockito.spy(voucherOrderMapper);
        Mockito.doAnswer(inv -> {
            pendingOrderTracker.markConfirmed(VOUCHER, member);
            pendingOrderTracker.flushNow();
            return List.of();
        }).when(hookedMapper).selectIdAndStatusByIds(Mockito.anyList());

        RabbitTemplate mockRabbit = Mockito.mock(RabbitTemplate.class);
        SeckillPendingRecoveryTask hookedTask = newCustomRecoveryTask(hookedMapper, mockRabbit, rabbitQueueInspector);

        SeckillPendingRecoveryTask.RecoveryStats stats = hookedTask.recoverVoucherOnce(VOUCHER, oldTs + 1000L);

        Assertions.assertEquals(0L, redis.opsForHash().size(pendingKey),
                "已被 Confirm ACK 清理的 pending 绝不可被恢复任务 HSET 复活");
        Assertions.assertEquals(0L, redis.opsForHash().size(retryKey),
                "已被 Confirm ACK 清理的记录绝不可被恢复任务写入孤立 retry 计数");
        Assertions.assertEquals(0, stats.republished(), "确认已清理的记录无需再次重投 MQ");
        Mockito.verifyNoInteractions(mockRabbit);
    }

    @Test
    @DisplayName("3. 反向交错（Branch D MQ 护栏延后）：MQ 巡检期间 Confirm ACK 先清理，绝不复活 pending 或遗留 retry")
    void confirmAckDuringMqGuardInspectDoesNotResurrectPendingOrLeakRetry() {
        long orderId = 993100000003L;
        long userId = 661003L;
        long oldTs = 1_000_000L;
        String pendingKey = PendingOrderTracker.pendingKey(VOUCHER);
        String retryKey = PendingOrderTracker.pendingRetryKey(VOUCHER);
        String member = PendingOrderTracker.member(orderId, userId);

        preDeductWithPending(orderId, userId, oldTs);
        // 预设已达 maxRetries=5，确保恢复任务进入 Branch D 的 MQ 积压护栏分支
        redis.opsForHash().put(retryKey, member, "5");

        RabbitQueueInspector hookedInspector = Mockito.mock(RabbitQueueInspector.class);
        Mockito.when(hookedInspector.inspect()).thenAnswer(inv -> {
            // 巡检期间 Confirm ACK 先一步清理了 pending 与 retry
            pendingOrderTracker.markConfirmed(VOUCHER, member);
            pendingOrderTracker.flushNow();
            return new RabbitQueueInspector.QueueAuditSnapshot(true, true, 1, 0, 1, 0, java.util.Map.of(), null);
        });

        SeckillPendingRecoveryTask hookedTask = newCustomRecoveryTask(voucherOrderMapper, rabbitTemplate, hookedInspector);
        SeckillPendingRecoveryTask.RecoveryStats stats = hookedTask.recoverVoucherOnce(VOUCHER, oldTs + 1000L);

        Assertions.assertEquals(0L, redis.opsForHash().size(pendingKey),
                "MQ 护栏延后分支不得复活已被 Confirm ACK 清理的 pending");
        Assertions.assertEquals(0L, redis.opsForHash().size(retryKey),
                "已确认清理的记录不得残留 retry=5");
        Assertions.assertEquals(0, stats.deferred(), "已被 Confirm ACK 清理的记录不应再计为延后补偿");
    }

    @Test
    @DisplayName("4. 不误删有效重试：清理已确认订单时，同券未确认且仍在重试中的有效记录完好无损并可继续恢复成单")
    void confirmAckFlushNeverDeletesUnrelatedActiveRetries() {
        long confirmedOrderId = 993100000004L;
        long confirmedUserId = 661004L;
        long activeOrderId = 993100000005L;
        long activeUserId = 661005L;
        long oldTs = 1_000_000L;
        String pendingKey = PendingOrderTracker.pendingKey(VOUCHER);
        String retryKey = PendingOrderTracker.pendingRetryKey(VOUCHER);
        String confirmedMember = PendingOrderTracker.member(confirmedOrderId, confirmedUserId);
        String activeMember = PendingOrderTracker.member(activeOrderId, activeUserId);

        preDeductWithPending(confirmedOrderId, confirmedUserId, oldTs);
        preDeductWithPending(activeOrderId, activeUserId, oldTs);
        redis.opsForHash().put(retryKey, confirmedMember, "1");
        redis.opsForHash().put(retryKey, activeMember, "3");

        // 仅 confirmedMember 收到 Confirm ACK，activeMember 尚未收到 ACK 仍需恢复
        pendingOrderTracker.markConfirmed(VOUCHER, confirmedMember);
        pendingOrderTracker.flushNow();

        Assertions.assertNull(redis.opsForHash().get(pendingKey, confirmedMember), "已确认单 pending 应删除");
        Assertions.assertNull(redis.opsForHash().get(retryKey, confirmedMember), "已确认单 retry 应同步删除");
        Assertions.assertNotNull(redis.opsForHash().get(pendingKey, activeMember), "未确认有效单 pending 绝不可被误删");
        Assertions.assertEquals("3", redis.opsForHash().get(retryKey, activeMember), "未确认有效单 retry 计数绝不可被误删");

        // 验证 activeMember 后续仍可正常被恢复任务递增至 4、重投落库并最终清零
        SeckillPendingRecoveryTask.RecoveryStats r1 = pendingRecoveryTask.recoverVoucherOnce(VOUCHER, oldTs + 1000L);
        Assertions.assertEquals(1, r1.republished());
        Assertions.assertEquals("4", redis.opsForHash().get(retryKey, activeMember), "有效单 retry 应正常从 3 递增为 4");

        waitCondition(10, () -> dbActiveOrders() == 1);
        waitAllQueuesClean(10);

        SeckillPendingRecoveryTask.RecoveryStats r2 = pendingRecoveryTask.recoverVoucherOnce(VOUCHER, Long.MAX_VALUE);
        Assertions.assertEquals(1, r2.alreadyCommittedCleared());
        Assertions.assertEquals(0L, redis.opsForHash().size(pendingKey));
        Assertions.assertEquals(0L, redis.opsForHash().size(retryKey));
    }

    @Test
    @DisplayName("5. Redis 失败可恢复：Confirm flush 瞬时失败自动放回重试双清；队列丢失时恢复任务查库兜底双清")
    @SuppressWarnings("unchecked")
    void redisFailureDuringConfirmFlushRequeuesAndRecoversCleanly() {
        long orderId1 = 993100000006L;
        long userId1 = 661006L;
        long orderId2 = 993100000007L;
        long userId2 = 661007L;
        long oldTs = 1_000_000L;
        String pendingKey = PendingOrderTracker.pendingKey(VOUCHER);
        String retryKey = PendingOrderTracker.pendingRetryKey(VOUCHER);
        String m1 = PendingOrderTracker.member(orderId1, userId1);
        String m2 = PendingOrderTracker.member(orderId2, userId2);

        preDeductWithPending(orderId1, userId1, oldTs);
        redis.opsForHash().put(retryKey, m1, "2");

        // 场景 A：首次 flush 触发 Redis 连接异常，必须放回队列并在 Redis 恢复后双清 pending + retry
        AtomicBoolean failNextWrite = new AtomicBoolean(false);
        AtomicInteger injectedFailures = new AtomicInteger(0);
        StringRedisTemplate spyRedis = Mockito.spy(redis);
        HashOperations<String, Object, Object> realHashOps = redis.opsForHash();
        HashOperations<String, Object, Object> spyHashOps = Mockito.spy(realHashOps);
        Mockito.doAnswer(inv -> {
            if (failNextWrite.compareAndSet(true, false)) {
                injectedFailures.incrementAndGet();
                throw new RedisConnectionFailureException("simulated transient Redis failure (execute)");
            }
            return inv.callRealMethod();
        }).when(spyRedis).execute(Mockito.any(RedisScript.class), Mockito.anyList(), Mockito.any(Object[].class));
        Mockito.doAnswer(inv -> {
            if (failNextWrite.compareAndSet(true, false)) {
                injectedFailures.incrementAndGet();
                throw new RedisConnectionFailureException("simulated transient Redis failure (hdel)");
            }
            return inv.callRealMethod();
        }).when(spyHashOps).delete(Mockito.anyString(), Mockito.any(Object[].class));
        Mockito.doReturn(spyHashOps).when(spyRedis).opsForHash();

        PendingOrderTracker isolatedTracker = new PendingOrderTracker(spyRedis);
        try {
            failNextWrite.set(true);
            isolatedTracker.markConfirmed(VOUCHER, m1);
            isolatedTracker.flushNow();

            Assertions.assertEquals(1, injectedFailures.get(), "必须实际命中一次注入的 Redis 写入异常");
            // 无论后台定时器是否已跑第二次，主动再刷一次确保恢复成功
            isolatedTracker.flushNow();

            Assertions.assertNull(redis.opsForHash().get(pendingKey, m1), "Redis 恢复后重试 flush 应清空 pending");
            Assertions.assertNull(redis.opsForHash().get(retryKey, m1), "Redis 恢复后重试 flush 应同步清空 retry");
        } finally {
            isolatedTracker.destroy();
        }

        // 场景 B：模拟内存队列丢失（如进程重启），订单已落库，恢复任务查库兜底原子双清 pending + retry
        preDeductWithPending(orderId2, userId2, oldTs);
        redis.opsForHash().put(retryKey, m2, "2");
        jdbc.update("INSERT INTO tb_voucher_order(id, user_id, voucher_id, stock_bucket_id, status) VALUES (?, ?, ?, 0, 0)",
                orderId2, userId2, VOUCHER);

        SeckillPendingRecoveryTask.RecoveryStats fallbackStats = pendingRecoveryTask.recoverVoucherOnce(VOUCHER, oldTs + 1000L);
        Assertions.assertEquals(1, fallbackStats.alreadyCommittedCleared());
        Assertions.assertEquals(0L, redis.opsForHash().size(pendingKey));
        Assertions.assertEquals(0L, redis.opsForHash().size(retryKey));
    }

    @Test
    @DisplayName("6. 重复调用幂等 + 真实多线程并发交错压测：Confirm ACK 与恢复扫描并发交错终态 pending=0 且 retry=0")
    void duplicateConfirmCallsAreIdempotentAndConcurrentStressLeavesZeroLeak() throws Exception {
        long oldTs = 1_000_000L;
        String pendingKey = PendingOrderTracker.pendingKey(VOUCHER);
        String retryKey = PendingOrderTracker.pendingRetryKey(VOUCHER);

        // 6A：重复调用幂等（且不误伤同券另一条未确认单）
        String mDup = PendingOrderTracker.member(993100000010L, 661010L);
        String mKeep = PendingOrderTracker.member(993100000011L, 661011L);
        preDeductWithPending(993100000010L, 661010L, oldTs);
        preDeductWithPending(993100000011L, 661011L, oldTs);
        redis.opsForHash().put(retryKey, mDup, "1");
        redis.opsForHash().put(retryKey, mKeep, "2");

        for (int i = 0; i < 3; i++) {
            pendingOrderTracker.markConfirmed(VOUCHER, mDup);
            pendingOrderTracker.flushNow();
        }
        Assertions.assertNull(redis.opsForHash().get(pendingKey, mDup));
        Assertions.assertNull(redis.opsForHash().get(retryKey, mDup));
        Assertions.assertNotNull(redis.opsForHash().get(pendingKey, mKeep));
        Assertions.assertEquals("2", redis.opsForHash().get(retryKey, mKeep));
        redis.opsForHash().delete(pendingKey, mKeep);
        redis.opsForHash().delete(retryKey, mKeep);

        // 6B：真实多线程并发交错压测（60 笔订单在真实 Redis 上同时执行 Confirm flush 与恢复扫描）
        int total = 60;
        List<String> members = new ArrayList<>(total);
        for (int i = 0; i < total; i++) {
            long oid = 993100001000L + i;
            long uid = 662000L + i;
            preDeductWithPending(oid, uid, oldTs);
            members.add(PendingOrderTracker.member(oid, uid));
        }

        RabbitTemplate noopRabbit = Mockito.mock(RabbitTemplate.class);
        SeckillPendingRecoveryTask stressRecoveryTask = newCustomRecoveryTask(voucherOrderMapper, noopRabbit, rabbitQueueInspector);
        ReflectionTestUtils.setField(stressRecoveryTask, "retryBackoffMs", 0L);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch startGate = new CountDownLatch(1);
        AtomicBoolean ackFinished = new AtomicBoolean(false);
        try {
            Future<?> ackFuture = pool.submit(() -> {
                await(startGate);
                for (int i = 0; i < members.size(); i++) {
                    pendingOrderTracker.markConfirmed(VOUCHER, members.get(i));
                    if (i % 3 == 0) {
                        pendingOrderTracker.flushNow();
                    }
                    sleep(1);
                }
                pendingOrderTracker.flushNow();
                ackFinished.set(true);
            });

            Future<?> recFuture = pool.submit(() -> {
                await(startGate);
                int rounds = 0;
                while (!ackFinished.get() || rounds < 3) {
                    stressRecoveryTask.recoverVoucherOnce(VOUCHER, Long.MAX_VALUE);
                    rounds++;
                    if (ackFinished.get() && rounds >= 3) {
                        break;
                    }
                }
            });

            startGate.countDown();
            ackFuture.get(15, TimeUnit.SECONDS);
            recFuture.get(15, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        Assertions.assertEquals(0L, redis.opsForHash().size(pendingKey),
                "并发交错结束后 pending 必须严格归零（无复活）");
        Assertions.assertEquals(0L, redis.opsForHash().size(retryKey),
                "并发交错结束后 retry 必须严格归零（无残留）");
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
