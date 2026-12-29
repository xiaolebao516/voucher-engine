package com.engine.voucher;

import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.service.VoucherOrderService;
import com.engine.voucher.task.RedisRefundRelayTask;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;

/** 使用隔离的测试数据库与真实 Redis；mock 扫描器，避免后台竞争干扰事务和脚本断言。 */
@SpringBootTest(properties = {
        "seckill.refund-relay.enabled=false",
        "seckill.cache-refresh.enabled=false",
        "seckill.pending-recovery.enabled=false",
        "seckill.reconcile.enabled=false"
})
class RedisRefundOutboxTest {
    private static final long VOUCHER = 8600000001L;
    private static final long ORDER = 8600000002L;
    private static final long USER = 8600000003L;
    private static final String STOCK = "seckill:stock:" + VOUCHER;
    private static final String USERS = "seckill:order:" + VOUCHER;
    private static final String REFUNDED = "seckill:refund:" + VOUCHER;
    private static final DefaultRedisScript<Long> SCRIPT =
            LuaScripts.loadLong("lua/seckill_refund_outbox.lua");

    @Autowired JdbcTemplate jdbc;
    @Autowired StringRedisTemplate redis;
    @Autowired VoucherOrderService orders;
    @Autowired TransactionTemplate tx;
    @MockBean RedisRefundRelayTask refundRelay;

    @BeforeEach
    void init() {
        cleanup();
        jdbc.update("INSERT INTO tb_voucher(id,title,stock,stock_bucket_count,status,begin_time,end_time) VALUES (?, 'refund-test',0,0,1,'2020-01-01','2099-12-31')", VOUCHER);
        jdbc.update("INSERT INTO tb_voucher_order(id,user_id,voucher_id,status) VALUES (?,?,?,0)", ORDER, USER, VOUCHER);
        redis.opsForValue().set(STOCK, "0");
        redis.opsForSet().add(USERS, Long.toString(USER));
    }

    @AfterEach
    void cleanup() {
        jdbc.update("DELETE FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND biz_id=?", Long.toString(ORDER));
        jdbc.update("DELETE FROM tb_voucher_order WHERE id=? AND voucher_id=?", ORDER, VOUCHER);
        jdbc.update("DELETE FROM tb_voucher WHERE id=?", VOUCHER);
        redis.delete(List.of(STOCK, USERS, REFUNDED, "voucher:detail:" + VOUCHER));
    }

    private int outboxCount() {
        return jdbc.queryForObject("SELECT COUNT(*) FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND biz_id=?", Integer.class, Long.toString(ORDER));
    }

    private int stockInDb() {
        return jdbc.queryForObject("SELECT stock FROM tb_voucher WHERE id=?", Integer.class, VOUCHER);
    }

    private int orderStatus() {
        return jdbc.queryForObject("SELECT status FROM tb_voucher_order WHERE id=?", Integer.class, ORDER);
    }

    private Long executeRefund() {
        return redis.execute(SCRIPT, List.of(STOCK, USERS, REFUNDED),
                Long.toString(USER), Long.toString(ORDER));
    }

    @Test
    void refundAndOutboxCommitTogetherAndDuplicateDoesNotCreateAnotherTask() {
        Assertions.assertTrue(orders.refundOrderAndEnqueueRedis(ORDER, VOUCHER));
        Assertions.assertFalse(orders.refundOrderAndEnqueueRedis(ORDER, VOUCHER));
        Assertions.assertEquals(3, orderStatus());
        Assertions.assertEquals(1, stockInDb());
        Assertions.assertEquals(1, outboxCount());
        Assertions.assertEquals(0, jdbc.queryForObject(
                "SELECT status FROM tb_local_message WHERE biz_type='REDIS_REFUND' AND biz_id=?",
                Integer.class, Long.toString(ORDER)));
        Assertions.assertEquals("0", redis.opsForValue().get(STOCK));
    }

    @Test
    void rollbackRevertsOrderStockAndOutboxTogether() {
        tx.executeWithoutResult(status -> {
            Assertions.assertTrue(orders.refundOrderAndEnqueueRedis(ORDER, VOUCHER));
            Assertions.assertEquals(1, outboxCount());
            status.setRollbackOnly();
        });
        Assertions.assertEquals(0, orderStatus());
        Assertions.assertEquals(0, stockInDb());
        Assertions.assertEquals(0, outboxCount());
        Assertions.assertEquals("0", redis.opsForValue().get(STOCK));
    }

    @Test
    void replayDoesNotRefundTwiceOrRemoveANewMembership() {
        Assertions.assertEquals(1L, executeRefund());
        Assertions.assertEquals("1", redis.opsForValue().get(STOCK));
        Assertions.assertFalse(Boolean.TRUE.equals(redis.opsForSet().isMember(USERS, Long.toString(USER))));
        // 模拟同一用户的新预扣记录：旧任务重放不能移除新成员。
        redis.opsForSet().add(USERS, Long.toString(USER));
        Assertions.assertEquals(0L, executeRefund());
        Assertions.assertEquals("1", redis.opsForValue().get(STOCK));
        Assertions.assertTrue(Boolean.TRUE.equals(redis.opsForSet().isMember(USERS, Long.toString(USER))));
    }

    @Test
    void missingStockOrMembershipDoesNotCreateStockOrMarkSuccess() {
        redis.delete(STOCK);
        Assertions.assertEquals(2L, executeRefund());
        Assertions.assertFalse(Boolean.TRUE.equals(redis.hasKey(STOCK)));
        Assertions.assertFalse(Boolean.TRUE.equals(redis.opsForSet().isMember(REFUNDED, Long.toString(ORDER))));
        redis.opsForValue().set(STOCK, "0");
        redis.delete(USERS);
        Assertions.assertEquals(3L, executeRefund());
        Assertions.assertEquals("0", redis.opsForValue().get(STOCK));
        Assertions.assertFalse(Boolean.TRUE.equals(redis.opsForSet().isMember(REFUNDED, Long.toString(ORDER))));
    }
}
