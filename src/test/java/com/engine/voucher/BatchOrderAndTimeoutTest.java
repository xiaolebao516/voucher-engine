package com.engine.voucher;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import cn.hutool.json.JSONUtil;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.mq.OrderCreateConsumer;
import com.engine.voucher.task.OrderTimeoutScanTask;
import com.engine.voucher.task.RedisRefundRelayTask;
import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;

/**
 * P0 核心能力集成测试：
 * 1. 混合冲突批处理（新单 + 重复 orderId + 同用户重复下单 uk_user_voucher）零超卖、精确补偿 Redis；
 * 2. 分桶回退批处理（首选桶为空时一次性重分配，零死锁、零超卖）；
 * 3. OrderTimeoutScanTask 批量超时退库 + RedisRefundRelayTask Pipeline 批量回补。
 */
@SpringBootTest(properties = {
        "seckill.rate-limit.enabled=false",
        "seckill.timeout-scan.enabled=false",
        "seckill.refund-relay.enabled=false",
        "seckill.pending-recovery.enabled=false",
        "seckill.reconcile.enabled=false",
        "seckill.cache-refresh.enabled=false"
})
class BatchOrderAndTimeoutTest {

    private static final long VOUCHER = 8800000001L;
    private static final int BUCKETS = 4;
    private static final int STOCK = 20;

    @Autowired JdbcTemplate jdbc;
    @Autowired StringRedisTemplate redis;
    @Autowired RabbitTemplate rabbitTemplate;
    @Autowired RabbitAdmin rabbitAdmin;
    @Autowired OrderTimeoutScanTask timeoutScanTask;
    @Autowired RedisRefundRelayTask refundRelayTask;
    @SpyBean OrderCreateConsumer orderCreateConsumer;

    @BeforeEach
    void init() {
        cleanup();
        jdbc.update("INSERT INTO tb_voucher(id,title,stock,stock_bucket_count,status,begin_time,end_time,expire_seconds) "
                + "VALUES (?, 'p0-batch-test',0,?,1,'2020-01-01','2099-12-31',60)", VOUCHER, BUCKETS);
        // 桶 0 故意置 0，验证首选桶为空时的批量换桶
        jdbc.update("INSERT INTO tb_voucher_stock_bucket(voucher_id,bucket_id,stock) VALUES (?,0,0)", VOUCHER);
        jdbc.update("INSERT INTO tb_voucher_stock_bucket(voucher_id,bucket_id,stock) VALUES (?,1,7)", VOUCHER);
        jdbc.update("INSERT INTO tb_voucher_stock_bucket(voucher_id,bucket_id,stock) VALUES (?,2,7)", VOUCHER);
        jdbc.update("INSERT INTO tb_voucher_stock_bucket(voucher_id,bucket_id,stock) VALUES (?,3,6)", VOUCHER);
        redis.opsForValue().set("seckill:stock:" + VOUCHER, String.valueOf(STOCK));
        redis.delete(List.of("seckill:order:" + VOUCHER, "seckill:refund:" + VOUCHER));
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
                "seckill:comp:8800000103",
                "seckill:comp:8800000104"
        ));
    }

    private int dbStock() {
        return jdbc.queryForObject(
                "SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket WHERE voucher_id=?",
                Integer.class, VOUCHER);
    }

    private void waitQueueDrained(int seconds) {
        long deadline = System.currentTimeMillis() + seconds * 1000L;
        while (System.currentTimeMillis() < deadline) {
            QueueInformation info = rabbitAdmin.getQueueInfo(RabbitMqConfig.ORDER_CREATE_QUEUE);
            if (info != null && info.getMessageCount() == 0) {
                return;
            }
            sleep(100);
        }
    }

    @Test
    @DisplayName("混合冲突批次（新单+重投orderId+重复userId）与空桶回退：零超卖且精准补偿Redis")
    void mixedConflictAndEmptyBucketFallback() throws Exception {
        // 模拟 Redis 已预扣 3 次（含 1 次重复用户下单的异常穿透）
        redis.opsForValue().set("seckill:stock:" + VOUCHER, String.valueOf(STOCK - 3));

        Logger consumerLogger = (Logger) LoggerFactory.getLogger(OrderCreateConsumer.class);
        ConcurrentLinkedQueue<String> fallbackLogs = new ConcurrentLinkedQueue<>();
        AppenderBase<ILoggingEvent> appender = new AppenderBase<>() {
            @Override
            protected void append(ILoggingEvent event) {
                String message = event.getFormattedMessage();
                if (message != null && message.contains("批量落库回退至逐单处理")) {
                    fallbackLogs.add(message);
                }
            }
        };
        CountDownLatch completed = new CountDownLatch(4);
        ConcurrentLinkedQueue<Long> completedIds = new ConcurrentLinkedQueue<>();
        doAnswer(invocation -> {
            List<Message> messages = invocation.getArgument(0);
            // Completion is recorded only after the real listener returns,
            // including its compensation and manual ACK. Ready=0 is not sufficient.
            Object result = invocation.callRealMethod();
            for (Message message : messages) {
                var body = JSONUtil.parseObj(new String(message.getBody(), StandardCharsets.UTF_8));
                if (Long.valueOf(VOUCHER).equals(body.getLong("voucherId"))) {
                    completedIds.add(body.getLong("orderId"));
                    completed.countDown();
                }
            }
            return result;
        }).when(orderCreateConsumer).handleOrderCreateBatch(anyList(), any(Channel.class));
        appender.start();
        consumerLogger.addAppender(appender);
        try {
            // 1. 合法新单（userId=8000 首选空桶 0，触发回退分配）
            sendCreate(8800000101L, 8000L);
            // 2. 合法新单（userId=8004 首选空桶 0）
            sendCreate(8800000102L, 8004L);
            // 3. 与 8800000101 相同 orderId 的重投消息（应幂等跳过，不补偿 Redis）
            sendCreate(8800000101L, 8000L);
            // 4. 与 userId=8000 相同用户、不同 orderId 的重复下单（应触发 uk_user_voucher 并补偿 Redis +1）
            sendCreate(8800000103L, 8000L);

            Assertions.assertTrue(completed.await(20, TimeUnit.SECONDS),
                    "未观察到四条测试消息的真实消费者调用完成，不能判定批路径");
            Assertions.assertEquals(List.of(8800000101L, 8800000101L, 8800000102L, 8800000103L),
                    completedIds.stream().sorted().toList(), "完成的消息必须对应本次四条输入");

            Integer orderCount = jdbc.queryForObject(
                    "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?", Integer.class, VOUCHER);
            Assertions.assertEquals(2, orderCount, "只应落库 2 笔不重复用户的有效订单");
            Assertions.assertEquals(STOCK - 2, dbStock(), "DB 总库存应精确扣减 2");
            Assertions.assertEquals(String.valueOf(STOCK - 2), redis.opsForValue().get("seckill:stock:" + VOUCHER),
                    "重复用户下单应补偿 1 张 Redis 库存，重投消息不得误补偿");
            Assertions.assertTrue(fallbackLogs.isEmpty(),
                    "首选桶为空且其余桶有库存时不得回退至逐单处理");
            // This async test covers completion and absence of single fallback.
            // The deterministic multi-order batch assertion lives in
            // OrderCreateConsumerFallbackBatchTest; broker grouping may vary.
        } finally {
            consumerLogger.detachAppender(appender);
            appender.stop();
        }
    }

    @Test
    @DisplayName("P0 超时扫表批量退库 + Redis Pipeline 批量回补：DB 与 Redis 全量守恒")
    void batchTimeoutScanAndPipelinedRedisRefund() {
        int n = 10;
        // 模拟 10 笔已过期（120s 前创建，expire_seconds=60）的待核销订单
        jdbc.update("UPDATE tb_voucher_stock_bucket SET stock = 0 WHERE voucher_id = ? AND bucket_id = 1", VOUCHER);
        jdbc.update("UPDATE tb_voucher_stock_bucket SET stock = 4 WHERE voucher_id = ? AND bucket_id = 2", VOUCHER);
        redis.opsForValue().set("seckill:stock:" + VOUCHER, String.valueOf(STOCK - n));

        for (int i = 0; i < n; i++) {
            long orderId = 8800000200L + i;
            long userId = 9000L + i;
            int bucket = i < 7 ? 1 : 2;
            jdbc.update("INSERT INTO tb_voucher_order(id,user_id,voucher_id,stock_bucket_id,status,create_time) "
                            + "VALUES (?,?,?,?,0,DATE_SUB(NOW(), INTERVAL 120 SECOND))",
                    orderId, userId, VOUCHER, bucket);
            redis.opsForSet().add("seckill:order:" + VOUCHER, String.valueOf(userId));
        }

        int scanned = timeoutScanTask.processOneBatch();
        Assertions.assertEquals(n, scanned);
        Assertions.assertEquals(STOCK, dbStock(), "DB 桶库存应全额退回");
        Assertions.assertEquals(n, jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status=3", Integer.class, VOUCHER));

        int relayed = refundRelayTask.relayOneBatch();
        Assertions.assertEquals(n, relayed);
        Assertions.assertEquals(String.valueOf(STOCK), redis.opsForValue().get("seckill:stock:" + VOUCHER),
                "Redis 库存应通过 Pipeline 批量全额回补");
        Assertions.assertEquals(0L, redis.opsForSet().size("seckill:order:" + VOUCHER));
        Assertions.assertEquals((long) n, redis.opsForSet().size("seckill:refund:" + VOUCHER));
    }

    private void sendCreate(long orderId, long userId) {
        String json = JSONUtil.toJsonStr(Map.of(
                "orderId", orderId,
                "userId", userId,
                "voucherId", VOUCHER
        ));
        rabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE,
                RabbitMqConfig.ORDER_CREATE_ROUTING_KEY, json);
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
