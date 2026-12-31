package com.engine.voucher;

import cn.hutool.json.JSONUtil;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.service.VoucherOrderService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * 同步 DB 路径与异步 MQ 路径混跑。
 *
 * P0 更新：异步消费者已移除 tb_mq_consume_log 写入，改由 tb_voucher_order 主键 + uk_user_voucher 兜底幂等。
 */
@SpringBootTest(properties = "seckill.rate-limit.enabled=false")
class MixedPathSeckillTest {

    private static final long VOUCHER = 8400000001L;
    private static final int BUCKETS = 4;
    private static final int STOCK = 100;

    @Autowired JdbcTemplate jdbc;
    @Autowired VoucherOrderService orders;
    @Autowired StringRedisTemplate redis;
    @Autowired RabbitTemplate rabbitTemplate;
    @Autowired RabbitAdmin rabbitAdmin;

    @BeforeEach
    void init() {
        cleanup();
        jdbc.update("INSERT INTO tb_voucher(id,title,stock,stock_bucket_count,status,begin_time,end_time) "
                + "VALUES (?, 'mixed-path-test',0,?,1,'2020-01-01','2099-12-31')", VOUCHER, BUCKETS);
        for (int i = 0; i < BUCKETS; i++) {
            jdbc.update("INSERT INTO tb_voucher_stock_bucket(voucher_id,bucket_id,stock) VALUES (?,?,?)",
                    VOUCHER, i, STOCK / BUCKETS);
        }
        redis.opsForValue().set("seckill:stock:" + VOUCHER, String.valueOf(STOCK));
        redis.delete("seckill:order:" + VOUCHER);
    }

    @AfterEach
    void cleanup() {
        waitQueueDrained(20);
        purgeRetryQueues();
        jdbc.update("DELETE l FROM tb_local_message l JOIN tb_voucher_order o "
                + "ON l.biz_id=CAST(o.id AS CHAR) WHERE o.voucher_id=?", VOUCHER);
        jdbc.update("DELETE m FROM tb_mq_consume_log m JOIN tb_voucher_order o "
                + "ON m.msg_id=CAST(o.id AS CHAR) WHERE o.voucher_id=?", VOUCHER);
        jdbc.update("DELETE FROM tb_voucher_order WHERE voucher_id=?", VOUCHER);
        jdbc.update("DELETE FROM tb_voucher_stock_bucket WHERE voucher_id=?", VOUCHER);
        jdbc.update("DELETE FROM tb_voucher WHERE id=?", VOUCHER);
        redis.delete(List.of("seckill:stock:" + VOUCHER, "seckill:order:" + VOUCHER,
                "voucher:detail:" + VOUCHER));
    }

    private int dbStock() {
        return jdbc.queryForObject(
                "SELECT COALESCE(SUM(stock),0) FROM tb_voucher_stock_bucket WHERE voucher_id=?",
                Integer.class, VOUCHER);
    }

    private int orderCount() {
        return jdbc.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?",
                Integer.class, VOUCHER);
    }

    private void waitQueueDrained(int seconds) {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(seconds);
        while (System.nanoTime() < deadline) {
            QueueInformation info = rabbitAdmin.getQueueInfo(RabbitMqConfig.ORDER_CREATE_QUEUE);
            if (info != null && info.getMessageCount() == 0) {
                return;
            }
            sleep(100);
        }
    }

    private void purgeRetryQueues() {
        for (String q : new String[]{RabbitMqConfig.ORDER_RETRY_5S_QUEUE,
                RabbitMqConfig.ORDER_RETRY_30S_QUEUE}) {
            rabbitAdmin.purgeQueue(q, false);
        }
    }

    @Test
    @DisplayName("同一用户并发同步+异步混跑：只落一单、无异常、库存不超卖")
    void sameUserMixedSyncAsync() throws Exception {
        long userId = 8500L;
        int perPath = 12;
        int threads = perPath * 2;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<String>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            boolean sync = i % 2 == 0;
            futures.add(pool.submit(() -> {
                start.await();
                return sync ? orders.seckillByDb(VOUCHER, userId)
                        : orders.seckillByRedis(VOUCHER, userId);
            }));
        }
        start.countDown();

        for (Future<String> f : futures) {
            String res;
            try {
                res = f.get(60, TimeUnit.SECONDS);
            } catch (ExecutionException e) {
                Assertions.fail("同步/异步路径不应向调用方抛异常（否则就是 HTTP 500）: " + e.getCause());
                return;
            }
            Assertions.assertNotNull(res);
            Assertions.assertFalse(res.contains("系统异常"), "出现非预期系统异常返回: " + res);
        }
        pool.shutdown();

        waitQueueDrained(30);
        sleep(500);

        Assertions.assertEquals(1, orderCount(), "同一用户跨同步/异步路径也只能有一条订单");
        Assertions.assertEquals(STOCK - 1, dbStock(), "只允许扣一张库存，不能超卖");

        int redisStock = Integer.parseInt(redis.opsForValue().get("seckill:stock:" + VOUCHER));
        Assertions.assertTrue(redisStock >= STOCK - 1 && redisStock <= STOCK,
                "Redis 库存不应被多扣，实际=" + redisStock);
    }

    @Test
    @DisplayName("重复消费同一订单消息：只落一单，且不重复扣减库存")
    void duplicateMessageIsIdempotent() throws Exception {
        long orderId = 7_700_000_001L;
        long userId = 8600L;
        Map<String, Object> msg = new HashMap<>();
        msg.put("orderId", orderId);
        msg.put("userId", userId);
        msg.put("voucherId", VOUCHER);
        String json = JSONUtil.toJsonStr(msg);

        // 同一消息体投两次（间隔一次确保跨批与批内重投均幂等）
        rabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE,
                RabbitMqConfig.ORDER_CREATE_ROUTING_KEY, json);
        sleep(300);
        rabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE,
                RabbitMqConfig.ORDER_CREATE_ROUTING_KEY, json);

        waitQueueDrained(20);
        sleep(500);

        Assertions.assertEquals(1, orderCount(), "重复消息不能产生第二条订单");
        Assertions.assertEquals(STOCK - 1, dbStock(), "重复消费不能重复扣库存");
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
