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
 * 项目同时暴露 /seckill-db（同步）和 /seckill（异步）。两条路径共用
 * tb_voucher_order 的 uk_user_voucher(user_id, voucher_id)，但异步路径还多一层
 * Redis 去重集合，而同步路径完全不碰 Redis。因此同一用户同时打两条路径时：
 *   - 数据库唯一键必须保证只落一单；
 *   - 同步路径的重复下单只能返回业务文案，不能抛异常（否则是 HTTP 500）；
 *   - 异步路径撞到重复订单要回滚并补偿 Redis，不能留下「多扣了 Redis 却没订单」。
 * 本测试锁死这三点。Redis 与 DB 的总量在混跑下本就不保证一致（见
 * spec/STOCK_BUCKET_EXPERIMENT.md 第 9 行的已知边界），这里只校验不会低于落库量。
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
        // 先等在途消息消费完再删数据。反例：先删订单/桶再让最后一条在途消息落库，
        // 会留下指向已删除券的幽灵订单，并让消费失败进入重试/死信队列污染后续用例。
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
        long deadline = System.currentTimeMillis() + seconds * 1000L;
        while (System.currentTimeMillis() < deadline) {
            QueueInformation info = rabbitAdmin.getQueueInfo(RabbitMqConfig.ORDER_CREATE_QUEUE);
            if (info != null && info.getMessageCount() == 0) {
                return;
            }
            sleep(100);
        }
    }

    /** 清掉重试/延迟队列，避免一条坏消息在后续用例里反复重投。 */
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

        // 等异步消息全部落库（或幂等跳过）
        waitQueueDrained(30);
        long deadline = System.currentTimeMillis() + 30_000;
        int last = -1;
        while (System.currentTimeMillis() < deadline) {
            int now = orderCount();
            if (now == last) {
                break;
            }
            last = now;
            sleep(500);
        }

        Assertions.assertEquals(1, orderCount(), "同一用户跨同步/异步路径也只能有一条订单");
        Assertions.assertEquals(STOCK - 1, dbStock(), "只允许扣一张库存，不能超卖");
        // 消费日志与订单在同一事务：异步落库成功才有 1 条；若同步路径先落库，
        // 异步消费者插入订单撞唯一键后整笔回滚，消费日志也一并回滚成 0 条。
        // 只统计本券订单对应的日志——开发库里还有别的历史数据，不能全局计数。
        int consumeLog = jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_mq_consume_log m JOIN tb_voucher_order o "
                        + "ON m.msg_id = CAST(o.id AS CHAR) WHERE o.voucher_id = ?",
                Integer.class, VOUCHER);
        Assertions.assertTrue(consumeLog <= 1,
                "重复订单事务必须整体回滚，消费日志最多 1 条，实际=" + consumeLog);

        // 异步路径每扣一次 Redis 都会在撞重复时补偿，所以 Redis 只可能等于
        // 「未落异步单」的 100 或「落了异步单」的 99，绝不会低于 DB 库存。
        int redisStock = Integer.parseInt(redis.opsForValue().get("seckill:stock:" + VOUCHER));
        Assertions.assertTrue(redisStock >= STOCK - 1 && redisStock <= STOCK,
                "Redis 库存不应被多扣，实际=" + redisStock);
    }

    @Test
    @DisplayName("重复消费同一订单消息：只落一单，消费幂等记录一条")
    void duplicateMessageIsIdempotent() throws Exception {
        long orderId = 7_700_000_001L;
        long userId = 8600L;
        Map<String, Object> msg = new HashMap<>();
        msg.put("orderId", orderId);
        msg.put("userId", userId);
        msg.put("voucherId", VOUCHER);
        String json = JSONUtil.toJsonStr(msg);

        // 同一消息体投两次，模拟 MQ at-least-once 重投
        rabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE,
                RabbitMqConfig.ORDER_CREATE_ROUTING_KEY, json);
        rabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE,
                RabbitMqConfig.ORDER_CREATE_ROUTING_KEY, json);

        long deadline = System.currentTimeMillis() + 30_000;
        int last = -1;
        while (System.currentTimeMillis() < deadline) {
            int now = jdbc.queryForObject(
                    "SELECT COUNT(*) FROM tb_mq_consume_log WHERE msg_id=?",
                    Integer.class, String.valueOf(orderId));
            if (now == 1 && last == 1 && orderCount() == 1) {
                break;
            }
            last = now;
            sleep(200);
        }

        Assertions.assertEquals(1, orderCount(), "重复消息不能产生第二条订单");
        Assertions.assertEquals(1, jdbc.queryForObject(
                        "SELECT COUNT(*) FROM tb_mq_consume_log WHERE msg_id=?",
                        Integer.class, String.valueOf(orderId)),
                "消费幂等表只应有一条记录");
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
