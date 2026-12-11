package com.engine.voucher;

import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.constant.TraceConstant;
import com.engine.voucher.service.AsyncRedisLuaExecutor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * P2 异步非阻塞接入层集成测试（走真实 HTTP 栈 + 真实 Redis + 真实 RabbitMQ + 真实 MySQL）。
 *
 * <p>验证要点：
 * <ol>
 *   <li>Lettuce 原生异步连接处于激活状态；</li>
 *   <li>Servlet Async 返回 {@code CompletableFuture<String>} 保持 200/429 契约与 {@code X-Trace-Id} 透传；</li>
 *   <li>Redis {@code SCRIPT FLUSH} 后自动触发 {@code NOSCRIPT -> EVAL} 异步降级恢复；</li>
 *   <li>并发突发请求下零超卖、一人一单、Redis 与 DB 库存一致。</li>
 * </ol>
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "seckill.edge.async-enabled=true",
                "seckill.rate-limit.enabled=true",
                "seckill.rate-limit.user-capacity=3",
                "seckill.rate-limit.user-rate=1",
                "seckill.rate-limit.global-capacity=200",
                "seckill.rate-limit.global-rate=200"
        }
)
class P2AsyncEdgeTest {

    private static final long VOUCHER = 8800000001L;
    private static final int INITIAL_STOCK = 15;

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private StringRedisTemplate redis;

    @Autowired
    private RabbitAdmin rabbitAdmin;

    @Autowired
    private AsyncRedisLuaExecutor asyncRedisLuaExecutor;

    @BeforeEach
    void init() {
        cleanup();
        jdbc.update(
                "INSERT INTO tb_voucher(id,title,stock,stock_bucket_count,status,begin_time,end_time) "
                        + "VALUES (?, 'p2-async-edge-test', ?, 0, 1, '2020-01-01', '2099-12-31')",
                VOUCHER, INITIAL_STOCK);
        redis.opsForValue().set("seckill:stock:" + VOUCHER, String.valueOf(INITIAL_STOCK));
        redis.delete("seckill:order:" + VOUCHER);
        clearRateLimitKeys();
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
        redis.delete(List.of(
                "seckill:stock:" + VOUCHER,
                "seckill:order:" + VOUCHER,
                "voucher:detail:" + VOUCHER));
        clearRateLimitKeys();
    }

    private void clearRateLimitKeys() {
        Set<String> keys = redis.keys("rate:seckill:*");
        if (keys != null && !keys.isEmpty()) {
            redis.delete(keys);
        }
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

    private void waitOrdersReached(int expected, int seconds) {
        long deadline = System.currentTimeMillis() + seconds * 1000L;
        while (System.currentTimeMillis() < deadline) {
            Integer cnt = jdbc.queryForObject(
                    "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?",
                    Integer.class, VOUCHER);
            if (cnt != null && cnt >= expected) {
                return;
            }
            sleep(100);
        }
    }

    private void purgeRetryQueues() {
        for (String q : new String[]{
                RabbitMqConfig.ORDER_RETRY_5S_QUEUE,
                RabbitMqConfig.ORDER_RETRY_30S_QUEUE}) {
            rabbitAdmin.purgeQueue(q, false);
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    @DisplayName("P2 Lettuce 原生异步连接已激活")
    void nativeLettuceAsyncExecutorIsActive() {
        Assertions.assertTrue(asyncRedisLuaExecutor.isNativeAsyncActive(),
                "单机 Lettuce 环境下 AsyncRedisLuaExecutor 应使用原生异步连接");
    }

    @Test
    @DisplayName("异步入口：成功下单、重复下单均返回 HTTP 200 且透传 X-Trace-Id")
    void asyncSeckillSuccessDuplicateAndTraceId() {
        String url = "/api/voucher/" + VOUCHER + "/seckill?userId=980001";

        ResponseEntity<String> first = rest.exchange(url, HttpMethod.POST, HttpEntity.EMPTY, String.class);
        Assertions.assertEquals(HttpStatus.OK, first.getStatusCode());
        Assertions.assertNotNull(first.getBody());
        Assertions.assertTrue(first.getBody().contains("抢券成功"), first.getBody());
        String traceId = first.getHeaders().getFirst(TraceConstant.TRACE_ID_HEADER);
        Assertions.assertNotNull(traceId, "异步响应头必须保留 X-Trace-Id");
        Assertions.assertFalse(traceId.isBlank());

        ResponseEntity<String> second = rest.exchange(url, HttpMethod.POST, HttpEntity.EMPTY, String.class);
        Assertions.assertEquals(HttpStatus.OK, second.getStatusCode());
        Assertions.assertNotNull(second.getBody());
        Assertions.assertTrue(second.getBody().contains("每人限领一张"), second.getBody());

        waitOrdersReached(1, 15);
        waitQueueDrained(15);

        Integer orders = jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND user_id=?",
                Integer.class, VOUCHER, 980001L);
        Assertions.assertEquals(1, orders);
        Assertions.assertEquals(String.valueOf(INITIAL_STOCK - 1),
                redis.opsForValue().get("seckill:stock:" + VOUCHER));
    }

    @Test
    @DisplayName("异步入口：单用户超出令牌桶容量返回 HTTP 429 且带 scope=USER")
    void asyncSeckillUserRateLimitReturns429() {
        String url = "/api/voucher/" + VOUCHER + "/seckill?userId=980002";
        int limitedCount = 0;
        for (int i = 0; i < 6; i++) {
            ResponseEntity<String> res = rest.exchange(url, HttpMethod.POST, HttpEntity.EMPTY, String.class);
            if (res.getStatusCode() == HttpStatus.TOO_MANY_REQUESTS) {
                limitedCount++;
                Assertions.assertNotNull(res.getBody());
                Assertions.assertTrue(res.getBody().contains("USER"), res.getBody());
            }
        }
        Assertions.assertTrue(limitedCount >= 1, "连续请求超过 user-capacity=3 必须触发 HTTP 429");
    }

    @Test
    @DisplayName("异步入口：Redis SCRIPT FLUSH 后自动从 NOSCRIPT 恢复并返回 HTTP 200")
    void asyncLuaRecoversAfterScriptFlush() {
        redis.execute((RedisCallback<Object>) connection -> {
            connection.scriptingCommands().scriptFlush();
            return null;
        });

        ResponseEntity<String> res = rest.exchange(
                "/api/voucher/" + VOUCHER + "/seckill?userId=980003",
                HttpMethod.POST, HttpEntity.EMPTY, String.class);
        Assertions.assertEquals(HttpStatus.OK, res.getStatusCode(),
                "SCRIPT FLUSH 后 EVALSHA 遇 NOSCRIPT 应自动回退 EVAL");
        Assertions.assertNotNull(res.getBody());
        Assertions.assertTrue(res.getBody().contains("抢券成功"), res.getBody());

        waitOrdersReached(1, 15);
        waitQueueDrained(15);
    }

    @Test
    @DisplayName("异步入口：售罄后返回 HTTP 200 业务文案")
    void asyncSeckillSoldOutReturns200BusinessText() {
        redis.opsForValue().set("seckill:stock:" + VOUCHER, "0");
        ResponseEntity<String> res = rest.exchange(
                "/api/voucher/" + VOUCHER + "/seckill?userId=980004",
                HttpMethod.POST, HttpEntity.EMPTY, String.class);
        Assertions.assertEquals(HttpStatus.OK, res.getStatusCode());
        Assertions.assertNotNull(res.getBody());
        Assertions.assertTrue(res.getBody().contains("抢光"), res.getBody());
    }

    @Test
    @DisplayName("异步入口：40 并发抢 15 张券，零超卖、零重复单、零 5xx、Redis 与 DB 一致")
    void asyncEdgeConcurrentBurstZeroOversell() throws Exception {
        int threads = 40;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<ResponseEntity<String>>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            long userId = 990000L + i;
            futures.add(pool.submit(() -> {
                start.await();
                return rest.exchange(
                        "/api/voucher/" + VOUCHER + "/seckill?userId=" + userId,
                        HttpMethod.POST, HttpEntity.EMPTY, String.class);
            }));
        }
        start.countDown();

        int success = 0;
        int soldOut = 0;
        int serverErrors = 0;
        for (Future<ResponseEntity<String>> f : futures) {
            ResponseEntity<String> res = f.get(30, TimeUnit.SECONDS);
            if (res.getStatusCode().is5xxServerError()) {
                serverErrors++;
            } else if (res.getStatusCode() == HttpStatus.OK && res.getBody() != null) {
                if (res.getBody().contains("抢券成功")) {
                    success++;
                } else if (res.getBody().contains("抢光")) {
                    soldOut++;
                }
            }
        }
        pool.shutdown();

        Assertions.assertEquals(0, serverErrors, "并发突发下不允许出现 5xx");
        Assertions.assertEquals(INITIAL_STOCK, success, "成功受理数必须精确等于初始库存");
        Assertions.assertEquals(threads - INITIAL_STOCK, soldOut, "其余独立用户应返回已抢光");

        waitOrdersReached(INITIAL_STOCK, 30);
        waitQueueDrained(30);
        // 留出最后一条已取未提交事务落盘窗口
        sleep(500);

        Integer orders = jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?",
                Integer.class, VOUCHER);
        Integer dbStock = jdbc.queryForObject(
                "SELECT stock FROM tb_voucher WHERE id=?",
                Integer.class, VOUCHER);
        String redisStock = redis.opsForValue().get("seckill:stock:" + VOUCHER);

        Assertions.assertEquals(INITIAL_STOCK, orders, "MySQL 落库单数必须等于初始库存");
        Assertions.assertEquals(0, dbStock, "DB 剩余库存必须为 0");
        Assertions.assertEquals("0", redisStock, "Redis 剩余库存必须为 0");
    }
}
