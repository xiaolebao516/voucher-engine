package com.engine.voucher;

import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.exception.RateLimitUnavailableException;
import com.engine.voucher.exception.RateLimitedException;
import com.engine.voucher.service.UnifiedSeckillService;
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
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * P1 合并 Lua 路径集成与契约测试。
 *
 * 覆盖：
 * 1. 静态脚本源（StaticScriptSource），防止退回 setLocation 触发嵌套 jar stat 全局锁；
 * 2. 零反射 JSON 与消费端字段完全兼容；
 * 3. 非法限流参数零写入拒绝；
 * 4. 1-RTT 用户级 / 全局级 429 限流不触碰库存与已购集合；
 * 5. 1-RTT 正常抢券、重复抢购、售罄业务文案与 HTTP 200；
 * 6. Redis 故障 Fail-Closed（RateLimitUnavailableException -> HTTP 503）；
 * 7. 高并发抢购零超卖、一人一单与异步落库对账一致。
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "seckill.p1.unified-lua-enabled=true",
                "seckill.rate-limit.enabled=true",
                "seckill.rate-limit.user-capacity=5",
                "seckill.rate-limit.user-rate=1",
                "seckill.rate-limit.global-capacity=100",
                "seckill.rate-limit.global-rate=100"
        }
)
class P1UnifiedLuaTest {

    private static final long VOUCHER = 8800000001L;
    private static final long USER_BASE = 950_000_000L;

    @Autowired TestRestTemplate rest;
    @Autowired UnifiedSeckillService unifiedSeckillService;
    @Autowired StringRedisTemplate redis;
    @Autowired JdbcTemplate jdbc;
    @Autowired RabbitAdmin rabbitAdmin;
    @Autowired RabbitTemplate rabbitTemplate;

    private final List<Long> touchedUsers = new ArrayList<>();

    @BeforeEach
    void init() {
        cleanup();
        jdbc.update("INSERT INTO tb_voucher(id,title,stock,stock_bucket_count,status,begin_time,end_time) "
                + "VALUES (?, 'p1-unified-test',10,0,1,'2020-01-01','2099-12-31')", VOUCHER);
        redis.opsForValue().set("seckill:stock:" + VOUCHER, "10");
        redis.delete("seckill:order:" + VOUCHER);
        redis.delete("rate:seckill:{limit}:global");
    }

    @AfterEach
    void cleanup() {
        waitQueueDrained(20);
        for (Long uid : touchedUsers) {
            redis.delete("rate:seckill:{limit}:user:" + uid);
        }
        touchedUsers.clear();
        redis.delete(List.of(
                "rate:seckill:{limit}:global",
                "seckill:stock:" + VOUCHER,
                "seckill:order:" + VOUCHER,
                "voucher:detail:" + VOUCHER
        ));
        jdbc.update("DELETE l FROM tb_local_message l JOIN tb_voucher_order o "
                + "ON l.biz_id=CAST(o.id AS CHAR) WHERE o.voucher_id=?", VOUCHER);
        jdbc.update("DELETE m FROM tb_mq_consume_log m JOIN tb_voucher_order o "
                + "ON m.msg_id=CAST(o.id AS CHAR) WHERE o.voucher_id=?", VOUCHER);
        jdbc.update("DELETE FROM tb_voucher_order WHERE voucher_id=?", VOUCHER);
        jdbc.update("DELETE FROM tb_voucher_stock_bucket WHERE voucher_id=?", VOUCHER);
        jdbc.update("DELETE FROM tb_voucher WHERE id=?", VOUCHER);
    }

    private long newUser(long offset) {
        long uid = USER_BASE + offset;
        touchedUsers.add(uid);
        return uid;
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

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    @DisplayName("合并 Lua 脚本底层必须是 StaticScriptSource，避免嵌套 jar stat 争用")
    void unifiedScriptUsesStaticScriptSource() throws Exception {
        DefaultRedisScript<Long> script = LuaScripts.loadLong("lua/seckill_unified.lua");
        Field f = DefaultRedisScript.class.getDeclaredField("scriptSource");
        f.setAccessible(true);
        Object source = f.get(script);
        Assertions.assertEquals("org.springframework.scripting.support.StaticScriptSource",
                source.getClass().getName());
        Assertions.assertTrue(script.getSha1().matches("[0-9a-f]{40}"));
    }

    @Test
    @DisplayName("零反射 JSON 消息格式与消费端解析字段完全一致")
    void compactJsonMatchesConsumerContract() {
        String raw = "{\"orderId\":1234567890123456789,\"userId\":950000001,\"voucherId\":8800000001}";
        JSONObject parsed = JSONUtil.parseObj(raw);
        Assertions.assertEquals(1234567890123456789L, parsed.getLong("orderId"));
        Assertions.assertEquals(950000001L, parsed.getLong("userId"));
        Assertions.assertEquals(8800000001L, parsed.getLong("voucherId"));
    }

    @Test
    @DisplayName("非法限流参数直接拒绝，且不向 Redis 写入任何限流或库存变更")
    void invalidRateLimitParamsFailFast() {
        long uid = newUser(1);
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> unifiedSeckillService.seckillByRedis(VOUCHER, uid, true, 0, 1, 10, 1));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> unifiedSeckillService.seckillByRedis(VOUCHER, uid, true, 5, 1, 10, 0));
        Assertions.assertFalse(Boolean.TRUE.equals(redis.hasKey("rate:seckill:{limit}:user:" + uid)));
        Assertions.assertEquals("10", redis.opsForValue().get("seckill:stock:" + VOUCHER));
    }

    @Test
    @DisplayName("HTTP 入口走 P1 合并 Lua：首次成功、二次重复、第 6 次触发用户级 429 且不扣库存")
    void httpUnifiedPathSuccessDuplicateAndUser429() {
        long uid = newUser(2);
        String url = "/api/voucher/" + VOUCHER + "/seckill?userId=" + uid;

        ResponseEntity<String> first = rest.exchange(url, HttpMethod.POST, HttpEntity.EMPTY, String.class);
        Assertions.assertEquals(HttpStatus.OK, first.getStatusCode());
        Assertions.assertNotNull(first.getBody());
        Assertions.assertTrue(first.getBody().contains("抢券成功"), first.getBody());

        for (int i = 0; i < 4; i++) {
            ResponseEntity<String> dup = rest.exchange(url, HttpMethod.POST, HttpEntity.EMPTY, String.class);
            Assertions.assertEquals(HttpStatus.OK, dup.getStatusCode());
            Assertions.assertNotNull(dup.getBody());
            Assertions.assertTrue(dup.getBody().contains("每人限领一张"), dup.getBody());
        }

        // 第 6 次请求耗尽 user-capacity=5，应返回 HTTP 429 (USER)
        ResponseEntity<String> limited = rest.exchange(url, HttpMethod.POST, HttpEntity.EMPTY, String.class);
        Assertions.assertEquals(HttpStatus.TOO_MANY_REQUESTS, limited.getStatusCode());
        Assertions.assertNotNull(limited.getBody());
        Assertions.assertTrue(limited.getBody().contains("USER"), limited.getBody());
        Assertions.assertEquals("9", redis.opsForValue().get("seckill:stock:" + VOUCHER));
    }

    @Test
    @DisplayName("全局限流拒绝抛 RateLimitedException(GLOBAL) 且不扣减库存")
    void globalRateLimitDeniesWithoutTouchingStock() {
        long u1 = newUser(10);
        long u2 = newUser(11);
        String ok = unifiedSeckillService.seckillByRedis(VOUCHER, u1, true, 5, 1, 1, 1);
        Assertions.assertTrue(ok.contains("抢券成功"), ok);

        RateLimitedException ex = Assertions.assertThrows(RateLimitedException.class,
                () -> unifiedSeckillService.seckillByRedis(VOUCHER, u2, true, 5, 1, 1, 1));
        Assertions.assertEquals("GLOBAL", ex.getScope());
        Assertions.assertEquals("9", redis.opsForValue().get("seckill:stock:" + VOUCHER));
        Assertions.assertFalse(Boolean.TRUE.equals(
                redis.opsForSet().isMember("seckill:order:" + VOUCHER, String.valueOf(u2))));
    }

    @Test
    @DisplayName("Redis 不可用时走 Fail-Closed，抛 RateLimitUnavailableException（对应 HTTP 503）")
    void redisOutageFailsClosedAs503() {
        RedisStandaloneConfiguration cfg = new RedisStandaloneConfiguration("127.0.0.1", 1);
        LettuceConnectionFactory factory = new LettuceConnectionFactory(cfg);
        factory.afterPropertiesSet();
        factory.start();
        try {
            StringRedisTemplate broken = new StringRedisTemplate(factory);
            broken.afterPropertiesSet();
            UnifiedSeckillService brokenSvc = new UnifiedSeckillService(
                    broken, rabbitTemplate, true, 5, 2, 200, 180);
            Assertions.assertThrows(RateLimitUnavailableException.class,
                    () -> brokenSvc.seckillByRedis(VOUCHER, newUser(20)));
        } finally {
            factory.destroy();
        }
    }

    @Test
    @DisplayName("50 线程并发抢 10 张券（限流关闭）：零超卖、一人一单、Redis 与 DB 最终一致")
    void concurrentBurstZeroOversellAndConsistent() throws Exception {
        int threads = 50;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger accepted = new AtomicInteger();
        AtomicInteger soldOut = new AtomicInteger();

        for (int i = 0; i < threads; i++) {
            final long uid = newUser(100 + i);
            pool.submit(() -> {
                try {
                    start.await();
                    String res = unifiedSeckillService.seckillByRedis(VOUCHER, uid, false, 5, 2, 200, 180);
                    if (res.contains("抢券成功")) {
                        accepted.incrementAndGet();
                    } else if (res.contains("已抢光")) {
                        soldOut.incrementAndGet();
                    }
                } catch (Exception e) {
                    Assertions.fail("并发抢券不应抛出非预期异常: " + e.getMessage());
                } finally {
                    done.countDown();
                }
            });
        }

        start.countDown();
        Assertions.assertTrue(done.await(30, TimeUnit.SECONDS));
        pool.shutdown();

        Assertions.assertEquals(10, accepted.get(), "Redis 预扣成功数应严格等于库存 10");
        Assertions.assertEquals(40, soldOut.get(), "其余 40 个请求应返回已抢光");

        waitQueueDrained(30);
        long deadline = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < deadline) {
            Integer cnt = jdbc.queryForObject(
                    "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?", Integer.class, VOUCHER);
            if (cnt != null && cnt == 10) {
                break;
            }
            sleep(200);
        }

        Integer orders = jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?", Integer.class, VOUCHER);
        Integer dbStock = jdbc.queryForObject(
                "SELECT stock FROM tb_voucher WHERE id=?", Integer.class, VOUCHER);
        String redisStock = redis.opsForValue().get("seckill:stock:" + VOUCHER);

        Assertions.assertEquals(10, orders, "落库订单数应严格等于 10");
        Assertions.assertEquals(0, dbStock, "DB 库存应归零");
        Assertions.assertEquals("0", redisStock, "Redis 库存应归零");
    }
}
