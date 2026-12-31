package com.engine.voucher;

import cn.hutool.json.JSONUtil;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.config.StripedPublisherConnectionFactory;
import com.rabbitmq.client.Connection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

import java.lang.reflect.Array;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * 新版 MQ 发布通道池（StripedPublisherConnectionFactory）与互斥分桶消费者的真实 Broker 故障恢复集成测试：
 * 1. mandatory=true 路由失败（basic.return + basic.ack）-> ReturnsCallback + ConfirmCallback(returned!=null) -> 保留 pending，统一交由恢复任务与 MySQL 裁决；
 * 2. 真实 Broker basic.nack（队列 x-max-length=1 + x-overflow=reject-publish 拒绝入队）-> ConfirmCallback(ack=false, cause=null) -> 保留 pending，统一交由恢复任务与 MySQL 裁决；
 * 3. 强制关闭全部发布 TCP 连接 -> 自动透明重连并保持 confirm=true，后续消息 100% 确认并落库；
 * 4. 互斥分桶 4 消费者高并发混合重复消费（新单 + 重投 orderId + 重复 userId + 重复单二次重投）-> 零超卖、精确补偿、16 桶逐桶守恒。
 */
@SpringBootTest(properties = {
        "seckill.rate-limit.enabled=false",
        "seckill.timeout-scan.enabled=false"
})
class StripedPublisherFaultRecoveryTest {

    private static final long VOUCHER = 8800000099L;
    private static final int BUCKETS = 16;
    private static final int STOCK_PER_BUCKET = 100;
    private static final int INITIAL_STOCK = BUCKETS * STOCK_PER_BUCKET;

    @Autowired JdbcTemplate jdbc;
    @Autowired StringRedisTemplate redis;
    @Autowired RabbitTemplate rabbitTemplate;
    @Autowired RabbitAdmin rabbitAdmin;
    @Value("${seckill.mq.order-queue-shards:4}") int orderQueueShards;

    @BeforeEach
    void setup() {
        cleanup();
        jdbc.update("INSERT INTO tb_voucher(id,title,stock,stock_bucket_count,status,begin_time,end_time,expire_seconds) "
                + "VALUES (?, 'striped-pub-fault-it', 0, ?, 1, '2020-01-01', '2099-12-31', 600)", VOUCHER, BUCKETS);
        for (int b = 0; b < BUCKETS; b++) {
            jdbc.update("INSERT INTO tb_voucher_stock_bucket(voucher_id,bucket_id,stock) VALUES (?,?,?)",
                    VOUCHER, b, STOCK_PER_BUCKET);
        }
        redis.opsForValue().set("seckill:stock:" + VOUCHER, String.valueOf(INITIAL_STOCK));
        redis.delete(List.of("seckill:order:" + VOUCHER, "seckill:refund:" + VOUCHER, "seckill:pending:" + VOUCHER));
    }

    @AfterEach
    void cleanup() {
        for (String q : RabbitMqConfig.allOrderCreateQueueNames(orderQueueShards)) {
            waitQueueDrained(q, 15);
        }
        jdbc.update("DELETE l FROM tb_local_message l JOIN tb_voucher_order o ON l.biz_id=CAST(o.id AS CHAR) WHERE o.voucher_id=?", VOUCHER);
        jdbc.update("DELETE FROM tb_voucher_order WHERE voucher_id=?", VOUCHER);
        jdbc.update("DELETE FROM tb_voucher_stock_bucket WHERE voucher_id=?", VOUCHER);
        jdbc.update("DELETE FROM tb_voucher WHERE id=?", VOUCHER);
        redis.delete(List.of("seckill:stock:" + VOUCHER, "seckill:order:" + VOUCHER, "seckill:refund:" + VOUCHER, "seckill:pending:" + VOUCHER));
        var compKeys = redis.keys("seckill:comp:990*");
        if (compKeys != null && !compKeys.isEmpty()) {
            redis.delete(compKeys);
        }
    }

    private void waitQueueDrained(String queueName, int seconds) {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(seconds);
        while (System.nanoTime() < deadline) {
            QueueInformation info = rabbitAdmin.getQueueInfo(queueName);
            if (info != null && info.getMessageCount() == 0) {
                return;
            }
            sleep(50);
        }
    }

    private void waitCondition(int timeoutSec, java.util.function.BooleanSupplier cond) {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(timeoutSec);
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

    @Test
    @DisplayName("1. 真实 Broker basic.return（mandatory=true 路由失败）经 StripedPublisherConnectionFactory 保留 pending 等待恢复裁决")
    void unroutableMessageLeavesPendingForRecovery() throws Exception {
        ConnectionFactory cf = rabbitTemplate.getConnectionFactory();
        Assertions.assertInstanceOf(StripedPublisherConnectionFactory.class, cf,
                "RabbitTemplate 必须使用 StripedPublisherConnectionFactory");
        Assertions.assertTrue(cf.isPublisherConfirms());
        Assertions.assertTrue(cf.isPublisherReturns());

        long orderId = 9901000001L;
        long userId = 99010001L;
        // 模拟秒杀 Lua 预扣成功状态（含持久化 pending 凭据）
        redis.opsForValue().set("seckill:stock:" + VOUCHER, String.valueOf(INITIAL_STOCK - 1));
        redis.opsForSet().add("seckill:order:" + VOUCHER, String.valueOf(userId));
        redis.opsForHash().put("seckill:pending:" + VOUCHER, orderId + ":" + userId, Long.toString(System.currentTimeMillis() + 60_000));

        String payload = JSONUtil.toJsonStr(Map.of("orderId", orderId, "userId", userId, "voucherId", VOUCHER));
        CorrelationData cd = new CorrelationData("SECKILL:" + orderId + ":" + VOUCHER + ":" + userId);

        rabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE, "order.nonexistent.routing.key", payload, cd);

        CorrelationData.Confirm confirm = cd.getFuture().get(5, TimeUnit.SECONDS);
        Assertions.assertNotNull(confirm);
        Assertions.assertTrue(confirm.isAck(), "mandatory basic.return 后的确认帧为 basic.ack");
        Assertions.assertNull(confirm.getReason(), "真实 Broker mandatory return + ack 的 cause 为 null");
        Assertions.assertNotNull(cd.getReturned(), "mandatory=true 不可路由消息必须收到 Broker basic.return");
        Assertions.assertEquals("NO_ROUTE", cd.getReturned().getReplyText());

        assertReservationRetained(orderId, userId);
    }

    @Test
    @DisplayName("2. 真实 Broker basic.nack（reject-publish 队列溢出）经 StripedPublisherConnectionFactory 保留 pending 等待恢复裁决")
    void brokerRejectPublishLeavesPendingForRecovery() throws Exception {
        String tempQueueName = "test.nack.reject.publish.queue." + System.currentTimeMillis();
        String tempRk = "test.nack.reject.publish.rk." + System.currentTimeMillis();
        Queue tempQueue = new Queue(tempQueueName, false, false, true, Map.of(
                "x-max-length", 1,
                "x-overflow", "reject-publish"
        ));
        DirectExchange orderEx = new DirectExchange(RabbitMqConfig.ORDER_EXCHANGE, true, false);
        Binding binding = BindingBuilder.bind(tempQueue).to(orderEx).with(tempRk);
        rabbitAdmin.declareQueue(tempQueue);
        rabbitAdmin.declareBinding(binding);

        try {
            // 第一条消息填满 max-length=1 队列，应返回 ACK
            CorrelationData cd1 = new CorrelationData("FILL:1");
            rabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE, tempRk, "{\"fill\":1}", cd1);
            CorrelationData.Confirm c1 = cd1.getFuture().get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(c1.isAck(), "第一条填充消息应被 Broker ACK");

            // 模拟秒杀 Lua 已预扣库存（含持久化 pending 凭据）
            long orderId = 9902000002L;
            long userId = 99020002L;
            redis.opsForValue().set("seckill:stock:" + VOUCHER, String.valueOf(INITIAL_STOCK - 1));
            redis.opsForSet().add("seckill:order:" + VOUCHER, String.valueOf(userId));
            redis.opsForHash().put("seckill:pending:" + VOUCHER, orderId + ":" + userId, Long.toString(System.currentTimeMillis() + 60_000));

            // 第二条消息触发 RabbitMQ 原生 reject-publish -> 发送真实 basic.nack
            String payload = JSONUtil.toJsonStr(Map.of("orderId", orderId, "userId", userId, "voucherId", VOUCHER));
            CorrelationData cd2 = new CorrelationData("SECKILL:" + orderId + ":" + VOUCHER + ":" + userId);
            rabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE, tempRk, payload, cd2);

            CorrelationData.Confirm c2 = cd2.getFuture().get(5, TimeUnit.SECONDS);
            Assertions.assertFalse(c2.isAck(), "队列 reject-publish 溢出必须返回真实 Broker basic.nack (ack=false)");
            Assertions.assertNull(c2.getReason(), "真实 Broker basic.nack 的 cause 必须为 null");
            Assertions.assertNull(cd2.getReturned(), "真实 Broker basic.nack 不附带 basic.return");

            assertReservationRetained(orderId, userId);
        } finally {
            rabbitAdmin.removeBinding(binding);
            rabbitAdmin.deleteQueue(tempQueueName);
        }
    }

    private void assertReservationRetained(long orderId, long userId) {
        String stockKey = "seckill:stock:" + VOUCHER;
        // 等待回调线程执行窗口，确认未误回滚 Redis 库存、用户去重集合或 pending 凭据
        waitCondition(2, () -> !String.valueOf(INITIAL_STOCK - 1).equals(redis.opsForValue().get(stockKey)));
        Assertions.assertEquals(String.valueOf(INITIAL_STOCK - 1), redis.opsForValue().get(stockKey),
                "发布回调不得直接回滚 Redis 库存");
        Assertions.assertEquals(Boolean.TRUE, redis.opsForSet().isMember("seckill:order:" + VOUCHER, String.valueOf(userId)),
                "发布回调不得直接移除用户去重记录");
        Assertions.assertEquals(Boolean.TRUE, redis.opsForHash().hasKey("seckill:pending:" + VOUCHER, orderId + ":" + userId),
                "发布回调必须保留 pending 凭据交由恢复任务统一裁决");
    }

    @Test
    @DisplayName("3. 强制关闭全部发布 TCP 连接后：自动透明重连、全量确认 ACK 且全部订单落库守恒")
    void forcedConnectionDropReconnectsTransparentlyAndPersistsAll() throws Exception {
        StripedPublisherConnectionFactory striped = (StripedPublisherConnectionFactory) rabbitTemplate.getConnectionFactory();

        // 先预热建立全部 4 条发布连接
        for (int i = 0; i < 16; i++) {
            CorrelationData warmCd = new CorrelationData("WARM:" + i);
            rabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE, "order.nonexistent.warm", "{}", warmCd);
            warmCd.getFuture().get(5, TimeUnit.SECONDS);
        }

        // 反射强制断开 StripedPublisherConnectionFactory 内部所有底层 TCP 连接（模拟网络闪断/Broker 踢连）
        Field stripesField = StripedPublisherConnectionFactory.class.getDeclaredField("stripes");
        stripesField.setAccessible(true);
        Object stripesArr = stripesField.get(striped);
        int stripeCount = Array.getLength(stripesArr);
        int closedCount = 0;
        for (int i = 0; i < stripeCount; i++) {
            Object stripe = Array.get(stripesArr, i);
            Field connField = stripe.getClass().getDeclaredField("rawConnection");
            connField.setAccessible(true);
            Connection rawConn = (Connection) connField.get(stripe);
            if (rawConn != null && rawConn.isOpen()) {
                rawConn.close();
                closedCount++;
            }
        }
        Assertions.assertEquals(stripeCount, closedCount, "应强制断开全部发布连接条带");

        // 断连后立即并发发布 64 笔真实订单，验证全部条带自动重连、confirm=true 生效且全部落库
        int postReconnectOrders = 64;
        redis.opsForValue().set("seckill:stock:" + VOUCHER, String.valueOf(INITIAL_STOCK - postReconnectOrders));
        List<CorrelationData> cds = new ArrayList<>(postReconnectOrders);
        for (int i = 0; i < postReconnectOrders; i++) {
            long orderId = 9903000000L + i;
            long userId = 99030000L + i;
            redis.opsForSet().add("seckill:order:" + VOUCHER, String.valueOf(userId));
            String payload = JSONUtil.toJsonStr(Map.of("orderId", orderId, "userId", userId, "voucherId", VOUCHER));
            CorrelationData cd = new CorrelationData("SECKILL:" + orderId + ":" + VOUCHER + ":" + userId);
            cds.add(cd);
            rabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE, RabbitMqConfig.ORDER_CREATE_ROUTING_KEY, payload, cd);
        }

        for (CorrelationData cd : cds) {
            CorrelationData.Confirm confirm = cd.getFuture().get(10, TimeUnit.SECONDS);
            Assertions.assertTrue(confirm.isAck() && cd.getReturned() == null,
                    "断线重连后每条消息必须收到 Broker ACK 且无退回");
        }

        waitCondition(10, () -> Integer.valueOf(postReconnectOrders).equals(
                jdbc.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?", Integer.class, VOUCHER)));

        Integer dbOrders = jdbc.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?", Integer.class, VOUCHER);
        Integer dbStock = jdbc.queryForObject("SELECT SUM(stock) FROM tb_voucher_stock_bucket WHERE voucher_id=?", Integer.class, VOUCHER);
        Assertions.assertEquals(postReconnectOrders, dbOrders);
        Assertions.assertEquals(INITIAL_STOCK - postReconnectOrders, dbStock);
    }

    @Test
    @DisplayName("4. 互斥分桶 4 消费者高并发混合重复消费：2000 条混合重投/重复用户消息精确落库 500 单、精确补偿 Redis、16 桶逐桶守恒")
    void highConcurrencyDuplicateConsumptionRemainsIdempotentUnderDisjointBuckets() throws Exception {
        int uniqueUsers = 500;
        // 模拟：500 正常下单预扣 + 500 异常穿透重复用户预扣（共扣 1000）
        // 预期：最终 DB 落库 500 单、DB 剩 1100、消费者补偿 500 次（重复单的二次重投不重复补偿）、Redis 精确恢复到 1100
        redis.opsForValue().set("seckill:stock:" + VOUCHER, String.valueOf(INITIAL_STOCK - uniqueUsers * 2));

        List<String> payloads = new ArrayList<>(uniqueUsers * 4);
        for (int i = 0; i < uniqueUsers; i++) {
            long userId = 99040000L + i;
            long primaryOrderId = 9904100000L + i;
            long dupUserOrderId = 9904200000L + i;
            redis.opsForSet().add("seckill:order:" + VOUCHER, String.valueOf(userId));

            String p1 = JSONUtil.toJsonStr(Map.of("orderId", primaryOrderId, "userId", userId, "voucherId", VOUCHER));
            String p2 = JSONUtil.toJsonStr(Map.of("orderId", dupUserOrderId, "userId", userId, "voucherId", VOUCHER));
            // 1) 正常首单
            payloads.add(p1);
            // 2) 同 orderId 重投（模拟 MQ 崩溃重投，绝不可多扣库存或误补偿 Redis）
            payloads.add(p1);
            // 3) 同 userId 新 orderId（模拟异常重复下单，应触发 uk_user_voucher 并精确补偿 1 次 Redis）
            payloads.add(p2);
            // 4) 重复单二次重投（验证 seckill:comp:{orderId} 幂等，绝不可重复补偿 Redis）
            payloads.add(p2);
        }
        Collections.shuffle(payloads, new java.util.Random(20261214L));

        int threads = 8;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch latch = new CountDownLatch(payloads.size());
        List<CorrelationData> cds = Collections.synchronizedList(new ArrayList<>(payloads.size()));
        for (String payload : payloads) {
            pool.submit(() -> {
                try {
                    CorrelationData cd = new CorrelationData("DUPTEST:" + System.nanoTime());
                    cds.add(cd);
                    rabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE, RabbitMqConfig.ORDER_CREATE_ROUTING_KEY, payload, cd);
                } finally {
                    latch.countDown();
                }
            });
        }
        Assertions.assertTrue(latch.await(20, TimeUnit.SECONDS));
        pool.shutdown();
        for (CorrelationData cd : cds) {
            CorrelationData.Confirm c = cd.getFuture().get(10, TimeUnit.SECONDS);
            Assertions.assertTrue(c.isAck() && cd.getReturned() == null);
        }

        // 等待 2000 条消息（含任何瞬时死锁进入 5s 重试队列的消息）全部被 4 个并发消费者排空并完成 Redis 补偿
        waitCondition(25, () -> {
            QueueInformation mainQ = rabbitAdmin.getQueueInfo(RabbitMqConfig.ORDER_CREATE_QUEUE);
            QueueInformation retry5 = rabbitAdmin.getQueueInfo(RabbitMqConfig.ORDER_RETRY_5S_QUEUE);
            QueueInformation retry30 = rabbitAdmin.getQueueInfo(RabbitMqConfig.ORDER_RETRY_30S_QUEUE);
            Integer cnt = jdbc.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?", Integer.class, VOUCHER);
            String rStock = redis.opsForValue().get("seckill:stock:" + VOUCHER);
            return mainQ != null && mainQ.getMessageCount() == 0
                    && retry5 != null && retry5.getMessageCount() == 0
                    && retry30 != null && retry30.getMessageCount() == 0
                    && Integer.valueOf(uniqueUsers).equals(cnt)
                    && String.valueOf(INITIAL_STOCK - uniqueUsers).equals(rStock);
        });
        // 再静置 500ms 确认无滞后重复补偿
        sleep(500);

        Integer dbOrders = jdbc.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?", Integer.class, VOUCHER);
        Integer distinctUsers = jdbc.queryForObject("SELECT COUNT(DISTINCT user_id) FROM tb_voucher_order WHERE voucher_id=?", Integer.class, VOUCHER);
        Integer dbStockSum = jdbc.queryForObject("SELECT SUM(stock) FROM tb_voucher_stock_bucket WHERE voucher_id=?", Integer.class, VOUCHER);
        String redisStock = redis.opsForValue().get("seckill:stock:" + VOUCHER);

        Assertions.assertEquals(uniqueUsers, dbOrders, "DB 订单数必须严格等于唯一用户数 500");
        Assertions.assertEquals(uniqueUsers, distinctUsers, "一人一单唯一性必须 100% 保持");
        Assertions.assertEquals(INITIAL_STOCK - uniqueUsers, dbStockSum, "DB 16 桶总剩余库存必须严格等于 1100");
        Assertions.assertEquals(String.valueOf(INITIAL_STOCK - uniqueUsers), redisStock,
                "Redis 库存必须精确补偿 500 次并恢复至 1100（零漏补、零多补）");

        // 校验 16 桶逐桶守恒
        Map<Integer, Integer> ordersByBucket = new HashMap<>();
        jdbc.query("SELECT stock_bucket_id, COUNT(*) AS c FROM tb_voucher_order WHERE voucher_id=? GROUP BY stock_bucket_id",
                rs -> {
                    ordersByBucket.put(rs.getInt("stock_bucket_id"), rs.getInt("c"));
                }, VOUCHER);
        Map<Integer, Integer> stockByBucket = new HashMap<>();
        jdbc.query("SELECT bucket_id, stock FROM tb_voucher_stock_bucket WHERE voucher_id=?",
                rs -> {
                    stockByBucket.put(rs.getInt("bucket_id"), rs.getInt("stock"));
                }, VOUCHER);
        for (int b = 0; b < BUCKETS; b++) {
            int o = ordersByBucket.getOrDefault(b, 0);
            int s = stockByBucket.getOrDefault(b, -1);
            Assertions.assertEquals(STOCK_PER_BUCKET, o + s, "桶 " + b + " 必须严格满足 订单数+剩余库存=初始库存");
        }

        // 校验重试队列与死信队列均为 0
        for (String q : List.of(RabbitMqConfig.ORDER_RETRY_5S_QUEUE, RabbitMqConfig.ORDER_RETRY_30S_QUEUE, RabbitMqConfig.ORDER_DLQ_QUEUE)) {
            QueueInformation qi = rabbitAdmin.getQueueInfo(q);
            Assertions.assertNotNull(qi);
            Assertions.assertEquals(0, qi.getMessageCount(), "队列 " + q + " 必须为空");
        }
    }
}
