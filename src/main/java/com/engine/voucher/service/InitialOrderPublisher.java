package com.engine.voucher.service;

import cn.hutool.json.JSONUtil;
import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.constant.TraceConstant;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
public class InitialOrderPublisher {
    static final String PENDING = "seckill:initial-order:pending";
    static final String ATTEMPTS = "seckill:initial-order:attempts";
    static final String INITIAL_GRACE_MS = "5000";
    private static final String RETRY_BATCH_SIZE = "16";
    private static final List<String> RELAY_KEYS = List.of(PENDING, ATTEMPTS);
    @SuppressWarnings("rawtypes")
    private static final DefaultRedisScript<List> CLAIM = LuaScripts.loadList("lua/initial_order_claim.lua");
    private static final DefaultRedisScript<Long> ACK = LuaScripts.loadLong("lua/initial_order_ack.lua");

    private final StringRedisTemplate redis;
    private final RabbitTemplate rabbitTemplate;
    private final boolean directEnabled;
    private final ThreadPoolExecutor directExecutor = new ThreadPoolExecutor(4, 4, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(512), task -> new Thread(task, "initial-order-direct"),
            new ThreadPoolExecutor.DiscardPolicy());

    public InitialOrderPublisher(StringRedisTemplate redis, RabbitTemplate rabbitTemplate,
                                 @Value("${seckill.initial-order.direct-enabled:true}") boolean directEnabled) {
        this.redis = redis;
        this.rabbitTemplate = rabbitTemplate;
        this.directEnabled = directEnabled;
    }

    public void dispatch(String payload) {
        if (directEnabled) {
            // 短暂过载、进程关闭时可以丢弃快路径任务，Redis 保留了可恢复的消息。
            long queuedAt = System.nanoTime();
            directExecutor.execute(() -> {
                if (System.nanoTime() - queuedAt < TimeUnit.SECONDS.toNanos(2)) {
                    publish(payload);
                }
            });
        }
    }

    @Scheduled(fixedDelayString = "${seckill.initial-order.retry-delay-ms:250}")
    public void retryDueOrders() {
        try {
            List<?> batch = redis.execute(CLAIM, RELAY_KEYS, RETRY_BATCH_SIZE);
            if (batch == null) {
                return;
            }
            for (Object member : batch) {
                String payload = (String) member;
                // 认领之后，较早一次发送的 ACK 可能已经删除了记录。
                if (redis.opsForZSet().score(PENDING, payload) != null && !publish(payload)) {
                    break;
                }
            }
        } catch (RuntimeException e) {
            log.warn("初始订单待投递扫描失败: {}", e.toString());
        }
    }

    private boolean publish(String payload) {
        // 重试可能与迟到的确认重叠，确认 ID 必须按投递尝试区分。
        CorrelationData correlation = new CorrelationData("INITIAL_ORDER:" + UUID.randomUUID());
        try {
            String traceId = JSONUtil.parseObj(payload).getStr("traceId");
            rabbitTemplate.convertAndSend(RabbitMqConfig.ORDER_EXCHANGE, RabbitMqConfig.ORDER_CREATE_ROUTING_KEY,
                    payload, message -> {
                        if (traceId != null) {
                            message.getMessageProperties().setHeader(TraceConstant.TRACE_ID_HEADER, traceId);
                        }
                        return message;
                    }, correlation);
            correlation.getFuture().whenComplete((confirm, error) -> {
                // Spring AMQP 保证 returned 在确认 future 完成前设置。
                if (error == null && confirm.isAck() && correlation.getReturned() == null) {
                    try {
                        redis.execute(ACK, RELAY_KEYS, payload);
                    } catch (RuntimeException e) {
                        log.warn("初始订单已确认，清理待投递记录失败: {}", e.toString());
                    }
                }
            });
            return true;
        } catch (RuntimeException e) {
            log.warn("初始订单发送结果未确认: {}", e.toString());
            return false;
        }
    }

    @PreDestroy
    void stopDirectPublisher() {
        directExecutor.shutdownNow();
    }
}
