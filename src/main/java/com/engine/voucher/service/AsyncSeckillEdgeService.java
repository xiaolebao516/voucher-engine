package com.engine.voucher.service;

import cn.hutool.core.util.IdUtil;
import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.config.VoucherMetrics;
import com.engine.voucher.constant.TraceConstant;
import com.engine.voucher.exception.RateLimitUnavailableException;
import com.engine.voucher.exception.RateLimitedException;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;

/**
 * P2 非阻塞秒杀接入服务：
 * <ol>
 *   <li>限流 Lua（token_bucket.lua）：Lettuce 原生异步执行；429 / 503 快速路径不阻塞 Tomcat 线程、不占 MQ 线程池；</li>
 *   <li>预扣 Lua（seckill.lua）：Lettuce 原生异步执行；售罄 / 重复快速返回；</li>
 *   <li>MQ 投递（RabbitTemplate.convertAndSend）：派发至独立有界 {@code mqPublishExecutor}，
 *       严禁阻塞 Lettuce Netty EventLoop；投递失败或队列满时异步执行 {@code seckill_rollback.lua} 补偿库存。</li>
 * </ol>
 *
 * <p>严格保持与 {@code main} 相同的 HTTP 契约（200 文案 / 429 限流 / 503 Fail-Closed）、
 * {@code CorrelationData} 确认回调协议与 {@code X-Trace-Id} 链路透传。
 */
@Slf4j
@Service
public class AsyncSeckillEdgeService {

    private static final DefaultRedisScript<Long> SCRIPT_TOKEN_BUCKET =
            LuaScripts.loadLong("lua/token_bucket.lua");
    private static final String SHA_TOKEN_BUCKET = SCRIPT_TOKEN_BUCKET.getSha1();

    private static final DefaultRedisScript<Long> SCRIPT_SECKILL =
            LuaScripts.loadLong("lua/seckill.lua");
    private static final String SHA_SECKILL = SCRIPT_SECKILL.getSha1();

    private static final DefaultRedisScript<Long> SCRIPT_ROLLBACK =
            LuaScripts.loadLong("lua/seckill_rollback.lua");
    private static final String SHA_ROLLBACK = SCRIPT_ROLLBACK.getSha1();

    private final AsyncRedisLuaExecutor asyncRedis;
    private final RabbitTemplate rabbitTemplate;
    private final VoucherMetrics voucherMetrics;
    private final ThreadPoolTaskExecutor mqPublishExecutor;

    private final boolean rateLimitEnabled;
    private final String userCapacityStr;
    private final String userRateStr;
    private final String globalCapacityStr;
    private final String globalRateStr;

    public AsyncSeckillEdgeService(
            AsyncRedisLuaExecutor asyncRedis,
            RabbitTemplate rabbitTemplate,
            VoucherMetrics voucherMetrics,
            @Qualifier("mqPublishExecutor") ThreadPoolTaskExecutor mqPublishExecutor,
            @Value("${seckill.rate-limit.enabled:true}") boolean rateLimitEnabled,
            @Value("${seckill.rate-limit.user-capacity:5}") int userCapacity,
            @Value("${seckill.rate-limit.user-rate:2}") int userRate,
            @Value("${seckill.rate-limit.global-capacity:1000}") int globalCapacity,
            @Value("${seckill.rate-limit.global-rate:400}") int globalRate) {
        if (userCapacity <= 0 || userRate <= 0 || globalCapacity <= 0 || globalRate <= 0) {
            throw new IllegalArgumentException("令牌桶容量与补充速率必须为正数");
        }
        this.asyncRedis = asyncRedis;
        this.rabbitTemplate = rabbitTemplate;
        this.voucherMetrics = voucherMetrics;
        this.mqPublishExecutor = mqPublishExecutor;
        this.rateLimitEnabled = rateLimitEnabled;
        this.userCapacityStr = String.valueOf(userCapacity);
        this.userRateStr = String.valueOf(userRate);
        this.globalCapacityStr = String.valueOf(globalCapacity);
        this.globalRateStr = String.valueOf(globalRate);
    }

    public CompletableFuture<String> seckillAsync(Long voucherId, Long userId) {
        final String traceId = MDC.get(TraceConstant.TRACE_ID_KEY);
        CompletableFuture<Void> rateGate = checkRateLimitAsync(userId);
        return rateGate.thenCompose(ignored -> executeSeckillLuaAsync(voucherId, userId, traceId));
    }

    private CompletableFuture<Void> checkRateLimitAsync(Long userId) {
        if (!rateLimitEnabled) {
            return CompletableFuture.completedFuture(null);
        }
        String[] keys = new String[]{
                "rate:seckill:{limit}:user:" + userId,
                "rate:seckill:{limit}:global"
        };
        return asyncRedis.evalLongAsync(
                SCRIPT_TOKEN_BUCKET, SHA_TOKEN_BUCKET, keys,
                userCapacityStr, userRateStr, globalCapacityStr, globalRateStr
        ).handle((result, ex) -> {
            if (ex != null || result == null) {
                throw new RateLimitUnavailableException("限流组件执行失败，Redis 可能不可用", ex);
            }
            int code = result.intValue();
            if (code == RateLimiter.USER_DENIED) {
                throw new RateLimitedException("用户请求过多，请稍后重试", "USER");
            }
            if (code == RateLimiter.GLOBAL_DENIED) {
                throw new RateLimitedException("接口繁忙，请稍后重试", "GLOBAL");
            }
            return null;
        });
    }

    private CompletableFuture<String> executeSeckillLuaAsync(Long voucherId, Long userId, String traceId) {
        String[] keys = new String[]{
                "seckill:stock:" + voucherId,
                "seckill:order:" + voucherId
        };
        return asyncRedis.evalLongAsync(
                SCRIPT_SECKILL, SHA_SECKILL, keys, userId.toString()
        ).handle((result, ex) -> {
            if (ex != null || result == null) {
                throw new RateLimitUnavailableException("Redis 预扣执行失败，服务暂时不可用", ex);
            }
            return result;
        }).thenCompose(result -> {
            if (result == 1L) {
                return CompletableFuture.completedFuture("手慢了，优惠券已抢光");
            }
            if (result == 2L) {
                return CompletableFuture.completedFuture("每人限领一张，请勿重复抢购");
            }
            if (result != 0L) {
                return CompletableFuture.completedFuture("系统异常");
            }
            return dispatchOrderToMqAsync(voucherId, userId, traceId);
        });
    }

    private CompletableFuture<String> dispatchOrderToMqAsync(Long voucherId, Long userId, String traceId) {
        long orderId = IdUtil.getSnowflakeNextId();
        // 热路径直接拼装紧凑 JSON，避免每次分配 HashMap + Hutool 反射序列化
        String msgJson = "{\"orderId\":" + orderId
                + ",\"userId\":" + userId
                + ",\"voucherId\":" + voucherId + "}";
        CorrelationData correlationData =
                new CorrelationData("SECKILL:" + orderId + ":" + voucherId + ":" + userId);

        try {
            return CompletableFuture.supplyAsync(() -> {
                if (traceId != null) {
                    MDC.put(TraceConstant.TRACE_ID_KEY, traceId);
                }
                try {
                    rabbitTemplate.convertAndSend(
                            RabbitMqConfig.ORDER_EXCHANGE,
                            RabbitMqConfig.ORDER_CREATE_ROUTING_KEY,
                            msgJson,
                            message -> {
                                if (traceId != null) {
                                    message.getMessageProperties().setHeader(TraceConstant.TRACE_ID_HEADER, traceId);
                                }
                                return message;
                            },
                            correlationData
                    );
                    voucherMetrics.recordAccepted();
                    return "抢券成功，订单号：" + orderId;
                } catch (Exception mqEx) {
                    log.error("P2 异步边缘投递 RabbitMQ 失败，触发 Redis 补偿回滚，orderId={}, userId={}, voucherId={}",
                            orderId, userId, voucherId, mqEx);
                    rollbackRedisAsync(orderId, voucherId, userId);
                    return "系统繁忙，抢券结果待确认，请稍后查询";
                } finally {
                    MDC.remove(TraceConstant.TRACE_ID_KEY);
                }
            }, mqPublishExecutor);
        } catch (RejectedExecutionException rejected) {
            log.error("[ALERT][P2_MQ_EXECUTOR_FULL] mqPublishExecutor 队列已满，触发 Redis 补偿回滚，orderId={}, userId={}, voucherId={}",
                    orderId, userId, voucherId, rejected);
            return rollbackRedisAsync(orderId, voucherId, userId)
                    .thenApply(ignored -> "系统繁忙，抢券结果待确认，请稍后查询");
        }
    }

    private CompletableFuture<Void> rollbackRedisAsync(long orderId, Long voucherId, Long userId) {
        String[] keys = new String[]{
                "seckill:stock:" + voucherId,
                "seckill:order:" + voucherId
        };
        return asyncRedis.evalLongAsync(SCRIPT_ROLLBACK, SHA_ROLLBACK, keys, userId.toString())
                .handle((val, redisEx) -> {
                    if (redisEx != null) {
                        log.error("MQ投递失败后，Redis回滚也异常，需要依赖定时对账修复，orderId={}, userId={}, voucherId={}",
                                orderId, userId, voucherId, redisEx);
                    }
                    return null;
                });
    }
}
