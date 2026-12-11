package com.engine.voucher.service;

import cn.hutool.core.util.IdUtil;
import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.constant.TraceConstant;
import com.engine.voucher.exception.RateLimitUnavailableException;
import com.engine.voucher.exception.RateLimitedException;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.util.Arrays;

/**
 * P1 独立候选实现：合并限流与预扣 Lua（Redis 2 RTT → 1 RTT）+ 零反射 JSON 拼接。
 *
 * <p>严格保留现有正确性与确认语义：
 * <ul>
 *   <li>零超卖、一人一单、429（USER/GLOBAL）与 503（Redis Fail-Closed）HTTP 契约不变；</li>
 *   <li>RabbitMQ Publisher Confirm（correlated + returns + mandatory）与
 *       {@code seckill_rollback.lua} 补偿机制 100% 保留，不放宽确认语义；</li>
 *   <li>通过 {@code seckill.p1.unified-lua-enabled} 开关可与原 2-RTT 路径同 jar A/B 对照。</li>
 * </ul>
 */
@Slf4j
@Service
public class UnifiedSeckillService {

    public static final long CODE_USER_RATE_LIMITED = -1L;
    public static final long CODE_GLOBAL_RATE_LIMITED = -2L;
    public static final long CODE_SUCCESS = 0L;
    public static final long CODE_SOLD_OUT = 1L;
    public static final long CODE_DUPLICATE = 2L;

    static final DefaultRedisScript<Long> UNIFIED_SECKILL_SCRIPT =
            LuaScripts.loadLong("lua/seckill_unified.lua");
    private static final DefaultRedisScript<Long> SECKILL_SCRIPT_ROLLBACK =
            LuaScripts.loadLong("lua/seckill_rollback.lua");

    private final StringRedisTemplate stringRedisTemplate;
    private final RabbitTemplate rabbitTemplate;
    private final boolean rateLimitEnabled;
    private final int userCapacity;
    private final int userRate;
    private final int globalCapacity;
    private final int globalRate;

    public UnifiedSeckillService(
            StringRedisTemplate stringRedisTemplate,
            RabbitTemplate rabbitTemplate,
            @Value("${seckill.rate-limit.enabled:true}") boolean rateLimitEnabled,
            @Value("${seckill.rate-limit.user-capacity:5}") int userCapacity,
            @Value("${seckill.rate-limit.user-rate:2}") int userRate,
            @Value("${seckill.rate-limit.global-capacity:200}") int globalCapacity,
            @Value("${seckill.rate-limit.global-rate:180}") int globalRate) {
        if (rateLimitEnabled) {
            validateParameters(userCapacity, userRate, globalCapacity, globalRate);
        }
        this.stringRedisTemplate = stringRedisTemplate;
        this.rabbitTemplate = rabbitTemplate;
        this.rateLimitEnabled = rateLimitEnabled;
        this.userCapacity = userCapacity;
        this.userRate = userRate;
        this.globalCapacity = globalCapacity;
        this.globalRate = globalRate;
    }

    public String seckillByRedis(Long voucherId, Long userId) {
        return seckillByRedis(voucherId, userId, rateLimitEnabled,
                userCapacity, userRate, globalCapacity, globalRate);
    }

    /**
     * 显式参数版本，供集成测试与边界验证使用。
     */
    public String seckillByRedis(Long voucherId, Long userId, boolean enableRateLimit,
                                 int uCap, int uRate, int gCap, int gRate) {
        if (enableRateLimit) {
            validateParameters(uCap, uRate, gCap, gRate);
        }

        Long result;
        try {
            result = stringRedisTemplate.execute(
                    UNIFIED_SECKILL_SCRIPT,
                    Arrays.asList(
                            "rate:seckill:{limit}:user:" + userId,
                            "rate:seckill:{limit}:global",
                            "seckill:stock:" + voucherId,
                            "seckill:order:" + voucherId
                    ),
                    String.valueOf(userId),
                    enableRateLimit ? "1" : "0",
                    String.valueOf(uCap),
                    String.valueOf(uRate),
                    String.valueOf(gCap),
                    String.valueOf(gRate)
            );
        } catch (Exception e) {
            // 与原 RateLimiter 保持一致的 Fail-Closed 语义：Redis 不可用返回 503
            throw new RateLimitUnavailableException("抢券合并脚本执行失败，Redis 可能不可用", e);
        }

        if (result == null) {
            throw new RateLimitUnavailableException("抢券合并脚本返回为空", null);
        }
        if (result == CODE_USER_RATE_LIMITED) {
            throw new RateLimitedException("用户请求过多，请稍后重试", "USER");
        }
        if (result == CODE_GLOBAL_RATE_LIMITED) {
            throw new RateLimitedException("接口繁忙，请稍后重试", "GLOBAL");
        }
        if (result == CODE_SOLD_OUT) {
            return "手慢了，优惠券已抢光";
        }
        if (result == CODE_DUPLICATE) {
            return "每人限领一张，请勿重复抢购";
        }
        if (result == CODE_SUCCESS) {
            long orderId = IdUtil.getSnowflakeNextId();
            String msgJson = buildOrderMessageJson(orderId, userId, voucherId);
            String traceId = MDC.get(TraceConstant.TRACE_ID_KEY);
            try {
                rabbitTemplate.convertAndSend(
                        RabbitMqConfig.ORDER_EXCHANGE,
                        RabbitMqConfig.ORDER_CREATE_ROUTING_KEY,
                        msgJson,
                        message -> {
                            if (traceId != null) {
                                message.getMessageProperties()
                                        .setHeader(TraceConstant.TRACE_ID_HEADER, traceId);
                            }
                            return message;
                        },
                        new CorrelationData("SECKILL:" + orderId + ":" + voucherId + ":" + userId)
                );
            } catch (Exception mqEx) {
                log.error("[ALERT][SECKILL_MQ_SEND_FAIL] MQ 投递异常，回滚 Redis 预扣，orderId={}, userId={}, voucherId={}",
                        orderId, userId, voucherId, mqEx);
                try {
                    stringRedisTemplate.execute(
                            SECKILL_SCRIPT_ROLLBACK,
                            Arrays.asList("seckill:stock:" + voucherId, "seckill:order:" + voucherId),
                            String.valueOf(userId)
                    );
                } catch (Exception redisEx) {
                    log.error("[ALERT][SECKILL_ROLLBACK_FAIL] MQ 投递失败后 Redis 回滚异常，需对账修复，orderId={}, userId={}, voucherId={}",
                            orderId, userId, voucherId, redisEx);
                }
                return "系统繁忙，抢券结果待确认，请稍后查询";
            }
            return "抢券成功，订单号：" + orderId;
        }
        return "系统异常";
    }

    /**
     * 零反射紧凑 JSON 构造，避免热路径上 HashMap 分配与 Hutool JSONUtil 反射序列化开销。
     * 字段名与类型与原 HashMap 序列化输出完全一致，保证 OrderCreateConsumer 100% 兼容。
     */
    static String buildOrderMessageJson(long orderId, Long userId, Long voucherId) {
        return "{\"orderId\":" + orderId
                + ",\"userId\":" + userId
                + ",\"voucherId\":" + voucherId + "}";
    }

    private static void validateParameters(int userCapacity, int userRate,
                                           int globalCapacity, int globalRate) {
        if (userCapacity <= 0 || userRate <= 0 || globalCapacity <= 0 || globalRate <= 0) {
            throw new IllegalArgumentException("令牌桶容量与补充速率必须为正数");
        }
    }
}
