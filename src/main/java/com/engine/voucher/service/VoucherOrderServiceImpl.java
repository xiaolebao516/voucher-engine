package com.engine.voucher.service;

import cn.hutool.json.JSONUtil;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.config.VoucherMetrics;
import com.engine.voucher.constant.TraceConstant;
import com.engine.voucher.entity.Voucher;
import com.engine.voucher.entity.VoucherOrder;
import com.engine.voucher.exception.RateLimitedException;
import com.engine.voucher.mapper.VoucherMapper;
import com.engine.voucher.mapper.VoucherOrderMapper;
import com.engine.voucher.task.SeckillPendingRecoveryTask;
import com.engine.voucher.util.MonotonicSnowflake;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements VoucherOrderService {
    // 类成员变量区域：提前加载 Lua 脚本
    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;

    static {
        SECKILL_SCRIPT = LuaScripts.loadLong("lua/seckill.lua");
    }

    private final StringRedisTemplate stringRedisTemplate;
    private final RabbitTemplate rabbitTemplate;
    private final VoucherOrderMapper voucherOrderMapper;
    private final VoucherMapper voucherMapper;
    private final RateLimiter rateLimiter;
    private final StockBucketService stockBucketService;
    private final VoucherMetrics voucherMetrics;
    private final LocalMessageService localMessageService;

    @Value("${seckill.mq.order-queue-shards:4}")
    private int orderQueueShards = 4;


    @Override
    public String seckillByDb(Long voucherId, Long userId) {
        try {
            return stockBucketService.execute(voucherId, userId, (bucketId, status) -> {
                // 校验优惠券是否存在、状态是否为上架(status == 1)、当前时间是否在 beginTime 和 endTime 之间
                Voucher voucher = voucherMapper.selectById(voucherId);
                if (voucher == null) return "优惠券不存在";
                if (!Integer.valueOf(1).equals(voucher.getStatus())) return "优惠券未上架或已下架";
                if (LocalDateTime.now().isAfter(voucher.getEndTime()) || LocalDateTime.now().isBefore(voucher.getBeginTime()))
                    return "不在抢购时间范围内";
                // 校验“一人一单”（先在代码层拦一道，减少无效更新；忽略已补偿作废墓碑 status=4）
                Long count = lambdaQuery()
                        .eq(VoucherOrder::getUserId, userId)
                        .eq(VoucherOrder::getVoucherId, voucherId)
                        .ne(VoucherOrder::getStatus, SeckillPendingRecoveryTask.STATUS_COMPENSATED_CANCELLED)
                        .count();
                // 如果 count > 0，直接 return "每人限领一张，请勿重复抢购";
                if (count > 0) return "每人限领一张，请勿重复抢购";
                // 创建订单并写入 tb_voucher_order 表
                VoucherOrder order = new VoucherOrder();
                order.setId(MonotonicSnowflake.nextId());
                order.setVoucherId(voucherId);
                order.setStockBucketId(bucketId);
                order.setUserId(userId);
                order.setCreateTime(LocalDateTime.now());
                order.setStatus(0);
                try {
                    save(order);
                }
                catch (DuplicateKeyException e) {
                    // 只有业务唯一键 uk_user_voucher(user_id, voucher_id) 冲突才是「重复下单」。
                    // 主键等其它冲突说明雪花 ID 或数据本身异常，必须原样抛出，不能被业务文案掩盖。
                    if (!isDuplicateOrder(e)) {
                        throw e;
                    }
                    // 事务里已执行的语句要回滚；正常返回文案，不能抛异常（否则变成 HTTP 500）。
                    status.setRollbackOnly();
                    return "每人限领一张，请勿重复抢购";
                }
                // 与异步路径保持订单唯一键 -> 库存行的加锁顺序。
                stockBucketService.deduct(voucherId, bucketId);
                return "抢券成功";
            });
        } catch (StockBucketService.StockExhaustedException e) {
            return "手慢了，优惠券已抢光";
        }
    }

    /**
     * 判断唯一键冲突是否来自业务唯一键 uk_user_voucher。
     * MySQL 错误信息形如 "Duplicate entry '999999-1' for key 'tb_voucher_order.uk_user_voucher'"，
     * 主键冲突则是 "... for key 'tb_voucher_order.PRIMARY'"。按 key 名判断比解析值更稳，
     * 也避免把真正的系统异常当成重复下单吞掉。
     */
    static boolean isDuplicateOrder(DuplicateKeyException e) {
        String message = e.getMostSpecificCause().getMessage();
        return message != null && message.contains("uk_user_voucher");
    }

    @Override
    public String seckillByRedis(Long voucherId, Long userId) {
        // 令牌桶限流：先扣用户桶，再扣全局桶。
        // 正常限流抛 RateLimitedException(429)，Redis 故障抛 RateLimitUnavailableException(503)。
        int tokenResult = rateLimiter.tryAcquire(userId);
        if (tokenResult == RateLimiter.USER_DENIED) {
            throw new RateLimitedException("用户请求过多，请稍后重试", "USER");
        }
        if (tokenResult == RateLimiter.GLOBAL_DENIED) {
            throw new RateLimitedException("接口繁忙，请稍后重试", "GLOBAL");
        }

        // 预先在纯 CPU 生成单调雪花订单号（~50ns，零 I/O），与库存预扣、用户集合在同一次 Lua（同条 Redis AOF）
        // 原子写入 seckill:pending:{voucherId}，作为崩溃/断连不确定态的持久化恢复依据（零额外 RTT）。
        long orderId = MonotonicSnowflake.nextId();
        long nowMs = System.currentTimeMillis();
        String pendingKey = PendingOrderTracker.pendingKey(voucherId);
        String fenceKey = PendingOrderTracker.reconcileFenceKey(voucherId);

        // 执行 Lua 脚本（原子预扣库存 + 用户去重 + 写入持久化 pending 凭据 + 若存在对账栅栏则原子击碎）
        Long result = stringRedisTemplate.execute(SECKILL_SCRIPT,
                Arrays.asList("seckill:stock:" + voucherId, "seckill:order:" + voucherId, pendingKey, fenceKey),
                userId.toString(), Long.toString(orderId), Long.toString(nowMs));

        // 根据 Lua 脚本的返回值判断结果
        if (Long.valueOf(1L).equals(result)) return "手慢了，优惠券已抢光";
        if (Long.valueOf(2L).equals(result)) return "每人限领一张，请勿重复抢购";
        if (Long.valueOf(0L).equals(result)) {
            try {
                // 1. 零反射拼接与原 JSON 结构完全一致的消息体，消除热路径 HashMap + Hutool 反射序列化开销
                String msgJson = new StringBuilder(80)
                        .append("{\"orderId\":").append(orderId)
                        .append(",\"userId\":").append(userId)
                        .append(",\"voucherId\":").append(voucherId)
                        .append('}')
                        .toString();

                // 2. 发送到 RabbitMQ 异步下单持久化分片队列（按 orderId 确定性分片，与恢复重投保持同分片）
                String traceId = MDC.get(TraceConstant.TRACE_ID_KEY);
                String routingKey = RabbitMqConfig.orderCreateRoutingKey(orderId, orderQueueShards);
                rabbitTemplate.convertAndSend(
                        RabbitMqConfig.ORDER_EXCHANGE,
                        routingKey,
                        msgJson,
                        message -> {
                            if (traceId != null) {
                                message.getMessageProperties().setHeader(TraceConstant.TRACE_ID_HEADER, traceId);
                            }
                            return message;
                        },
                        new CorrelationData("SECKILL:" + orderId + ":" + voucherId + ":" + userId)
                );
            }
            catch (Exception publishFailure) {
                // 同步发送异常同样不是全局未入队证明：消息可能已进入内核缓冲/Broker，或并发恢复任务
                // 已携带相同 orderId 重投并落库。禁止在此直接回滚 Redis 库存或用户去重集合，
                // 保留持久化 pending 凭据统一由 SeckillPendingRecoveryTask 与 MySQL 终态唯一裁决。
                log.warn("[SECKILL_MQ_PUBLISH_INCOMPLETE] 抢券消息初始投递异常，保留持久化 pending 凭据交由恢复任务裁决，orderId={}, voucherId={}, userId={}",
                        orderId, voucherId, userId, publishFailure);
                return "系统繁忙，抢券结果待确认，请稍后查询";
            }

            voucherMetrics.recordAccepted(nowMs);
            return "抢券成功，订单号：" + orderId;
        }
        return "系统异常";
    }

    @Override
    public String verifyOrder(Long orderId) {
        int updated = voucherOrderMapper.verifyOrder(orderId);
        if (updated == 0) {
            return "核销失败：订单不存在、已核销或已超时过期";
        }
        return "核销成功";
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public boolean refundOrderInDb(Long orderId, Long voucherId) {
        return refundOrder(orderId, voucherId, false);
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public boolean refundOrderAndEnqueueRedis(Long orderId, Long voucherId) {
        return refundOrder(orderId, voucherId, true);
    }

    private boolean refundOrder(Long orderId, Long voucherId, boolean enqueueRedis) {
        int updated = voucherOrderMapper.timeoutOrder(orderId);
        if (updated == 0) {
            return false; // 已经被核销或退过款了
        }
        VoucherOrder order = voucherOrderMapper.selectById(orderId);
        if (order == null || !voucherId.equals(order.getVoucherId())) {
            throw new IllegalStateException("退库订单与优惠券不匹配");
        }
        if (enqueueRedis) {
            // 先写任务，再操作热点库存行；任何一步失败都回滚整个退款事务。
            // exchange/routingKey 为空：这是直接执行 Redis 的本地任务，不是 MQ 消息。
            localMessageService.saveMessage(LocalMessageService.REDIS_REFUND, orderId.toString(),
                    "", "", JSONUtil.toJsonStr(Map.of(
                            "voucherId", voucherId.toString(),
                            "userId", order.getUserId().toString())));
        }
        stockBucketService.refund(voucherId, order.getStockBucketId());
        return true;
    }
}