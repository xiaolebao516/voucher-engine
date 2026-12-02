package com.engine.voucher.service;

import cn.hutool.core.util.IdUtil;
import cn.hutool.json.JSONUtil;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.VoucherMetrics;
import com.engine.voucher.constant.TraceConstant;
import com.engine.voucher.entity.Voucher;
import com.engine.voucher.entity.VoucherOrder;
import com.engine.voucher.exception.RateLimitedException;
import com.engine.voucher.mapper.VoucherMapper;
import com.engine.voucher.mapper.VoucherOrderMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements VoucherOrderService {
    private static final DefaultRedisScript<Long> SECKILL_SCRIPT = LuaScripts.loadLong("lua/seckill.lua");
    private static final String PENDING_LIMIT = "10000";

    private final StringRedisTemplate stringRedisTemplate;
    private final InitialOrderPublisher initialOrderPublisher;
    private final VoucherOrderMapper voucherOrderMapper;
    private final VoucherMapper voucherMapper;
    private final RateLimiter rateLimiter;
    private final StockBucketService stockBucketService;
    private final VoucherMetrics voucherMetrics;
    private final LocalMessageService localMessageService;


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
                // 校验“一人一单”（先在代码层拦一道，减少无效更新）
                 Long count = lambdaQuery().eq(VoucherOrder::getUserId, userId).eq(VoucherOrder::getVoucherId, voucherId).count();
                // 如果 count > 0，直接 return "每人限领一张，请勿重复抢购";
                if (count > 0) return "每人限领一张，请勿重复抢购";
                // 创建订单并写入 tb_voucher_order 表
                VoucherOrder order = new VoucherOrder();
                order.setId(IdUtil.getSnowflakeNextId());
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

        String orderId = IdUtil.getSnowflakeNextIdStr();
        String payload = JSONUtil.createObj()
                .set("orderId", orderId)
                .set("userId", userId.toString())
                .set("voucherId", voucherId.toString())
                .set("traceId", MDC.get(TraceConstant.TRACE_ID_KEY))
                .toString();
        Long result;
        try {
            result = stringRedisTemplate.execute(SECKILL_SCRIPT,
                    List.of("seckill:stock:" + voucherId, "seckill:order:" + voucherId,
                            InitialOrderPublisher.PENDING, InitialOrderPublisher.ATTEMPTS),
                    userId.toString(), payload, InitialOrderPublisher.INITIAL_GRACE_MS, PENDING_LIMIT);
        } catch (DataAccessException e) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "抢券结果待查询", e);
        }
        if (Long.valueOf(1L).equals(result)) return "手慢了，优惠券已抢光";
        if (Long.valueOf(2L).equals(result)) return "每人限领一张，请勿重复抢购";
        if (Long.valueOf(3L).equals(result)) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "待投递订单积压，请稍后重试");
        }
        if (Long.valueOf(0L).equals(result)) {
            initialOrderPublisher.dispatch(payload);
            voucherMetrics.recordAccepted();
            return "已受理，订单待确认，订单号：" + orderId;
        }
        throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "抢券结果待查询");
    }

    @Override
    public Map<String, Object> findSeckillOrder(Long voucherId, Long userId) {
        VoucherOrder order = lambdaQuery().select(VoucherOrder::getId, VoucherOrder::getStatus)
                .eq(VoucherOrder::getUserId, userId)
                .eq(VoucherOrder::getVoucherId, voucherId)
                .one();
        if (order == null) {
            return Map.of("message", "尚未查到订单，请稍后查询");
        }
        return Map.of("orderId", order.getId().toString(), "status", order.getStatus());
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
