package com.engine.voucher.task;

import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.entity.LocalMessage;
import com.engine.voucher.mapper.LocalMessageMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.List;

/** 退款已提交后独立执行 Redis 补偿；不持有退款事务或数据库连接等待 Redis。 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RedisRefundRelayTask {

    private static final int BATCH_SIZE = 100;
    private static final DefaultRedisScript<Long> REFUND_SCRIPT =
            LuaScripts.loadLong("lua/seckill_refund_outbox.lua");

    private final LocalMessageMapper localMessageMapper;
    private final StringRedisTemplate redis;
    private final RedissonClient redissonClient;

    @Scheduled(fixedDelay = 3000)
    public void relay() {
        RLock lock = redissonClient.getLock("lock:local_message:redis_refund");
        boolean acquired = false;
        try {
            // Redis 故障时本轮跳过，任务仍持久化在 MySQL，恢复后继续扫描。
            acquired = lock.tryLock();
            if (!acquired) {
                return;
            }
            List<LocalMessage> batch = localMessageMapper.selectPendingRedisRefunds(
                    LocalDateTime.now(), BATCH_SIZE);
            for (LocalMessage msg : batch) {
                if (!dispatch(msg)) {
                    // 外部调用异常可能意味着 Redis/DB 整体不可用，避免每条任务都阻塞超时。
                    break;
                }
            }
        } catch (Exception e) {
            log.warn("[ALERT][REDIS_REFUND_RELAY_ERROR] 本轮补偿扫描失败，待任务重试", e);
        } finally {
            if (acquired) {
                try {
                    if (lock.isHeldByCurrentThread()) {
                        lock.unlock();
                    }
                } catch (Exception e) {
                    log.warn("Redis 补偿扫描锁释放失败，等待锁失效", e);
                }
            }
        }
    }

    private boolean dispatch(LocalMessage msg) {
        try {
            JSONObject payload = JSONUtil.parseObj(msg.getPayload());
            Long voucherId = payload.getLong("voucherId");
            Long userId = payload.getLong("userId");
            Long orderId = Long.valueOf(msg.getBizId());
            if (voucherId == null || userId == null) {
                throw new IllegalArgumentException("补偿任务缺少 voucherId/userId");
            }
            Long result = redis.execute(REFUND_SCRIPT,
                    List.of("seckill:stock:" + voucherId,
                            "seckill:order:" + voucherId,
                            "seckill:refund:" + voucherId),
                    userId.toString(), orderId.toString());
            if (Long.valueOf(0).equals(result) || Long.valueOf(1).equals(result)) {
                // Redis 已执行成功但 DB 更新失败时，重放同一订单ID不会多加库存。
                localMessageMapper.markSent(msg.getId());
                return true;
            }
            // 库存/成员缺失可能是下架或数据丢失，绝不自动重建、猜测成功。
            retry(msg);
            log.warn("[ALERT][REDIS_REFUND_RECONCILE] 补偿未执行，msgId={}, orderId={}, code={}",
                    msg.getId(), orderId, result);
            return true;
        } catch (Exception e) {
            try {
                retry(msg);
            } catch (Exception stateEx) {
                log.error("[ALERT][REDIS_REFUND_RETRY_STATE] 退避状态写入失败，任务仍待处理，msgId={}",
                        msg.getId(), stateEx);
            }
            log.warn("[ALERT][REDIS_REFUND_RETRY] 补偿异常，msgId={}, orderId={}",
                    msg.getId(), msg.getBizId(), e);
            return false;
        }
    }

    private void retry(LocalMessage msg) {
        int count = msg.getRetryCount() == null ? 0 : msg.getRetryCount();
        long delay = Math.min(10L * (1L << Math.min(count, 6)), 600L);
        localMessageMapper.retryRedisRefund(msg.getId(), count, LocalDateTime.now().plusSeconds(delay));
    }
}
