package com.engine.voucher.task;

import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.VoucherMetrics;
import com.engine.voucher.entity.LocalMessage;
import com.engine.voucher.mapper.LocalMessageMapper;
import com.engine.voucher.service.LocalMessageService;
import com.engine.voucher.service.PendingOrderTracker;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

/**
 * 退款已提交后独立执行 Redis 补偿；不持有退款事务或数据库连接等待 Redis。
 * P0 改造：
 * 1. 每轮支持多批次排空（默认 500 条/批 × 最多 20 轮/tick，500ms 间隔）；
 * 2. 使用 Redis Pipeline + EVALSHA 批量执行幂等退库脚本；
 * 3. 成功记录合并为单条 batchMarkSent SQL，突破原 33.3/s 退库上限。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RedisRefundRelayTask {

    private static final DefaultRedisScript<Long> REFUND_SCRIPT =
            LuaScripts.loadLong("lua/seckill_refund_outbox.lua");

    private final LocalMessageMapper localMessageMapper;
    private final StringRedisTemplate redis;
    private final RedissonClient redissonClient;
    private final VoucherMetrics voucherMetrics;

    @Value("${seckill.refund-relay.enabled:true}")
    private boolean enabled;

    @Value("${seckill.refund-relay.batch-size:500}")
    private int batchSize;

    @Value("${seckill.refund-relay.max-rounds-per-tick:20}")
    private int maxRoundsPerTick;

    private record ParsedRefund(LocalMessage msg, Long voucherId, Long userId, Long orderId) {}

    @Scheduled(fixedDelayString = "${seckill.refund-relay.fixed-delay-ms:500}")
    public void relay() {
        if (!enabled) {
            return;
        }
        RLock lock = redissonClient.getLock("lock:local_message:redis_refund");
        boolean acquired = false;
        try {
            // Redis 故障时本轮跳过，任务仍持久化在 MySQL，恢复后继续扫描。
            acquired = lock.tryLock();
            if (!acquired) {
                return;
            }
            for (int round = 0; round < maxRoundsPerTick; round++) {
                int processed = relayOneBatch();
                if (processed < batchSize) {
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

    /** 供定时任务与测试调用：拉取并流水线补偿最多一个批次。 */
    public int relayOneBatch() {
        return relayOneBatch(LocalDateTime.now());
    }

    /** 供确定性边界测试指定扫描时间戳调用：统一按整秒口径查询到期任务。 */
    public int relayOneBatch(LocalDateTime scanTime) {
        LocalDateTime effectiveNow = LocalMessageService.immediateRetryTime(scanTime);
        List<LocalMessage> batch = localMessageMapper.selectPendingRedisRefunds(
                effectiveNow, batchSize);
        if (batch.isEmpty()) {
            return 0;
        }

        List<ParsedRefund> valid = new ArrayList<>(batch.size());
        for (LocalMessage msg : batch) {
            try {
                JSONObject payload = JSONUtil.parseObj(msg.getPayload());
                Long voucherId = payload.getLong("voucherId");
                Long userId = payload.getLong("userId");
                Long orderId = Long.valueOf(msg.getBizId());
                if (voucherId == null || userId == null) {
                    throw new IllegalArgumentException("补偿任务缺少 voucherId/userId");
                }
                valid.add(new ParsedRefund(msg, voucherId, userId, orderId));
            } catch (Exception parseEx) {
                retry(msg, scanTime);
                log.warn("[ALERT][REDIS_REFUND_RETRY] 补偿任务载荷非法，msgId={}, orderId={}",
                        msg.getId(), msg.getBizId(), parseEx);
            }
        }
        if (valid.isEmpty()) {
            return batch.size();
        }

        List<Object> results;
        try {
            results = executePipelinedEval(valid);
        } catch (Exception pipeEx) {
            // 可能是 Redis 重启后脚本缓存清空（NOSCRIPT）或连接中断：尝试加载脚本后重试一次，仍失败则回退逐条
            if (isNoScript(pipeEx)) {
                try {
                    loadRefundScript();
                    results = executePipelinedEval(valid);
                } catch (Exception retryEx) {
                    log.warn("[ALERT][REDIS_REFUND_PIPELINE_FALLBACK] 流水线重试失败，回退逐条执行", retryEx);
                    fallbackSequential(valid, scanTime);
                    return batch.size();
                }
            } else {
                log.warn("[ALERT][REDIS_REFUND_PIPELINE_FALLBACK] 流水线执行异常，回退逐条执行", pipeEx);
                fallbackSequential(valid, scanTime);
                return batch.size();
            }
        }

        if (results == null || results.size() != valid.size()) {
            fallbackSequential(valid, scanTime);
            return batch.size();
        }

        List<Long> succeededIds = new ArrayList<>(valid.size());
        for (int i = 0; i < valid.size(); i++) {
            ParsedRefund item = valid.get(i);
            Object raw = results.get(i);
            if (raw instanceof Long code && (code == 0L || code == 1L)) {
                succeededIds.add(item.msg().getId());
            } else if (raw instanceof Long code) {
                // 库存/成员缺失可能是下架或数据丢失，绝不自动重建、猜测成功。
                retry(item.msg(), scanTime);
                log.warn("[ALERT][REDIS_REFUND_RECONCILE] 补偿未执行，msgId={}, orderId={}, code={}",
                        item.msg().getId(), item.orderId(), code);
            } else {
                // 单条结果异常（如管道内个别命令报错）
                retry(item.msg(), scanTime);
                log.warn("[ALERT][REDIS_REFUND_RETRY] 流水线单条补偿返回异常，msgId={}, orderId={}, raw={}",
                        item.msg().getId(), item.orderId(), raw);
            }
        }

        if (!succeededIds.isEmpty()) {
            localMessageMapper.batchMarkSent(succeededIds);
            voucherMetrics.recordActivity();
        }
        return batch.size();
    }

    private List<Object> executePipelinedEval(List<ParsedRefund> items) {
        byte[] sha1 = REFUND_SCRIPT.getSha1().getBytes(StandardCharsets.UTF_8);
        return redis.executePipelined((RedisCallback<Object>) connection -> {
            for (ParsedRefund item : items) {
                byte[] stockKey = ("seckill:stock:" + item.voucherId()).getBytes(StandardCharsets.UTF_8);
                byte[] orderKey = ("seckill:order:" + item.voucherId()).getBytes(StandardCharsets.UTF_8);
                byte[] refundKey = ("seckill:refund:" + item.voucherId()).getBytes(StandardCharsets.UTF_8);
                byte[] fenceKey = PendingOrderTracker.reconcileFenceKey(item.voucherId()).getBytes(StandardCharsets.UTF_8);
                byte[] userArg = item.userId().toString().getBytes(StandardCharsets.UTF_8);
                byte[] orderArg = item.orderId().toString().getBytes(StandardCharsets.UTF_8);
                connection.scriptingCommands().evalSha(sha1, ReturnType.INTEGER, 4,
                        stockKey, orderKey, refundKey, fenceKey, userArg, orderArg);
            }
            return null;
        });
    }

    private void loadRefundScript() {
        byte[] scriptBytes = REFUND_SCRIPT.getScriptAsString().getBytes(StandardCharsets.UTF_8);
        redis.execute((RedisCallback<String>) connection -> connection.scriptingCommands().scriptLoad(scriptBytes));
    }

    private boolean isNoScript(Throwable t) {
        Throwable cur = t;
        while (cur != null) {
            if (cur.getMessage() != null && cur.getMessage().contains("NOSCRIPT")) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    private void fallbackSequential(List<ParsedRefund> items, LocalDateTime scanTime) {
        List<Long> succeededIds = new ArrayList<>();
        for (ParsedRefund item : items) {
            try {
                Long result = redis.execute(REFUND_SCRIPT,
                        List.of("seckill:stock:" + item.voucherId(),
                                "seckill:order:" + item.voucherId(),
                                "seckill:refund:" + item.voucherId(),
                                PendingOrderTracker.reconcileFenceKey(item.voucherId())),
                        item.userId().toString(), item.orderId().toString());
                if (Long.valueOf(0L).equals(result) || Long.valueOf(1L).equals(result)) {
                    succeededIds.add(item.msg().getId());
                } else {
                    retry(item.msg(), scanTime);
                    log.warn("[ALERT][REDIS_REFUND_RECONCILE] 补偿未执行，msgId={}, orderId={}, code={}",
                            item.msg().getId(), item.orderId(), result);
                }
            } catch (Exception e) {
                try {
                    retry(item.msg(), scanTime);
                } catch (Exception stateEx) {
                    log.error("[ALERT][REDIS_REFUND_RETRY_STATE] 退避状态写入失败，任务仍待处理，msgId={}",
                            item.msg().getId(), stateEx);
                }
                log.warn("[ALERT][REDIS_REFUND_RETRY] 补偿异常，msgId={}, orderId={}",
                        item.msg().getId(), item.orderId(), e);
                // 外部调用异常可能意味着 Redis/DB 整体不可用，避免每条任务都阻塞超时。
                break;
            }
        }
        if (!succeededIds.isEmpty()) {
            localMessageMapper.batchMarkSent(succeededIds);
            voucherMetrics.recordActivity();
        }
    }

    private void retry(LocalMessage msg, LocalDateTime now) {
        int count = msg.getRetryCount() == null ? 0 : msg.getRetryCount();
        long delay = Math.min(10L * (1L << Math.min(count, 6)), 600L);
        localMessageMapper.retryRedisRefund(msg.getId(), count, LocalMessageService.delayedRetryTime(now, delay));
    }
}
