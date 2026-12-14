package com.engine.voucher.task;

import cn.hutool.json.JSONUtil;
import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.config.VoucherMetrics;
import com.engine.voucher.entity.Voucher;
import com.engine.voucher.mapper.VoucherMapper;
import com.engine.voucher.mapper.VoucherOrderMapper;
import com.engine.voucher.service.PendingOrderTracker;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * 初始下单链路持久化恢复任务（对应 seckill:pending:{voucherId}）：
 * 闭环解决两类异常窗口：
 * 1. MQ 断连导致 Publisher Confirm 出现本地合成 NACK（状态不确定，Broker 可能已入队也可能未入队）；
 * 2. Redis Lua 预扣完成后、MQ 发送前应用进程被 SIGKILL 强杀崩溃。
 *
 * 恢复策略：
 * - 正常快路径在 Broker ACK 后 50ms 内由 PendingOrderTracker 批量 ZREM，本任务扫描空集合，零额外热路径开销；
 * - 超过 grace-ms 仍留在 seckill:pending:{v} 的凭据，批量查 MySQL tb_voucher_order.id：
 *   A) 已落库（无论待核销/已核销/已退还）-> 批量 ZREM + 清理重试计数，零重复投递；
 *   B) 未落库且未超最大重试次数（券仍在架）-> 以原 orderId 安全幂等重投 RabbitMQ，并推迟 score 做退避；
 *   C) 超过最大重试次数或券已下架且按 (user_id, voucher_id) 确认无单 -> 原子执行 seckill_rollback.lua 兜底补偿并告警。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillPendingRecoveryTask {

    private static final String RECOVERY_LOCK_KEY = "lock:seckill:pending_recovery";
    private static final int MAX_ROUNDS_PER_VOUCHER = 10;
    private static final long RETRY_HASH_TTL_DAYS = 7L;
    private static final DefaultRedisScript<Long> SECKILL_ROLLBACK_SCRIPT =
            LuaScripts.loadLong("lua/seckill_rollback.lua");

    private final VoucherMapper voucherMapper;
    private final VoucherOrderMapper voucherOrderMapper;
    private final StringRedisTemplate stringRedisTemplate;
    private final RabbitTemplate rabbitTemplate;
    private final RedissonClient redissonClient;
    private final VoucherMetrics voucherMetrics;

    @Value("${seckill.pending-recovery.enabled:true}")
    private boolean enabled;

    @Value("${seckill.pending-recovery.grace-ms:3000}")
    private long graceMs;

    @Value("${seckill.pending-recovery.batch-size:200}")
    private int batchSize;

    @Value("${seckill.pending-recovery.max-retries:5}")
    private int maxRetries;

    @Value("${seckill.pending-recovery.retry-backoff-ms:3000}")
    private long retryBackoffMs;

    public record RecoveryStats(int alreadyCommittedCleared, int republished, int compensated, int malformedCleared) {
        public int totalProcessed() {
            return alreadyCommittedCleared + republished + compensated + malformedCleared;
        }
    }

    private record ParsedPending(String member, long orderId, long userId) {}

    @Scheduled(fixedDelayString = "${seckill.pending-recovery.fixed-delay-ms:1000}")
    public void scanAndRecover() {
        if (!enabled) {
            return;
        }
        RLock lock = redissonClient.getLock(RECOVERY_LOCK_KEY);
        boolean acquired = false;
        try {
            acquired = lock.tryLock();
            if (!acquired) {
                return;
            }
            List<Long> voucherIds = voucherMapper.selectAllIds();
            if (voucherIds == null || voucherIds.isEmpty()) {
                return;
            }
            long cutoff = System.currentTimeMillis() - graceMs;
            for (Long voucherId : voucherIds) {
                if (voucherId == null) {
                    continue;
                }
                for (int round = 0; round < MAX_ROUNDS_PER_VOUCHER; round++) {
                    RecoveryStats stats = recoverVoucherOnce(voucherId, cutoff);
                    if (stats.totalProcessed() < batchSize) {
                        break;
                    }
                }
            }
        } catch (Exception e) {
            log.warn("[ALERT][SECKILL_PENDING_RECOVERY_ERROR] 待确认下单恢复任务本轮异常，待下轮重试", e);
        } finally {
            if (acquired) {
                try {
                    if (lock.isHeldByCurrentThread()) {
                        lock.unlock();
                    }
                } catch (Exception e) {
                    log.warn("pending 恢复锁释放失败，等待锁自动过期", e);
                }
            }
        }
    }

    /** 供定时任务与测试调用：按指定 cutoff 时间戳扫描并处理单券最多一个批次的待恢复凭据（Redis Hash HSCAN，零跳表开销）。 */
    public RecoveryStats recoverVoucherOnce(long voucherId, long cutoffEpochMs) {
        String pendingKey = PendingOrderTracker.pendingKey(voucherId);
        Long totalLen = stringRedisTemplate.opsForHash().size(pendingKey);
        if (totalLen == null || totalLen == 0L) {
            return new RecoveryStats(0, 0, 0, 0);
        }

        List<ParsedPending> valid = new ArrayList<>();
        List<String> malformed = new ArrayList<>();
        try (Cursor<Map.Entry<Object, Object>> cursor = stringRedisTemplate.opsForHash().scan(
                pendingKey, ScanOptions.scanOptions().count(Math.max(batchSize, 200)).build())) {
            while (cursor.hasNext() && (valid.size() + malformed.size()) < batchSize) {
                Map.Entry<Object, Object> e = cursor.next();
                String field = e.getKey() != null ? e.getKey().toString() : null;
                String valStr = e.getValue() != null ? e.getValue().toString() : null;
                long ts;
                try {
                    ts = Long.parseLong(valStr);
                } catch (Exception ex) {
                    if (field != null) {
                        malformed.add(field);
                    }
                    continue;
                }
                if (ts > cutoffEpochMs) {
                    continue;
                }
                ParsedPending parsed = parseMember(field);
                if (parsed == null) {
                    malformed.add(field);
                } else {
                    valid.add(parsed);
                }
            }
        }

        if (valid.isEmpty() && malformed.isEmpty()) {
            return new RecoveryStats(0, 0, 0, 0);
        }

        if (!malformed.isEmpty()) {
            log.warn("[PENDING_RECOVERY_MALFORMED] 清理非法 pending 凭据，voucherId={}, count={}", voucherId, malformed.size());
            stringRedisTemplate.opsForHash().delete(pendingKey, malformed.toArray());
        }
        if (valid.isEmpty()) {
            return new RecoveryStats(0, 0, 0, malformed.size());
        }

        List<Long> orderIds = valid.stream().map(ParsedPending::orderId).toList();
        Set<Long> existingIds = new HashSet<>(voucherOrderMapper.selectExistingIds(orderIds));

        List<String> committedMembers = new ArrayList<>();
        List<ParsedPending> missingInDb = new ArrayList<>();
        for (ParsedPending item : valid) {
            if (existingIds.contains(item.orderId())) {
                committedMembers.add(item.member());
            } else {
                missingInDb.add(item);
            }
        }

        String retryKey = PendingOrderTracker.pendingRetryKey(voucherId);
        if (!committedMembers.isEmpty()) {
            Object[] arr = committedMembers.toArray();
            stringRedisTemplate.opsForHash().delete(pendingKey, arr);
            stringRedisTemplate.opsForHash().delete(retryKey, arr);
            voucherMetrics.recordPendingAlreadyCommitted(committedMembers.size());
            log.info("[PENDING_RECOVERY_CLEARED] 查库确认已落库，批量清理 pending 凭据，voucherId={}, count={}",
                    voucherId, committedMembers.size());
        }

        if (missingInDb.isEmpty()) {
            return new RecoveryStats(committedMembers.size(), 0, 0, malformed.size());
        }

        Voucher voucher = voucherMapper.selectById(voucherId);
        boolean voucherOnline = voucher != null && Integer.valueOf(1).equals(voucher.getStatus());
        long nowMs = System.currentTimeMillis();
        int republished = 0;
        int compensated = 0;
        int extraCommitted = 0;

        for (ParsedPending item : missingInDb) {
            int currentRetries = readRetryCount(retryKey, item.member());
            if (voucherOnline && currentRetries < maxRetries) {
                // 安全幂等重投：使用完全相同的 orderId，消费者主键与 uk_user_voucher 保证 100% 幂等
                boolean sent = republishOrder(voucherId, item);
                stringRedisTemplate.opsForHash().increment(retryKey, item.member(), 1L);
                stringRedisTemplate.expire(retryKey, RETRY_HASH_TTL_DAYS, TimeUnit.DAYS);
                // 推迟时间戳做退避，给消费者落库窗口，避免下一秒立即重复扫描
                stringRedisTemplate.opsForHash().put(pendingKey, item.member(), Long.toString(nowMs + retryBackoffMs));
                if (sent) {
                    republished++;
                }
            } else {
                // 超过最大重试次数或券已下架：按 (user_id, voucher_id) 二次确认确实无单再原子补偿 Redis
                int existingByUser = voucherOrderMapper.countByUserAndVoucher(item.userId(), voucherId);
                if (existingByUser > 0) {
                    stringRedisTemplate.opsForHash().delete(pendingKey, item.member());
                    stringRedisTemplate.opsForHash().delete(retryKey, item.member());
                    extraCommitted++;
                    voucherMetrics.recordPendingAlreadyCommitted(1);
                    log.info("[PENDING_RECOVERY_USER_COMMITTED] 同用户已存在有效订单，清理 pending 凭据不回滚库存，voucherId={}, orderId={}, userId={}",
                            voucherId, item.orderId(), item.userId());
                } else {
                    Long rb = stringRedisTemplate.execute(
                            SECKILL_ROLLBACK_SCRIPT,
                            Arrays.asList("seckill:stock:" + voucherId, "seckill:order:" + voucherId, pendingKey),
                            Long.toString(item.userId()), item.member()
                    );
                    stringRedisTemplate.opsForHash().delete(retryKey, item.member());
                    compensated++;
                    voucherMetrics.recordPendingCompensated(1);
                    log.error("[ALERT][SECKILL_PENDING_COMPENSATED] 待恢复订单超过重试上限或券已下架，已原子补偿Redis并清理pending，voucherId={}, orderId={}, userId={}, voucherOnline={}, retries={}, rollbackCode={}",
                            voucherId, item.orderId(), item.userId(), voucherOnline, currentRetries, rb);
                }
            }
        }

        if (republished > 0) {
            voucherMetrics.recordPendingRepublished(republished);
        }
        return new RecoveryStats(committedMembers.size() + extraCommitted, republished, compensated, malformed.size());
    }

    private boolean republishOrder(long voucherId, ParsedPending item) {
        try {
            Map<String, Object> msgMap = new HashMap<>(4);
            msgMap.put("orderId", item.orderId());
            msgMap.put("userId", item.userId());
            msgMap.put("voucherId", voucherId);
            String msgJson = JSONUtil.toJsonStr(msgMap);
            rabbitTemplate.convertAndSend(
                    RabbitMqConfig.ORDER_EXCHANGE,
                    RabbitMqConfig.ORDER_CREATE_ROUTING_KEY,
                    msgJson,
                    new CorrelationData("PENDING_RETRY:" + item.orderId() + ":" + voucherId + ":" + item.userId())
            );
            log.warn("[PENDING_RECOVERY_REPUBLISH] 自动安全重投未落库 pending 订单，voucherId={}, orderId={}, userId={}",
                    voucherId, item.orderId(), item.userId());
            return true;
        } catch (Exception e) {
            log.error("[ALERT][SECKILL_PENDING_REPUBLISH_ERR] 重投 pending 订单到 MQ 失败，将在退避后继续重试，voucherId={}, orderId={}",
                    voucherId, item.orderId(), e);
            return false;
        }
    }

    private int readRetryCount(String retryKey, String member) {
        Object val = stringRedisTemplate.opsForHash().get(retryKey, member);
        if (val == null) {
            return 0;
        }
        try {
            return Integer.parseInt(val.toString());
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private static ParsedPending parseMember(String member) {
        if (member == null) {
            return null;
        }
        int sep = member.indexOf(':');
        if (sep <= 0 || sep >= member.length() - 1) {
            return null;
        }
        try {
            long oid = Long.parseLong(member.substring(0, sep));
            long uid = Long.parseLong(member.substring(sep + 1));
            return new ParsedPending(member, oid, uid);
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
