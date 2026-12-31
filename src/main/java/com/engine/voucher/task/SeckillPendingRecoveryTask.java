package com.engine.voucher.task;

import cn.hutool.json.JSONUtil;
import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.config.VoucherMetrics;
import com.engine.voucher.entity.Voucher;
import com.engine.voucher.entity.VoucherOrder;
import com.engine.voucher.mapper.VoucherMapper;
import com.engine.voucher.mapper.VoucherOrderMapper;
import com.engine.voucher.service.PendingOrderTracker;
import com.engine.voucher.service.RabbitQueueInspector;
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
import org.springframework.transaction.support.TransactionTemplate;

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
 * 闭环解决两类异常窗口，并彻底消除「补偿竞态（补偿退库后迟到 MQ 消息又落库超卖）」：
 * 1. MQ 断连导致 Publisher Confirm 出现本地合成 NACK（状态不确定，Broker 可能已入队也可能未入队）；
 * 2. Redis Lua 预扣完成后、MQ 发送前应用进程被 SIGKILL 强杀崩溃。
 *
 * 恢复与防竞态状态机：
 * - A) MySQL 已存在真实业务订单（status IN 0/1/2/3）-> 批量 HDEL + 清重试计数，零重复投递、绝不退库；
 * - B) MySQL 已存在上轮中断写下的补偿墓碑（status == 4）-> 幂等补完 seckill_rollback.lua 并清 pending/retry；
 * - C) MySQL 无单且未超最大重试次数（券仍在架）-> 携带原 orderId 安全幂等重投 RabbitMQ，并推迟时间戳退避；
 * - D) 超过最大重试次数或券已下架，准备兜底补偿前强制经过两道线性化围栏：
 *      1) 积压延迟护栏：通过 RabbitQueueInspector 检查下单/重试/死信队列的 ready + unacked 与本机在途消费批次，
 *         只要仍有未消费/未确认消息在途（含 30s 重试队列），拒绝提前作废补偿，仅延后退避等待消费收敛；
 *      2) MySQL 原子墓碑围栏：先执行 INSERT IGNORE INTO tb_voucher_order(..., status=4) 抢占 PRIMARY(id)+uk_user_voucher；
 *         - 占位成功(1)：此后任何迟到/滞留/手工重放的同 orderId MQ 消息在 OrderCreateConsumer 中均会被主键拦截并幂等跳过，
 *           0 DB 扣库、0 重复补 Redis，随后安全执行 seckill_rollback.lua；
 *         - 占位失败(0)：并发消费者已抢先提交真实订单（或存在上轮 status=4 墓碑），按实查状态分流，绝不盲目回滚！
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillPendingRecoveryTask {

    public static final int STATUS_COMPENSATED_CANCELLED = 4;

    private static final String RECOVERY_LOCK_KEY = "lock:seckill:pending_recovery";
    private static final int MAX_ROUNDS_PER_VOUCHER = 10;
    private static final long RETRY_HASH_TTL_DAYS = 7L;
    private static final int CLEAR_CHUNK_SIZE = 100;
    private static final DefaultRedisScript<Long> SECKILL_ROLLBACK_SCRIPT =
            LuaScripts.loadLong("lua/seckill_rollback.lua");
    private static final DefaultRedisScript<Long> PENDING_CLEAR_SCRIPT =
            LuaScripts.loadLong("lua/seckill_pending_clear.lua");
    private static final DefaultRedisScript<Long> PENDING_BACKOFF_SCRIPT =
            LuaScripts.loadLong("lua/seckill_pending_backoff.lua");

    private final VoucherMapper voucherMapper;
    private final VoucherOrderMapper voucherOrderMapper;
    private final StringRedisTemplate stringRedisTemplate;
    private final RabbitTemplate rabbitTemplate;
    private final RabbitQueueInspector rabbitQueueInspector;
    private final RedissonClient redissonClient;
    private final VoucherMetrics voucherMetrics;
    private final TransactionTemplate transactionTemplate;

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

    @Value("${seckill.reconcile.require-management-unacked-check:true}")
    private boolean requireManagementUnackedCheck;

    @Value("${seckill.mq.order-queue-shards:4}")
    private int orderQueueShards = 4;

    public record RecoveryStats(
            int alreadyCommittedCleared,
            int republished,
            int compensated,
            int deferred,
            int malformedCleared
    ) {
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
            return new RecoveryStats(0, 0, 0, 0, 0);
        }

        List<ParsedPending> valid = new ArrayList<>();
        List<String> malformed = new ArrayList<>();
        Set<String> seenFields = new HashSet<>(Math.max(batchSize * 2, 64));
        Set<Long> seenOrderIds = new HashSet<>(Math.max(batchSize * 2, 64));
        try (Cursor<Map.Entry<Object, Object>> cursor = stringRedisTemplate.opsForHash().scan(
                pendingKey, ScanOptions.scanOptions().count(Math.max(batchSize, 200)).build())) {
            while (cursor.hasNext() && (valid.size() + malformed.size()) < batchSize) {
                Map.Entry<Object, Object> e = cursor.next();
                String field = e.getKey() != null ? e.getKey().toString() : null;
                // Redis HSCAN 允许在 rehash 期间返回重复 field；批内去重避免同轮重复处理同一订单
                if (field == null || !seenFields.add(field)) {
                    continue;
                }
                String valStr = e.getValue() != null ? e.getValue().toString() : null;
                long ts;
                try {
                    ts = Long.parseLong(valStr);
                } catch (Exception ex) {
                    malformed.add(field);
                    continue;
                }
                if (ts > cutoffEpochMs) {
                    continue;
                }
                ParsedPending parsed = parseMember(field);
                if (parsed == null) {
                    malformed.add(field);
                } else if (seenOrderIds.add(parsed.orderId())) {
                    valid.add(parsed);
                }
            }
        }

        if (valid.isEmpty() && malformed.isEmpty()) {
            return new RecoveryStats(0, 0, 0, 0, 0);
        }

        if (!malformed.isEmpty()) {
            log.warn("[PENDING_RECOVERY_MALFORMED] 清理非法 pending 凭据，voucherId={}, count={}", voucherId, malformed.size());
            stringRedisTemplate.opsForHash().delete(pendingKey, malformed.toArray());
        }
        if (valid.isEmpty()) {
            return new RecoveryStats(0, 0, 0, 0, malformed.size());
        }

        List<Long> orderIds = valid.stream().map(ParsedPending::orderId).toList();
        List<VoucherOrder> existingRows = voucherOrderMapper.selectIdAndStatusByIds(orderIds);
        Map<Long, Integer> existingStatusById = new HashMap<>(existingRows.size() * 2);
        for (VoucherOrder row : existingRows) {
            if (row != null && row.getId() != null) {
                existingStatusById.put(row.getId(), row.getStatus());
            }
        }

        List<String> committedMembers = new ArrayList<>();
        List<ParsedPending> interruptedTombstones = new ArrayList<>();
        List<ParsedPending> missingInDb = new ArrayList<>();
        for (ParsedPending item : valid) {
            if (existingStatusById.containsKey(item.orderId())) {
                Integer st = existingStatusById.get(item.orderId());
                if (Integer.valueOf(STATUS_COMPENSATED_CANCELLED).equals(st)) {
                    interruptedTombstones.add(item);
                } else {
                    committedMembers.add(item.member());
                }
            } else {
                missingInDb.add(item);
            }
        }

        String retryKey = PendingOrderTracker.pendingRetryKey(voucherId);
        String fenceKey = PendingOrderTracker.reconcileFenceKey(voucherId);
        if (!committedMembers.isEmpty()) {
            clearPendingAndRetry(pendingKey, retryKey, committedMembers);
            voucherMetrics.recordPendingAlreadyCommitted(committedMembers.size());
            log.info("[PENDING_RECOVERY_CLEARED] 查库确认已落库，批量清理 pending 凭据，voucherId={}, count={}",
                    voucherId, committedMembers.size());
        }

        int compensated = 0;
        for (ParsedPending tomb : interruptedTombstones) {
            Long rb = executeRollbackWithFence(voucherId, pendingKey, fenceKey, tomb);
            stringRedisTemplate.opsForHash().delete(retryKey, tomb.member());
            if (Long.valueOf(3L).equals(rb)) {
                log.info("[PENDING_RECOVERY_ROLLBACK_ALREADY_APPLIED] 7天 orderId 幂等守卫命中，跳过重复退库，voucherId={}, orderId={}, userId={}",
                        voucherId, tomb.orderId(), tomb.userId());
            } else {
                compensated++;
                voucherMetrics.recordPendingCompensated(1);
                log.warn("[PENDING_RECOVERY_RESUME_COMPENSATION] 续完上轮中断的补偿墓碑回滚，voucherId={}, orderId={}, userId={}, rollbackCode={}",
                        voucherId, tomb.orderId(), tomb.userId(), rb);
            }
        }

        if (missingInDb.isEmpty()) {
            return new RecoveryStats(committedMembers.size(), 0, compensated, 0, malformed.size());
        }

        Voucher voucher = voucherMapper.selectById(voucherId);
        boolean voucherOnline = voucher != null && Integer.valueOf(1).equals(voucher.getStatus());
        long nowMs = System.currentTimeMillis();
        int republished = 0;
        int deferred = 0;
        int extraCommitted = 0;
        RabbitQueueInspector.QueueAuditSnapshot cachedMqSnap = null;

        for (ParsedPending item : missingInDb) {
            int currentRetries = readRetryCount(retryKey, item.member());
            if (voucherOnline && currentRetries < maxRetries) {
                // 先原子校验 pending 仍存在再递增重试计数并推迟退避；若已被 Confirm ACK 并发清理则不复活记录、不重复投递
                if (!backoffPendingIfPresent(pendingKey, retryKey, item.member(), nowMs + retryBackoffMs, true)) {
                    continue;
                }
                // 安全幂等重投：使用完全相同的 orderId，消费者主键与 uk_user_voucher 保证 100% 幂等
                boolean sent = republishOrder(voucherId, item);
                if (sent) {
                    republished++;
                }
            } else {
                // 围栏 1（积压延迟护栏）：检查下单/重试/死信队列 ready + unacked 与本机在途批次，
                // 只要 MQ 仍有在途消息或无法确认 unacked 为 0，拒绝提前作废补偿，避免误杀慢消费/30s 重试中的有效单
                if (cachedMqSnap == null) {
                    cachedMqSnap = rabbitQueueInspector.inspect();
                }
                int inFlightBatches = voucherMetrics.getInFlightOrderBatches();
                boolean mqUnsafeForComp = !cachedMqSnap.amqpVerified()
                        || (requireManagementUnackedCheck && !cachedMqSnap.managementVerified())
                        || cachedMqSnap.orderPipelineTotal() > 0
                        || inFlightBatches > 0;
                if (mqUnsafeForComp) {
                    if (backoffPendingIfPresent(pendingKey, retryKey, item.member(), nowMs + retryBackoffMs, false)) {
                        deferred++;
                        log.warn("[PENDING_RECOVERY_DEFER_COMPENSATION] MQ 下单/重试队列仍有在途消息或无法确认 unacked=0，延后补偿等待消费收敛，"
                                        + "voucherId={}, orderId={}, orderReady={}, orderUnacked={}, inFlightBatches={}, mgmtVerified={}, err={}",
                                voucherId, item.orderId(), cachedMqSnap.orderPipelineReady(), cachedMqSnap.orderPipelineUnacked(),
                                inFlightBatches, cachedMqSnap.managementVerified(), cachedMqSnap.errorReason());
                    }
                    continue;
                }

                // 围栏 2（MySQL 单事务原子墓碑线性化围栏）：
                // 同一 InnoDB 事务内先以 status=5（active_user_id=userId）原子抢占 PRIMARY(id) 与 uk_user_voucher，
                // 占位成功后立即 UPDATE 为 status=4（active_user_id=NULL）并提交：
                // 1) 外部不可见 status=5，且与并发消费者严格按 InnoDB 唯一键串行化；
                // 2) PRIMARY(id) 永久保留 status=4 墓碑，后续任何迟到/僵尸同 orderId 消息均被主键幂等拦截；
                // 3) uk_user_voucher 释放，允许服务恢复后同用户再次合法抢券或多次失败安全补偿。
                boolean tombClaimed = claimAndFinalizeCancelledTombstone(item.orderId(), item.userId(), voucherId);
                if (tombClaimed) {
                    Long rb = executeRollbackWithFence(voucherId, pendingKey, fenceKey, item);
                    stringRedisTemplate.opsForHash().delete(retryKey, item.member());
                    if (Long.valueOf(3L).equals(rb)) {
                        log.info("[PENDING_RECOVERY_ROLLBACK_ALREADY_APPLIED] 7天 orderId 幂等守卫命中，跳过重复退库，voucherId={}, orderId={}, userId={}",
                                voucherId, item.orderId(), item.userId());
                    } else {
                        compensated++;
                        voucherMetrics.recordPendingCompensated(1);
                        log.error("[ALERT][SECKILL_PENDING_COMPENSATED] 已写入 MySQL status=4 作废墓碑并原子补偿 Redis，后续迟到 MQ 消息将被主键幂等拦截，"
                                        + "voucherId={}, orderId={}, userId={}, voucherOnline={}, retries={}, rollbackCode={}",
                                voucherId, item.orderId(), item.userId(), voucherOnline, currentRetries, rb);
                    }
                } else {
                    // 占位失败：显式区分「本单已有 status=4 中断墓碑」「库中确有非墓碑真实单」与「瞬时竞争回滚(fail-closed 延后)」
                    VoucherOrder existing = voucherOrderMapper.selectById(item.orderId());
                    if (existing != null && Integer.valueOf(STATUS_COMPENSATED_CANCELLED).equals(existing.getStatus())) {
                        Long rb = executeRollbackWithFence(voucherId, pendingKey, fenceKey, item);
                        stringRedisTemplate.opsForHash().delete(retryKey, item.member());
                        if (Long.valueOf(3L).equals(rb)) {
                            log.info("[PENDING_RECOVERY_ROLLBACK_ALREADY_APPLIED] 检测到已有 status=4 墓碑且 7天 orderId 守卫已命中，幂等跳过，voucherId={}, orderId={}",
                                    voucherId, item.orderId());
                        } else {
                            compensated++;
                            voucherMetrics.recordPendingCompensated(1);
                            log.warn("[PENDING_RECOVERY_RESUME_COMPENSATION] 检测到已有 status=4 墓碑，幂等补完 Redis 回滚，voucherId={}, orderId={}, rollbackCode={}",
                                    voucherId, item.orderId(), rb);
                        }
                    } else if (existing != null || voucherOrderMapper.countActiveByUserAndVoucher(item.userId(), voucherId) > 0) {
                        clearPendingAndRetry(pendingKey, retryKey, List.of(item.member()));
                        extraCommitted++;
                        voucherMetrics.recordPendingAlreadyCommitted(1);
                        log.info("[PENDING_RECOVERY_USER_COMMITTED] 墓碑占位被真实业务单拦截（并发已成单），直接清理 pending 不回滚库存，"
                                        + "voucherId={}, orderId={}, userId={}",
                                voucherId, item.orderId(), item.userId());
                    } else {
                        // Fail-closed：未见真实非墓碑订单且占位未成功（如并发事务刚回滚），若 pending 仍在则保留退避复核，绝不复活已被 Confirm ACK 清理的记录
                        if (backoffPendingIfPresent(pendingKey, retryKey, item.member(), nowMs + retryBackoffMs, false)) {
                            deferred++;
                            log.warn("[PENDING_RECOVERY_DEFER_TOMBSTONE_RACE] 墓碑占位返回 0 但复核无有效订单，保留 pending 退避复核，voucherId={}, orderId={}, userId={}",
                                    voucherId, item.orderId(), item.userId());
                        }
                    }
                }
            }
        }

        if (republished > 0) {
            voucherMetrics.recordPendingRepublished(republished);
        }
        return new RecoveryStats(
                committedMembers.size() + extraCommitted,
                republished,
                compensated,
                deferred,
                malformed.size()
        );
    }

    private void clearPendingAndRetry(String pendingKey, String retryKey, List<String> members) {
        if (members == null || members.isEmpty()) {
            return;
        }
        for (int i = 0; i < members.size(); i += CLEAR_CHUNK_SIZE) {
            List<String> chunk = members.subList(i, Math.min(i + CLEAR_CHUNK_SIZE, members.size()));
            stringRedisTemplate.execute(PENDING_CLEAR_SCRIPT, Arrays.asList(pendingKey, retryKey), chunk.toArray());
        }
    }

    private boolean backoffPendingIfPresent(String pendingKey, String retryKey, String member,
                                            long nextEpochMs, boolean incrementRetry) {
        Long res = stringRedisTemplate.execute(
                PENDING_BACKOFF_SCRIPT,
                Arrays.asList(pendingKey, retryKey),
                member,
                Long.toString(nextEpochMs),
                incrementRetry ? "1" : "0",
                Long.toString(TimeUnit.DAYS.toSeconds(RETRY_HASH_TTL_DAYS))
        );
        return res != null && res > 0L;
    }

    private boolean claimAndFinalizeCancelledTombstone(long orderId, long userId, long voucherId) {
        Boolean claimed = transactionTemplate.execute(status -> {
            int inserted = voucherOrderMapper.insertClaimingTombstone(orderId, userId, voucherId);
            if (inserted != 1) {
                return Boolean.FALSE;
            }
            int finalized = voucherOrderMapper.finalizeCancelledTombstone(orderId);
            if (finalized != 1) {
                throw new IllegalStateException("墓碑状态收口失败，orderId=" + orderId);
            }
            return Boolean.TRUE;
        });
        return Boolean.TRUE.equals(claimed);
    }

    private Long executeRollbackWithFence(long voucherId, String pendingKey, String fenceKey, ParsedPending item) {
        return stringRedisTemplate.execute(
                SECKILL_ROLLBACK_SCRIPT,
                Arrays.asList(
                        "seckill:stock:" + voucherId,
                        "seckill:order:" + voucherId,
                        pendingKey,
                        fenceKey,
                        PendingOrderTracker.rollbackGuardKey(item.orderId())
                ),
                Long.toString(item.userId()), item.member(), Long.toString(TimeUnit.DAYS.toSeconds(RETRY_HASH_TTL_DAYS))
        );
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
                    RabbitMqConfig.orderCreateRoutingKey(item.orderId(), orderQueueShards),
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
