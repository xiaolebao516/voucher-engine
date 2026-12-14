package com.engine.voucher.task;

import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.VoucherMetrics;
import com.engine.voucher.entity.Voucher;
import com.engine.voucher.mapper.LocalMessageMapper;
import com.engine.voucher.mapper.StockBucketMapper;
import com.engine.voucher.mapper.VoucherMapper;
import com.engine.voucher.mapper.VoucherOrderMapper;
import com.engine.voucher.service.PendingOrderTracker;
import com.engine.voucher.service.RabbitQueueInspector;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * 最终对账任务（第三道防线，含全 6 队列 ready+unacked 检查与 Redis 乐观栅栏原子提交）：
 * 1. 全链路静默检查：
 *    - 活跃时间水印 >= quiescenceMs（默认 6000ms，大于 RabbitMQ 5s 统计发射周期）且本机在途消费批次 == 0；
 *    - Redis HLEN seckill:pending:{v} == 0；
 *    - 通过 RabbitQueueInspector 检查全部 6 条队列（create/retry.5s/retry.30s/dlq/delay/timeout.dlq）
 *      的 ready + unacked 均为 0（fail-closed：Management API 不可达时拒绝自动改写）；
 *    - tb_local_message 待中继 REDIS_REFUND == 0。
 * 2. 集群级乐观栅栏（seckill:reconcile:fence:{v}）：
 *    - 扫描前在 Redis 写入唯一 UUID 栅栏并二次复核全链路静默；
 *    - 所有修改 Redis 的 Lua（seckill.lua / seckill_rollback.lua / seckill_refund_outbox.lua /
 *      seckill_compensate_stock.lua）在热路径栅栏不存在时只读 EXISTS（零写入、零 AOF 字节），
 *      一旦对账期间任意节点突发新流量/退库/补偿，在 Redis 单线程内原子 DEL 击碎栅栏（免疫 ABA）；
 *    - 修复提交通过单条 seckill_reconcile_apply.lua 原子校验「栅栏未碎 + pending==0 +
 *      当前库存严格等于扫描前原始快照 redisStockBefore」，一次性完成 SREM(redisOnly) + SADD(dbOnly)
 *      + SET(stock=dbStock) + DEL(fence)；任一前提失效则零副作用中止，绝不覆盖新流量！
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillReconciliationTask {

    private static final String RECONCILE_LOCK_KEY = "lock:seckill:reconcile";
    private static final int MAX_SINGLE_SHOT_DIFF = 5000;
    private static final int CHUNK_SIZE = 2000;
    private static final DefaultRedisScript<Long> RECONCILE_APPLY_SCRIPT =
            LuaScripts.loadLong("lua/seckill_reconcile_apply.lua");
    private static final DefaultRedisScript<Long> UNLOCK_FENCE_SCRIPT =
            LuaScripts.loadLong("lua/seckill_reconcile_unlock_fence.lua");

    private final VoucherMapper voucherMapper;
    private final StockBucketMapper stockBucketMapper;
    private final VoucherOrderMapper voucherOrderMapper;
    private final LocalMessageMapper localMessageMapper;
    private final StringRedisTemplate stringRedisTemplate;
    private final RabbitQueueInspector rabbitQueueInspector;
    private final RedissonClient redissonClient;
    private final VoucherMetrics voucherMetrics;

    @Value("${seckill.reconcile.enabled:true}")
    private boolean enabled;

    @Value("${seckill.reconcile.auto-repair:true}")
    private boolean autoRepair;

    @Value("${seckill.reconcile.quiescence-ms:6000}")
    private long quiescenceMs;

    @Value("${seckill.reconcile.fence-ttl-ms:30000}")
    private long fenceTtlMs;

    @Value("${seckill.reconcile.require-management-unacked-check:true}")
    private boolean requireManagementUnackedCheck;

    public record ReconciliationReport(
            long voucherId,
            boolean executed,
            String skipReason,
            int dbStock,
            int redisStockBefore,
            int redisStockAfter,
            int dbActiveUsers,
            int redisUsersBefore,
            int redisOnlyFound,
            int dbOnlyFound,
            int repairedRedisOnly,
            int repairedDbOnly,
            boolean stockCasAligned,
            boolean consistentAfter
    ) {
        static ReconciliationReport skipped(long voucherId, String reason) {
            return new ReconciliationReport(voucherId, false, reason, -1, -1, -1, 0, 0, 0, 0, 0, 0, false, false);
        }
    }

    @Scheduled(
            initialDelayString = "${seckill.reconcile.fixed-delay-ms:30000}",
            fixedDelayString = "${seckill.reconcile.fixed-delay-ms:30000}"
    )
    public void scheduledReconcile() {
        if (!enabled) {
            return;
        }
        RLock lock = redissonClient.getLock(RECONCILE_LOCK_KEY);
        boolean acquired = false;
        try {
            acquired = lock.tryLock();
            if (!acquired) {
                return;
            }
            List<Voucher> vouchers = voucherMapper.selectOnlineVouchers();
            if (vouchers == null || vouchers.isEmpty()) {
                return;
            }
            for (Voucher v : vouchers) {
                if (v != null && v.getId() != null) {
                    reconcileVoucher(v.getId(), false);
                }
            }
        } catch (Exception e) {
            log.warn("[ALERT][SECKILL_RECONCILE_ERROR] 最终对账任务本轮异常，待下轮重试", e);
        } finally {
            if (acquired) {
                try {
                    if (lock.isHeldByCurrentThread()) {
                        lock.unlock();
                    }
                } catch (Exception e) {
                    log.warn("最终对账锁释放失败，等待锁自动过期", e);
                }
            }
        }
    }

    /** 对单张券执行带全 6 队列 unacked 检查与乐观栅栏原子提交的最终对账。 */
    public ReconciliationReport reconcileVoucher(long voucherId, boolean bypassQuiescence) {
        return reconcileVoucherWithHook(voucherId, bypassQuiescence, null);
    }

    /**
     * 带测试注入点（扫描完成后、提交修复前回调）的对账入口，用于在集成测试中精确复现
     * 「对账扫描期间突然恢复流量 / ABA 变动」场景并验证零副作用中止。
     */
    public ReconciliationReport reconcileVoucherWithHook(long voucherId, boolean bypassQuiescence, Runnable afterScanHook) {
        Voucher voucher = voucherMapper.selectById(voucherId);
        if (voucher == null || !Integer.valueOf(1).equals(voucher.getStatus())) {
            return ReconciliationReport.skipped(voucherId, "voucher_not_online");
        }

        // 护栏 1：活跃期静默水印与本机在途消费批次检查（正常高并发压测期间 O(1) 立即退出，零 DB/Redis/MQ 扫描开销）
        long watermarkBefore = voucherMetrics.getLastActivityEpochMs();
        long nowMs = System.currentTimeMillis();
        if (!bypassQuiescence && watermarkBefore > 0 && (nowMs - watermarkBefore) < quiescenceMs) {
            return ReconciliationReport.skipped(voucherId, "active_traffic_quiescence_guard");
        }
        int inFlightBefore = voucherMetrics.getInFlightOrderBatches();
        if (inFlightBefore > 0) {
            return ReconciliationReport.skipped(voucherId, "in_flight_order_batches:" + inFlightBefore);
        }

        // 护栏 2：存在待恢复 pending 凭据时跳过，等待 SeckillPendingRecoveryTask 先行收敛
        String pendingKey = PendingOrderTracker.pendingKey(voucherId);
        String preCheckErr = checkQuiescentDependencies(pendingKey);
        if (preCheckErr != null) {
            return ReconciliationReport.skipped(voucherId, preCheckErr);
        }

        String stockKey = "seckill:stock:" + voucherId;
        String orderKey = "seckill:order:" + voucherId;
        String fenceKey = PendingOrderTracker.reconcileFenceKey(voucherId);
        String fenceToken = UUID.randomUUID().toString();

        // 护栏 3（集群级乐观栅栏）：扫描前种下唯一 UUID 栅栏，再复核一遍依赖为空，关闭「检查后、种栅栏前」竞态窗口
        stringRedisTemplate.opsForValue().set(fenceKey, fenceToken, Duration.ofMillis(Math.max(5000L, fenceTtlMs)));
        try {
            if (voucherMetrics.getInFlightOrderBatches() > 0) {
                return ReconciliationReport.skipped(voucherId, "in_flight_order_batches_after_fence");
            }
            String postFenceErr = checkQuiescentDependencies(pendingKey);
            if (postFenceErr != null) {
                return ReconciliationReport.skipped(voucherId, "after_fence_" + postFenceErr);
            }

            // 读取扫描期唯一权威原始库存快照（后续原子提交严格校验该原始值，绝不中途重读！）
            String redisStockBeforeStr = stringRedisTemplate.opsForValue().get(stockKey);
            if (redisStockBeforeStr == null) {
                return ReconciliationReport.skipped(voucherId, "redis_stock_key_missing");
            }
            int redisStockBefore;
            try {
                redisStockBefore = Integer.parseInt(redisStockBeforeStr);
            } catch (NumberFormatException e) {
                return ReconciliationReport.skipped(voucherId, "redis_stock_invalid");
            }

            // 读取 MySQL 真实库存与有效占库存用户集合（status IN (0, 1, 2)）
            Integer dbStockObj = (voucher.getStockBucketCount() != null && voucher.getStockBucketCount() > 0)
                    ? stockBucketMapper.total(voucherId, voucher.getStockBucketCount())
                    : voucher.getStock();
            if (dbStockObj == null) {
                return ReconciliationReport.skipped(voucherId, "db_bucket_incomplete");
            }
            int dbStock = dbStockObj;
            Set<Long> dbActiveUsers = new HashSet<>(voucherOrderMapper.selectActiveUserIdsByVoucher(voucherId));

            Set<String> rawRedisUsers = stringRedisTemplate.opsForSet().members(orderKey);
            Set<Long> redisUsers = new HashSet<>();
            if (rawRedisUsers != null) {
                for (String u : rawRedisUsers) {
                    try {
                        redisUsers.add(Long.parseLong(u));
                    } catch (NumberFormatException ignored) {
                        // ignore malformed member
                    }
                }
            }

            if (afterScanHook != null) {
                afterScanHook.run();
            }

            // 护栏 4：提交前复核活跃水位、在途消费、6 队列 ready+unacked、在途退款与乐观栅栏完好
            if (!bypassQuiescence && voucherMetrics.getLastActivityEpochMs() != watermarkBefore) {
                return ReconciliationReport.skipped(voucherId, "activity_changed_during_scan");
            }
            if (voucherMetrics.getInFlightOrderBatches() > 0) {
                return ReconciliationReport.skipped(voucherId, "in_flight_batches_arrived_during_scan");
            }
            String preApplyErr = checkQuiescentDependencies(pendingKey);
            if (preApplyErr != null) {
                return ReconciliationReport.skipped(voucherId, "during_scan_" + preApplyErr);
            }
            String currentFence = stringRedisTemplate.opsForValue().get(fenceKey);
            if (!fenceToken.equals(currentFence)) {
                return ReconciliationReport.skipped(voucherId, "fence_invalidated_concurrent_traffic");
            }

            List<Long> redisOnly = redisUsers.stream().filter(u -> !dbActiveUsers.contains(u)).toList();
            List<Long> dbOnly = dbActiveUsers.stream().filter(u -> !redisUsers.contains(u)).toList();
            boolean hasDrift = !redisOnly.isEmpty() || !dbOnly.isEmpty() || redisStockBefore != dbStock;

            if (!hasDrift) {
                return new ReconciliationReport(
                        voucherId, true, null,
                        dbStock, redisStockBefore, redisStockBefore,
                        dbActiveUsers.size(), redisUsers.size(),
                        0, 0, 0, 0, false, true
                );
            }

            if (!autoRepair) {
                return new ReconciliationReport(
                        voucherId, true, null,
                        dbStock, redisStockBefore, redisStockBefore,
                        dbActiveUsers.size(), redisUsers.size(),
                        redisOnly.size(), dbOnly.size(),
                        0, 0, false, false
                );
            }

            log.error("[ALERT][SECKILL_RECONCILE_DRIFT_DETECTED] 最终对账发现漂移，准备执行乐观栅栏原子收口，"
                            + "voucherId={}, dbStock={}, redisStockBefore={}, redisOnly={}, dbOnly={}",
                    voucherId, dbStock, redisStockBefore, redisOnly.size(), dbOnly.size());

            // 护栏 5（单脚本原子提交）：在 Redis 单线程内同时校验 fenceToken + pending==0 + stock==redisStockBefore，
            // 一次性完成 SREM(redisOnly) + SADD(dbOnly) + SET(stock=dbStock) + DEL(fence)
            ApplyOutcome apply = applyRepairsAtomically(
                    stockKey, orderKey, pendingKey, fenceKey,
                    fenceToken, redisStockBeforeStr, Integer.toString(dbStock),
                    redisOnly, dbOnly
            );
            if (apply.abortReason() != null) {
                log.warn("[SECKILL_RECONCILE_ABORTED] 对账提交瞬间检测到并发变动，已零副作用安全中止，voucherId={}, reason={}",
                        voucherId, apply.abortReason());
                return ReconciliationReport.skipped(voucherId, apply.abortReason());
            }

            int totalRepairs = apply.removedRedisOnly() + apply.addedDbOnly() + (apply.stockAligned() ? 1 : 0);
            if (totalRepairs > 0) {
                voucherMetrics.recordReconcileRepaired(totalRepairs);
                log.warn("[SECKILL_RECONCILE_REPAIRED] 最终对账原子收敛完成，voucherId={}, repairedRedisOnly={}, repairedDbOnly={}, stockCasAligned={}, dbStock={}, redisStockAfter={}",
                        voucherId, apply.removedRedisOnly(), apply.addedDbOnly(), apply.stockAligned(), dbStock, dbStock);
            }

            boolean consistentAfter = (apply.removedRedisOnly() == redisOnly.size())
                    && (apply.addedDbOnly() == dbOnly.size());

            return new ReconciliationReport(
                    voucherId, true, null,
                    dbStock, redisStockBefore, dbStock,
                    dbActiveUsers.size(), redisUsers.size(),
                    redisOnly.size(), dbOnly.size(),
                    apply.removedRedisOnly(), apply.addedDbOnly(),
                    apply.stockAligned(), consistentAfter
            );
        } finally {
            releaseFenceQuietly(fenceKey, fenceToken);
        }
    }

    private String checkQuiescentDependencies(String pendingKey) {
        Long pendingCount = stringRedisTemplate.opsForHash().size(pendingKey);
        if (pendingCount != null && pendingCount > 0) {
            return "pending_non_empty:" + pendingCount;
        }
        RabbitQueueInspector.QueueAuditSnapshot mq = rabbitQueueInspector.inspect();
        if (!mq.amqpVerified()) {
            return "mq_amqp_unverifiable:" + mq.errorReason();
        }
        if (requireManagementUnackedCheck && !mq.managementVerified()) {
            return "mq_unacked_unverifiable:" + mq.errorReason();
        }
        if (mq.allSixTotal() > 0) {
            return "mq_backlog_non_empty:ready=" + mq.allSixReady() + ",unacked=" + mq.allSixUnacked();
        }
        int pendingRefunds = localMessageMapper.countPendingRedisRefunds();
        if (pendingRefunds > 0) {
            return "pending_redis_refunds:" + pendingRefunds;
        }
        return null;
    }

    private record ApplyOutcome(int removedRedisOnly, int addedDbOnly, boolean stockAligned, String abortReason) {}

    private ApplyOutcome applyRepairsAtomically(
            String stockKey,
            String orderKey,
            String pendingKey,
            String fenceKey,
            String fenceToken,
            String expectedStockBefore,
            String targetDbStock,
            List<Long> redisOnly,
            List<Long> dbOnly
    ) {
        List<String> keys = Arrays.asList(stockKey, orderKey, pendingKey, fenceKey);
        int totalDiff = redisOnly.size() + dbOnly.size();
        if (totalDiff <= MAX_SINGLE_SHOT_DIFF) {
            Long raw = executeApplyLua(keys, fenceToken, expectedStockBefore, targetDbStock, true, redisOnly, dbOnly);
            return decodeApplyResult(raw);
        }

        // 极端大漂移场景（> 5000 差异用户）：按 CHUNK_SIZE 分片、每片校验同一栅栏与原始库存快照，最后一片落库并删栅栏
        log.warn("[ALERT][SECKILL_RECONCILE_LARGE_DIFF] 检测到超大集合漂移，启用分片栅栏提交，redisOnly={}, dbOnly={}",
                redisOnly.size(), dbOnly.size());
        int removedTotal = 0;
        int addedTotal = 0;
        for (int i = 0; i < redisOnly.size(); i += CHUNK_SIZE) {
            List<Long> chunk = redisOnly.subList(i, Math.min(i + CHUNK_SIZE, redisOnly.size()));
            ApplyOutcome step = decodeApplyResult(executeApplyLua(keys, fenceToken, expectedStockBefore, targetDbStock, false, chunk, List.of()));
            if (step.abortReason() != null) {
                return step;
            }
            removedTotal += step.removedRedisOnly();
        }
        for (int i = 0; i < dbOnly.size(); i += CHUNK_SIZE) {
            List<Long> chunk = dbOnly.subList(i, Math.min(i + CHUNK_SIZE, dbOnly.size()));
            ApplyOutcome step = decodeApplyResult(executeApplyLua(keys, fenceToken, expectedStockBefore, targetDbStock, false, List.of(), chunk));
            if (step.abortReason() != null) {
                return step;
            }
            addedTotal += step.addedDbOnly();
        }
        ApplyOutcome fin = decodeApplyResult(executeApplyLua(keys, fenceToken, expectedStockBefore, targetDbStock, true, List.of(), List.of()));
        if (fin.abortReason() != null) {
            return fin;
        }
        return new ApplyOutcome(removedTotal, addedTotal, fin.stockAligned(), null);
    }

    private Long executeApplyLua(
            List<String> keys,
            String fenceToken,
            String expectedStockBefore,
            String targetDbStock,
            boolean finalizeFlag,
            List<Long> redisOnly,
            List<Long> dbOnly
    ) {
        List<String> args = new ArrayList<>(5 + redisOnly.size() + dbOnly.size());
        args.add(fenceToken);
        args.add(expectedStockBefore);
        args.add(targetDbStock);
        args.add(finalizeFlag ? "1" : "0");
        args.add(Integer.toString(redisOnly.size()));
        for (Long uid : redisOnly) {
            args.add(uid.toString());
        }
        for (Long uid : dbOnly) {
            args.add(uid.toString());
        }
        return stringRedisTemplate.execute(RECONCILE_APPLY_SCRIPT, keys, args.toArray());
    }

    private static ApplyOutcome decodeApplyResult(Long raw) {
        if (raw == null) {
            return new ApplyOutcome(0, 0, false, "apply_lua_null");
        }
        long code = raw;
        if (code == -1L) {
            return new ApplyOutcome(0, 0, false, "fence_invalidated_concurrent_traffic");
        }
        if (code == -2L) {
            return new ApplyOutcome(0, 0, false, "pending_non_empty_at_apply");
        }
        if (code == -3L) {
            return new ApplyOutcome(0, 0, false, "redis_stock_missing_at_apply");
        }
        if (code == -4L) {
            return new ApplyOutcome(0, 0, false, "redis_stock_changed_at_apply");
        }
        if (code < 0) {
            return new ApplyOutcome(0, 0, false, "apply_lua_aborted:" + code);
        }
        boolean stockAligned = (code % 2L) == 1L;
        long pairs = code / 2L;
        int removed = (int) (pairs / 1_000_000L);
        int added = (int) (pairs % 1_000_000L);
        return new ApplyOutcome(removed, added, stockAligned, null);
    }

    private void releaseFenceQuietly(String fenceKey, String fenceToken) {
        try {
            stringRedisTemplate.execute(UNLOCK_FENCE_SCRIPT, List.of(fenceKey), fenceToken);
        } catch (Exception e) {
            log.debug("清理对账栅栏异常（将由 TTL 自动过期），fenceKey={}", fenceKey, e);
        }
    }
}
