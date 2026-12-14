package com.engine.voucher.task;

import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.config.VoucherMetrics;
import com.engine.voucher.entity.Voucher;
import com.engine.voucher.mapper.LocalMessageMapper;
import com.engine.voucher.mapper.StockBucketMapper;
import com.engine.voucher.mapper.VoucherMapper;
import com.engine.voucher.mapper.VoucherOrderMapper;
import com.engine.voucher.service.PendingOrderTracker;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 最终对账任务（第三道防线）：
 * 在系统进入静默期（pending=0、MQ 下单与重试队列=0、无在途 REDIS_REFUND、无活跃读写）时，
 * 双向核对 MySQL 订单/桶库存 与 Redis seckill:order / seckill:stock，并以原子 CAS Lua 脚本收敛漂移：
 * 1. Redis-only 滞留用户（Redis 有但 DB 无有效单）-> 幂等执行 seckill_rollback.lua 退还库存并移出集合；
 * 2. DB-only 缺失用户（DB 有有效单但 Redis 集合缺漏）-> SADD 补齐，防止重复领券绕过；
 * 3. 库存残余漂移（redisStock != dbStock）-> 通过 seckill_reconcile_stock.lua 原子 CAS 对齐。
 *
 * 绝不干扰 20k QPS 正常高并发快路径：活跃期首行检查 pending/watermark 即刻跳过，零全表扫库与零 SMEMBERS 开销。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillReconciliationTask {

    private static final String RECONCILE_LOCK_KEY = "lock:seckill:reconcile";
    private static final DefaultRedisScript<Long> SECKILL_ROLLBACK_SCRIPT =
            LuaScripts.loadLong("lua/seckill_rollback.lua");
    private static final DefaultRedisScript<Long> RECONCILE_STOCK_CAS_SCRIPT =
            LuaScripts.loadLong("lua/seckill_reconcile_stock.lua");

    private final VoucherMapper voucherMapper;
    private final StockBucketMapper stockBucketMapper;
    private final VoucherOrderMapper voucherOrderMapper;
    private final LocalMessageMapper localMessageMapper;
    private final StringRedisTemplate stringRedisTemplate;
    private final AmqpAdmin amqpAdmin;
    private final RedissonClient redissonClient;
    private final VoucherMetrics voucherMetrics;

    @Value("${seckill.reconcile.enabled:true}")
    private boolean enabled;

    @Value("${seckill.reconcile.auto-repair:true}")
    private boolean autoRepair;

    @Value("${seckill.reconcile.quiescence-ms:5000}")
    private long quiescenceMs;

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

    /** 对单张券执行带静默期护栏与 CAS 保护的最终对账。 */
    public ReconciliationReport reconcileVoucher(long voucherId, boolean bypassQuiescence) {
        Voucher voucher = voucherMapper.selectById(voucherId);
        if (voucher == null || !Integer.valueOf(1).equals(voucher.getStatus())) {
            return ReconciliationReport.skipped(voucherId, "voucher_not_online");
        }

        // 护栏 1：活跃期静默水印检查（正常高并发压测期间 O(1) 立即退出，零 DB/Redis 扫描开销）
        long watermarkBefore = voucherMetrics.getLastActivityEpochMs();
        long nowMs = System.currentTimeMillis();
        if (!bypassQuiescence && watermarkBefore > 0 && (nowMs - watermarkBefore) < quiescenceMs) {
            return ReconciliationReport.skipped(voucherId, "active_traffic_quiescence_guard");
        }

        // 护栏 2：存在待恢复 pending 凭据时跳过，等待 SeckillPendingRecoveryTask 先行收敛
        String pendingKey = PendingOrderTracker.pendingKey(voucherId);
        Long pendingCount = stringRedisTemplate.opsForZSet().zCard(pendingKey);
        if (pendingCount != null && pendingCount > 0) {
            return ReconciliationReport.skipped(voucherId, "pending_non_empty:" + pendingCount);
        }

        // 护栏 3：MQ 下单/重试队列非空时跳过
        int mqBacklog = getQueueCount(RabbitMqConfig.ORDER_CREATE_QUEUE)
                + getQueueCount(RabbitMqConfig.ORDER_RETRY_5S_QUEUE)
                + getQueueCount(RabbitMqConfig.ORDER_RETRY_30S_QUEUE);
        if (mqBacklog > 0) {
            return ReconciliationReport.skipped(voucherId, "mq_backlog_non_empty:" + mqBacklog);
        }

        // 护栏 4：存在在途 REDIS_REFUND 补偿任务时跳过，避免与 RedisRefundRelayTask 冲突
        int pendingRefunds = localMessageMapper.countPendingRedisRefunds();
        if (pendingRefunds > 0) {
            return ReconciliationReport.skipped(voucherId, "pending_redis_refunds:" + pendingRefunds);
        }

        String stockKey = "seckill:stock:" + voucherId;
        String orderKey = "seckill:order:" + voucherId;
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

        // 护栏 5：扫描结束后二次确认期间无新请求/新落库/新 pending 介入，防止读写窗口并发竞态
        if (!bypassQuiescence && voucherMetrics.getLastActivityEpochMs() != watermarkBefore) {
            return ReconciliationReport.skipped(voucherId, "activity_changed_during_scan");
        }
        Long pendingAfterScan = stringRedisTemplate.opsForZSet().zCard(pendingKey);
        if (pendingAfterScan != null && pendingAfterScan > 0) {
            return ReconciliationReport.skipped(voucherId, "pending_arrived_during_scan");
        }

        List<Long> redisOnly = redisUsers.stream().filter(u -> !dbActiveUsers.contains(u)).toList();
        List<Long> dbOnly = dbActiveUsers.stream().filter(u -> !redisUsers.contains(u)).toList();

        int repairedRedisOnly = 0;
        int repairedDbOnly = 0;
        if (autoRepair) {
            for (Long uid : redisOnly) {
                Long code = stringRedisTemplate.execute(
                        SECKILL_ROLLBACK_SCRIPT,
                        Arrays.asList(stockKey, orderKey),
                        uid.toString()
                );
                if (Long.valueOf(1L).equals(code)) {
                    repairedRedisOnly++;
                }
            }
            if (!dbOnly.isEmpty()) {
                String[] missingArr = dbOnly.stream().map(Object::toString).toArray(String[]::new);
                Long added = stringRedisTemplate.opsForSet().add(orderKey, missingArr);
                repairedDbOnly = added != null ? added.intValue() : 0;
            }
        }

        // 用户集合修复后复查 Redis 库存，若仍有漂移则通过 CAS Lua 原子对齐
        String redisStockMidStr = stringRedisTemplate.opsForValue().get(stockKey);
        int redisStockAfter = redisStockMidStr != null ? Integer.parseInt(redisStockMidStr) : redisStockBefore;
        boolean stockCasAligned = false;
        if (redisStockAfter != dbStock) {
            log.error("[ALERT][SECKILL_RECONCILE_STOCK_DRIFT] 最终对账发现库存漂移，voucherId={}, dbStock={}, redisStock={}, redisOnly={}, dbOnly={}",
                    voucherId, dbStock, redisStockAfter, redisOnly.size(), dbOnly.size());
            if (autoRepair && redisStockMidStr != null) {
                Long cas = stringRedisTemplate.execute(
                        RECONCILE_STOCK_CAS_SCRIPT,
                        Arrays.asList(stockKey, pendingKey),
                        redisStockMidStr, Integer.toString(dbStock)
                );
                if (Long.valueOf(1L).equals(cas)) {
                    stockCasAligned = true;
                    redisStockAfter = dbStock;
                }
            }
        }

        int totalRepairs = repairedRedisOnly + repairedDbOnly + (stockCasAligned ? 1 : 0);
        if (totalRepairs > 0) {
            voucherMetrics.recordReconcileRepaired(totalRepairs);
            log.warn("[SECKILL_RECONCILE_REPAIRED] 最终对账自动收敛完成，voucherId={}, repairedRedisOnly={}, repairedDbOnly={}, stockCasAligned={}, dbStock={}, redisStockAfter={}",
                    voucherId, repairedRedisOnly, repairedDbOnly, stockCasAligned, dbStock, redisStockAfter);
        }

        boolean consistentAfter = (redisStockAfter == dbStock)
                && (redisOnly.size() == repairedRedisOnly)
                && (dbOnly.size() == repairedDbOnly);

        return new ReconciliationReport(
                voucherId, true, null,
                dbStock, redisStockBefore, redisStockAfter,
                dbActiveUsers.size(), redisUsers.size(),
                redisOnly.size(), dbOnly.size(),
                repairedRedisOnly, repairedDbOnly,
                stockCasAligned, consistentAfter
        );
    }

    private int getQueueCount(String queueName) {
        try {
            QueueInformation info = amqpAdmin.getQueueInfo(queueName);
            return info != null ? info.getMessageCount() : 0;
        } catch (Exception e) {
            // 无法确认队列为空时保守按非空处理，避免误触发对账修改
            return 1;
        }
    }
}
