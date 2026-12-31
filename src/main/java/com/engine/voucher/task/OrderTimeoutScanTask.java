package com.engine.voucher.task;

import cn.hutool.core.util.IdUtil;
import cn.hutool.json.JSONUtil;
import com.engine.voucher.config.VoucherMetrics;
import com.engine.voucher.entity.LocalMessage;
import com.engine.voucher.entity.VoucherOrder;
import com.engine.voucher.mapper.LocalMessageMapper;
import com.engine.voucher.mapper.VoucherOrderMapper;
import com.engine.voucher.service.LocalMessageService;
import com.engine.voucher.service.StockBucketService;
import com.engine.voucher.service.VoucherOrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * P0 定时覆盖索引扫表超时退库：
 * 替代下单链路每单写 tb_local_message + 投递 RabbitMQ 延迟队列的重路径。
 * 利用 idx_status_create_time 覆盖索引批量拉取过期未核销订单，在单事务内完成：
 * 1. 批量 CAS status: 0 -> 3；
 * 2. 按 (voucherId, stockBucketId) 聚合批量退还 MySQL 库存；
 * 3. 批量写入 REDIS_REFUND 补偿任务（由 RedisRefundRelayTask 流水线回补 Redis）。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderTimeoutScanTask {

    private static final String SCAN_LOCK_KEY = "lock:order:timeout_scan";
    private static final int MAX_ROUNDS_PER_TICK = 20;

    private final VoucherOrderMapper voucherOrderMapper;
    private final LocalMessageMapper localMessageMapper;
    private final StockBucketService stockBucketService;
    private final VoucherOrderService voucherOrderService;
    private final TransactionTemplate transactionTemplate;
    private final RedissonClient redissonClient;
    private final VoucherMetrics voucherMetrics;

    @Value("${seckill.timeout-scan.enabled:true}")
    private boolean enabled;

    @Value("${seckill.timeout-scan.batch-size:1000}")
    private int batchSize;

    @Scheduled(fixedDelayString = "${seckill.timeout-scan.fixed-delay-ms:1000}")
    public void scanExpiredOrders() {
        if (!enabled) {
            return;
        }
        RLock lock = redissonClient.getLock(SCAN_LOCK_KEY);
        boolean acquired = false;
        try {
            acquired = lock.tryLock();
            if (!acquired) {
                return;
            }
            for (int round = 0; round < MAX_ROUNDS_PER_TICK; round++) {
                int processed = processOneBatch();
                if (processed < batchSize) {
                    break;
                }
            }
        } catch (Exception e) {
            log.warn("[ALERT][ORDER_TIMEOUT_SCAN_ERROR] 超时订单扫描本轮异常，待下轮重试", e);
        } finally {
            if (acquired) {
                try {
                    if (lock.isHeldByCurrentThread()) {
                        lock.unlock();
                    }
                } catch (Exception e) {
                    log.warn("超时订单扫描锁释放失败，等待锁失效", e);
                }
            }
        }
    }

    /** 供定时任务与测试调用：扫描并退库最多一个批次。 */
    public int processOneBatch() {
        return processOneBatch(LocalDateTime.now());
    }

    /** 供确定性边界测试指定当前时间戳调用：按整秒截断写入即时 REDIS_REFUND 补偿任务。 */
    public int processOneBatch(LocalDateTime scanTime) {
        List<VoucherOrder> expired = voucherOrderMapper.selectExpiredOrders(batchSize);
        if (expired.isEmpty()) {
            return 0;
        }

        Boolean batchCommitted = transactionTemplate.execute(status -> {
            List<Long> ids = expired.stream().map(VoucherOrder::getId).toList();
            int updated = voucherOrderMapper.batchTimeoutOrders(ids);
            if (updated != ids.size()) {
                // 极少数情况：本批次内有订单恰好被并发核销（status 0->2），回滚后走逐单 CAS 保证零多退
                status.setRollbackOnly();
                return Boolean.FALSE;
            }

            // 按 voucherId 升序 + bucketId 升序聚合退库，防止跨券/跨桶死锁
            TreeMap<Long, Map<Integer, Integer>> refundsByVoucher = new TreeMap<>();
            List<LocalMessage> refundMessages = new ArrayList<>(expired.size());
            LocalDateTime now = LocalMessageService.immediateRetryTime(scanTime);

            for (VoucherOrder order : expired) {
                refundsByVoucher
                        .computeIfAbsent(order.getVoucherId(), k -> new HashMap<>())
                        .merge(order.getStockBucketId(), 1, Integer::sum);

                LocalMessage msg = new LocalMessage();
                msg.setId(IdUtil.getSnowflakeNextId());
                msg.setBizType(LocalMessageService.REDIS_REFUND);
                msg.setBizId(order.getId().toString());
                msg.setExchange("");
                msg.setRoutingKey("");
                msg.setPayload(JSONUtil.toJsonStr(Map.of(
                        "voucherId", order.getVoucherId().toString(),
                        "userId", order.getUserId().toString()
                )));
                msg.setStatus(0);
                msg.setRetryCount(0);
                msg.setNextRetryTime(now);
                refundMessages.add(msg);
            }

            localMessageMapper.batchInsert(refundMessages);
            for (Map.Entry<Long, Map<Integer, Integer>> entry : refundsByVoucher.entrySet()) {
                stockBucketService.refundByDeltas(entry.getKey(), entry.getValue());
            }
            return Boolean.TRUE;
        });

        if (Boolean.TRUE.equals(batchCommitted)) {
            voucherMetrics.recordActivity();
            log.info("超时扫表批量退库完成，count={}", expired.size());
            return expired.size();
        }

        // 并发核销回退路径：逐单 CAS 退库
        int fallbackRefunded = 0;
        for (VoucherOrder order : expired) {
            if (voucherOrderService.refundOrderAndEnqueueRedis(order.getId(), order.getVoucherId())) {
                fallbackRefunded++;
            }
        }
        log.info("超时扫表并发回退退库完成，scanned={}, refunded={}", expired.size(), fallbackRefunded);
        return expired.size();
    }
}
