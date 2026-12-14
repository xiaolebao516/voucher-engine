package com.engine.voucher.config;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * 单进程遥测计数器与活跃时间水印（用于对账任务静默期保护），不作为订单对账依据。
 * 固定指标名，不使用 userId、orderId 等高基数标签。
 */
@Component
public class VoucherMetrics {
    private final Counter accepted;
    private final Counter committed;
    private final Counter pendingRepublished;
    private final Counter pendingAlreadyCommitted;
    private final Counter pendingCompensated;
    private final Counter reconcileRepaired;
    private volatile long lastActivityEpochMs = 0L;
    private final AtomicInteger inFlightOrderBatches = new AtomicInteger(0);

    public VoucherMetrics(MeterRegistry registry) {
        accepted = Counter.builder("voucher.seckill.accepted")
                .description("Async seckill business acceptance, not broker confirmation or HTTP delivery")
                .register(registry);
        committed = Counter.builder("voucher.orders.committed")
                .description("New asynchronous orders observed after successful DB transaction completion")
                .register(registry);
        pendingRepublished = Counter.builder("voucher.pending.republished")
                .description("Pending seckill orders safely republished to MQ by recovery task")
                .register(registry);
        pendingAlreadyCommitted = Counter.builder("voucher.pending.already_committed")
                .description("Pending seckill entries confirmed already persisted in DB and cleared")
                .register(registry);
        pendingCompensated = Counter.builder("voucher.pending.compensated")
                .description("Unrecoverable pending seckill entries compensated in Redis after max retries")
                .register(registry);
        reconcileRepaired = Counter.builder("voucher.reconcile.repaired")
                .description("Final reconciliation repairs applied during quiescent audit")
                .register(registry);
    }

    public void recordAccepted() {
        recordAccepted(System.currentTimeMillis());
    }

    public void recordAccepted(long nowMs) {
        this.lastActivityEpochMs = nowMs;
        accepted.increment();
    }

    public void recordCommitted() {
        recordCommitted(1);
    }

    public void recordCommitted(int count) {
        if (count > 0) {
            this.lastActivityEpochMs = System.currentTimeMillis();
            committed.increment(count);
        }
    }

    public void recordPendingRepublished(int count) {
        if (count > 0) {
            pendingRepublished.increment(count);
        }
    }

    public void recordPendingAlreadyCommitted(int count) {
        if (count > 0) {
            pendingAlreadyCommitted.increment(count);
        }
    }

    public void recordPendingCompensated(int count) {
        if (count > 0) {
            pendingCompensated.increment(count);
        }
    }

    public void recordReconcileRepaired(int count) {
        if (count > 0) {
            reconcileRepaired.increment(count);
        }
    }

    public void recordActivity() {
        this.lastActivityEpochMs = System.currentTimeMillis();
    }

    public void beginOrderConsumeBatch() {
        inFlightOrderBatches.incrementAndGet();
        this.lastActivityEpochMs = System.currentTimeMillis();
    }

    public void endOrderConsumeBatch() {
        this.lastActivityEpochMs = System.currentTimeMillis();
        inFlightOrderBatches.decrementAndGet();
    }

    public int getInFlightOrderBatches() {
        return Math.max(0, inFlightOrderBatches.get());
    }

    public long getLastActivityEpochMs() {
        return lastActivityEpochMs;
    }
}
