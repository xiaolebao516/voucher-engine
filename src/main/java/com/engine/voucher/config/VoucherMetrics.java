package com.engine.voucher.config;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/**
 * 单进程遥测计数器，不作为订单对账依据。
 * 固定指标名，不使用 userId、orderId 等高基数标签。
 */
@Component
public class VoucherMetrics {
    private final Counter accepted;
    private final Counter committed;

    public VoucherMetrics(MeterRegistry registry) {
        accepted = Counter.builder("voucher.seckill.accepted")
                .description("Async seckill business acceptance, not broker confirmation or HTTP delivery")
                .register(registry);
        committed = Counter.builder("voucher.orders.committed")
                .description("New asynchronous orders observed after successful DB transaction completion")
                .register(registry);
    }

    public void recordAccepted() {
        accepted.increment();
    }

    public void recordCommitted() {
        committed.increment();
    }

    public void recordCommitted(int count) {
        if (count > 0) {
            committed.increment(count);
        }
    }
}
