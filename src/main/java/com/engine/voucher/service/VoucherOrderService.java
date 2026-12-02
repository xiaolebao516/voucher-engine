package com.engine.voucher.service;

import com.baomidou.mybatisplus.extension.service.IService;
import com.engine.voucher.entity.VoucherOrder;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;

public interface VoucherOrderService extends IService<VoucherOrder> {
    String seckillByDb(Long voucherId, Long userId);

    String seckillByRedis(Long voucherId, Long userId);

    Map<String, Object> findSeckillOrder(Long voucherId, Long userId);

    String verifyOrder(Long orderId);

    @Transactional(rollbackFor = Exception.class)
    boolean refundOrderInDb(Long orderId, Long voucherId);

    /** 异步秒杀退款：DB 状态、原桶回补与 Redis 补偿任务同事务提交。 */
    boolean refundOrderAndEnqueueRedis(Long orderId, Long voucherId);
}
