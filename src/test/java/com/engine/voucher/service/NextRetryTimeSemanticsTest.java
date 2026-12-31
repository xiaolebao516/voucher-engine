package com.engine.voucher.service;

import com.engine.voucher.config.VoucherMetrics;
import com.engine.voucher.entity.VoucherOrder;
import com.engine.voucher.mapper.VoucherMapper;
import com.engine.voucher.mapper.VoucherOrderMapper;
import com.engine.voucher.task.SeckillPendingRecoveryTask;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.redisson.api.RedissonClient;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * P3 时间精度语义单元测试 + P1 HSCAN 批内重复 field 去重单元测试。
 */
class NextRetryTimeSemanticsTest {

    @Test
    @DisplayName("P3-Unit-1: immediateRetryTime 对任意毫秒/纳秒向下截断至整秒，消除 MySQL DATETIME(0) +1s 进位")
    void immediateRetryTimeFloorsToWholeSecond() {
        LocalDateTime exact = LocalDateTime.of(2026, 12, 31, 23, 59, 59, 0);
        LocalDateTime subHalf = LocalDateTime.of(2026, 12, 31, 23, 59, 59, 499_999_999);
        LocalDateTime atHalf = LocalDateTime.of(2026, 12, 31, 23, 59, 59, 500_000_000);
        LocalDateTime maxNano = LocalDateTime.of(2026, 12, 31, 23, 59, 59, 999_999_999);

        Assertions.assertEquals(exact, LocalMessageService.immediateRetryTime(exact));
        Assertions.assertEquals(exact, LocalMessageService.immediateRetryTime(subHalf));
        Assertions.assertEquals(exact, LocalMessageService.immediateRetryTime(atHalf));
        Assertions.assertEquals(exact, LocalMessageService.immediateRetryTime(maxNano));
        Assertions.assertEquals(0, LocalMessageService.immediateRetryTime(maxNano).getNano());
    }

    @Test
    @DisplayName("P3-Unit-2: delayedRetryTime 保证退避时间严格 >= delaySeconds（整秒不额外加 1s，含纳秒向上进 1s 绝不提前）")
    void delayedRetryTimeNeverFiresPrematurelyAcrossSecondBoundaries() {
        LocalDateTime exact = LocalDateTime.of(2026, 12, 31, 12, 0, 10, 0);
        LocalDateTime oneNano = LocalDateTime.of(2026, 12, 31, 12, 0, 10, 1);
        LocalDateTime halfSec = LocalDateTime.of(2026, 12, 31, 12, 0, 10, 500_000_000);
        LocalDateTime maxNano = LocalDateTime.of(2026, 12, 31, 12, 0, 10, 999_999_999);

        Assertions.assertEquals(LocalDateTime.of(2026, 12, 31, 12, 0, 20, 0),
                LocalMessageService.delayedRetryTime(exact, 10L));
        Assertions.assertEquals(LocalDateTime.of(2026, 12, 31, 12, 0, 21, 0),
                LocalMessageService.delayedRetryTime(oneNano, 10L));
        Assertions.assertEquals(LocalDateTime.of(2026, 12, 31, 12, 0, 21, 0),
                LocalMessageService.delayedRetryTime(halfSec, 10L));
        Assertions.assertEquals(LocalDateTime.of(2026, 12, 31, 12, 0, 21, 0),
                LocalMessageService.delayedRetryTime(maxNano, 10L));
        // delay <= 0 退化为即时整秒
        Assertions.assertEquals(exact, LocalMessageService.delayedRetryTime(maxNano, 0L));
    }

    @Test
    @DisplayName("P1-Unit-3: Redis HSCAN rehash 返回重复 field 时，recoverVoucherOnce 在批内严格去重，只执行一次查库与回滚")
    @SuppressWarnings("unchecked")
    void hscanDuplicateFieldsAreDeduplicatedWithinSingleBatch() {
        StringRedisTemplate redis = Mockito.mock(StringRedisTemplate.class);
        HashOperations<String, Object, Object> hashOps = Mockito.mock(HashOperations.class);
        Mockito.when(redis.opsForHash()).thenReturn(hashOps);
        Mockito.when(hashOps.size("seckill:pending:999")).thenReturn(2L);

        // 模拟 Redis HSCAN rehash 期间同一轮游标返回两次完全相同的 "777001:888001"
        List<Map.Entry<Object, Object>> dupEntries = List.of(
                Map.entry("777001:888001", "1000"),
                Map.entry("777001:888001", "1000")
        );
        Iterator<Map.Entry<Object, Object>> it = dupEntries.iterator();
        Cursor<Map.Entry<Object, Object>> fakeCursor = Mockito.mock(Cursor.class);
        Mockito.when(fakeCursor.hasNext()).thenAnswer(inv -> it.hasNext());
        Mockito.when(fakeCursor.next()).thenAnswer(inv -> it.next());
        Mockito.when(hashOps.scan(Mockito.eq("seckill:pending:999"), Mockito.any(ScanOptions.class)))
                .thenReturn(fakeCursor);

        VoucherMapper voucherMapper = Mockito.mock(VoucherMapper.class);
        VoucherOrderMapper orderMapper = Mockito.mock(VoucherOrderMapper.class);
        VoucherOrder tomb = new VoucherOrder();
        tomb.setId(777001L);
        tomb.setStatus(4);
        Mockito.when(orderMapper.selectIdAndStatusByIds(Mockito.anyList())).thenReturn(List.of(tomb));
        Mockito.when(redis.execute(Mockito.any(), Mockito.anyList(), Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(1L);

        SeckillPendingRecoveryTask task = new SeckillPendingRecoveryTask(
                voucherMapper, orderMapper, redis,
                Mockito.mock(RabbitTemplate.class),
                Mockito.mock(RabbitQueueInspector.class),
                Mockito.mock(RedissonClient.class),
                Mockito.mock(VoucherMetrics.class),
                Mockito.mock(TransactionTemplate.class)
        );
        ReflectionTestUtils.setField(task, "batchSize", 100);
        ReflectionTestUtils.setField(task, "maxRetries", 5);
        ReflectionTestUtils.setField(task, "retryBackoffMs", 5000L);
        ReflectionTestUtils.setField(task, "orderQueueShards", 4);

        SeckillPendingRecoveryTask.RecoveryStats stats = task.recoverVoucherOnce(999L, 2000L);

        // 验证传给 selectIdAndStatusByIds 的 orderId 列表严格去重为 1 条，且 Lua 仅执行 1 次！
        ArgumentCaptor<List<Long>> idsCaptor = ArgumentCaptor.forClass(List.class);
        Mockito.verify(orderMapper, Mockito.times(1)).selectIdAndStatusByIds(idsCaptor.capture());
        Assertions.assertEquals(List.of(777001L), idsCaptor.getValue(), "HSCAN 重复 field 必须在批内去重");
        Mockito.verify(redis, Mockito.times(1))
                .execute(Mockito.any(), Mockito.anyList(), Mockito.any(), Mockito.any(), Mockito.any());
        Assertions.assertEquals(1, stats.compensated());
    }
}
