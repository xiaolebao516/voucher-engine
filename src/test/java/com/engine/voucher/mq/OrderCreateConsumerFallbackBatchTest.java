package com.engine.voucher.mq;

import com.engine.voucher.config.VoucherMetrics;
import com.engine.voucher.entity.VoucherOrder;
import com.engine.voucher.mapper.StockBucketMapper;
import com.engine.voucher.mapper.VoucherMapper;
import com.engine.voucher.mapper.VoucherOrderMapper;
import com.engine.voucher.service.StockBucketService;
import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrderCreateConsumerFallbackBatchTest {

    @Test
    @DisplayName("首选桶为空且其余桶有库存时，整批走 executeBucketFallbackBatchTx 批量提交而非逐单兜底")
    void emptyPreferredBucketCommitsInFallbackBatchWithoutSingleFallback() throws Exception {
        long voucherId = 99L;
        VoucherMapper voucherMapper = mock(VoucherMapper.class);
        StockBucketMapper stockBucketMapper = mock(StockBucketMapper.class);
        VoucherOrderMapper voucherOrderMapper = mock(VoucherOrderMapper.class);
        RabbitTemplate rabbitTemplate = mock(RabbitTemplate.class);
        StringRedisTemplate stringRedisTemplate = mock(StringRedisTemplate.class);
        VoucherMetrics voucherMetrics = mock(VoucherMetrics.class);
        Channel channel = mock(Channel.class);

        TransactionTemplate txTemplate = new TransactionTemplate() {
            @Override
            public <T> T execute(TransactionCallback<T> action) {
                return action.doInTransaction(new SimpleTransactionStatus());
            }
        };

        StockBucketService stockBucketService = new StockBucketService(voucherMapper, stockBucketMapper, txTemplate);
        OrderCreateConsumer consumer = new OrderCreateConsumer(
                voucherOrderMapper,
                rabbitTemplate,
                stockBucketService,
                stringRedisTemplate,
                txTemplate,
                voucherMetrics
        );

        when(voucherMapper.selectStockBucketCount(voucherId)).thenReturn(4);
        when(voucherOrderMapper.insertIgnoreBatch(anyList())).thenAnswer(inv -> ((List<?>) inv.getArgument(0)).size());
        when(voucherOrderMapper.selectExistingIds(anyList())).thenReturn(List.of());
        // 快路径首选桶 0 已空，触发 StockExhaustedException 进入 executeBucketFallbackBatchTx
        when(stockBucketMapper.deductByDelta(voucherId, 0, 4)).thenReturn(0);
        when(stockBucketMapper.selectPositiveBucketsForUpdate(voucherId)).thenReturn(List.of(
                bucket(1, 2),
                bucket(2, 5)
        ));
        when(stockBucketMapper.deductByDelta(voucherId, 1, 2)).thenReturn(1);
        when(stockBucketMapper.deductByDelta(voucherId, 2, 2)).thenReturn(1);

        List<Message> batch = List.of(
                orderMessage(1001L, 8000L, voucherId, 1L),
                orderMessage(1002L, 8004L, voucherId, 2L),
                orderMessage(1003L, 8008L, voucherId, 3L),
                orderMessage(1004L, 8012L, voucherId, 4L)
        );

        consumer.handleOrderCreateBatch(batch, channel);

        verify(stockBucketMapper).selectPositiveBucketsForUpdate(voucherId);
        verify(voucherOrderMapper, times(2)).insertIgnoreBatch(anyList());
        InOrder deductOrder = inOrder(stockBucketMapper);
        deductOrder.verify(stockBucketMapper).deductByDelta(voucherId, 0, 4);
        deductOrder.verify(stockBucketMapper).deductByDelta(voucherId, 1, 2);
        deductOrder.verify(stockBucketMapper).deductByDelta(voucherId, 2, 2);

        // 确认未回退到逐单兜底路径
        verify(voucherOrderMapper, never()).insert(any(VoucherOrder.class));
        verify(stockBucketMapper, never()).deduct(anyLong(), anyInt());
        verify(voucherMetrics).recordCommitted(4);
        verify(channel).basicAck(4L, true);
    }

    @Test
    @DisplayName("4 个并发消费者线程各自轮询互斥桶切片且完整覆盖全部 16 个库存桶")
    void fourConsumersSelectDisjointSlicesCoveringAllSixteenBuckets() throws Exception {
        TransactionTemplate txTemplate = mock(TransactionTemplate.class);
        OrderCreateConsumer consumer = new OrderCreateConsumer(
                mock(VoucherOrderMapper.class),
                mock(RabbitTemplate.class),
                new StockBucketService(mock(VoucherMapper.class), mock(StockBucketMapper.class), txTemplate),
                mock(StringRedisTemplate.class),
                txTemplate,
                mock(VoucherMetrics.class)
        );
        java.util.List<java.util.Set<Integer>> perThread = new java.util.concurrent.CopyOnWriteArrayList<>();
        java.util.List<Thread> threads = new java.util.ArrayList<>();
        for (int t = 0; t < 4; t++) {
            Thread th = new Thread(() -> {
                java.util.Set<Integer> seen = new java.util.HashSet<>();
                for (int i = 0; i < 8; i++) {
                    seen.add(consumer.selectBatchBucket(16));
                }
                perThread.add(seen);
            });
            threads.add(th);
            th.start();
        }
        for (Thread th : threads) {
            th.join(5000);
        }
        org.junit.jupiter.api.Assertions.assertEquals(4, perThread.size());
        java.util.Set<Integer> union = new java.util.HashSet<>();
        for (java.util.Set<Integer> s : perThread) {
            org.junit.jupiter.api.Assertions.assertEquals(4, s.size(), "每个消费者应轮询 4 个桶: " + s);
            for (Integer b : s) {
                org.junit.jupiter.api.Assertions.assertTrue(union.add(b), "不同消费者不得共享库存桶: " + b);
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(16, union.size());
    }

    private static StockBucketMapper.BucketStock bucket(int bucketId, int stock) {
        StockBucketMapper.BucketStock bs = new StockBucketMapper.BucketStock();
        bs.setBucketId(bucketId);
        bs.setStock(stock);
        return bs;
    }

    private static Message orderMessage(long orderId, long userId, long voucherId, long deliveryTag) {
        String body = "{\"orderId\":" + orderId + ",\"userId\":" + userId + ",\"voucherId\":" + voucherId + "}";
        MessageProperties props = new MessageProperties();
        props.setDeliveryTag(deliveryTag);
        return new Message(body.getBytes(StandardCharsets.UTF_8), props);
    }
}
