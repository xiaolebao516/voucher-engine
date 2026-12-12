package com.engine.voucher.mq;

import com.engine.voucher.config.RabbitMqConfig;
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
import org.springframework.amqp.core.MessagePostProcessor;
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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrderCreateConsumerFallbackBatchTest {

    private static final long VOUCHER_ID = 99L;

    @Test
    @DisplayName("正常无冲突快路径保持原 insertIgnoreBatch，不生成/不写 claim_token，也不触发归属回查")
    void fastPathDoesNotWriteClaimTokenOrRunExtraLookup() throws Exception {
        TestHarness h = new TestHarness();
        when(h.voucherMapper.selectStockBucketCount(VOUCHER_ID)).thenReturn(4);
        when(h.voucherOrderMapper.insertIgnoreBatch(anyList())).thenAnswer(inv -> ((List<?>) inv.getArgument(0)).size());
        when(h.stockBucketMapper.deductByDelta(VOUCHER_ID, 0, 2)).thenReturn(1);

        List<Message> batch = List.of(
                orderMessage(1001L, 8000L, VOUCHER_ID, 1L),
                orderMessage(1002L, 8004L, VOUCHER_ID, 2L)
        );

        h.consumer.handleOrderCreateBatch(batch, h.channel);

        verify(h.voucherOrderMapper, times(1)).insertIgnoreBatch(anyList());
        verify(h.voucherOrderMapper, never()).insertIgnoreBatchWithClaimToken(anyList(), anyLong());
        verify(h.voucherOrderMapper, never()).selectClaimedOrders(anyList(), anyLong());
        verify(h.voucherOrderMapper, never()).selectExistingOrdersForShare(anyList());
        verify(h.voucherOrderMapper, never()).selectExistingIds(anyList());
        verify(h.stockBucketMapper).deductByDelta(VOUCHER_ID, 0, 2);
        verify(h.voucherMetrics).recordCommitted(2);
        verify(h.channel).basicAck(2L, true);
    }

    @Test
    @DisplayName("首选桶为空且其余桶有库存时，整批走 executeBucketFallbackBatchTx 批量提交而非逐单兜底")
    void emptyPreferredBucketCommitsInFallbackBatchWithoutSingleFallback() throws Exception {
        TestHarness h = new TestHarness();
        when(h.voucherMapper.selectStockBucketCount(VOUCHER_ID)).thenReturn(4);
        when(h.voucherOrderMapper.insertIgnoreBatch(anyList())).thenAnswer(inv -> ((List<?>) inv.getArgument(0)).size());
        when(h.voucherOrderMapper.selectExistingOrdersForShare(anyList())).thenReturn(List.of());
        when(h.voucherOrderMapper.insertIgnoreBatchWithClaimToken(anyList(), anyLong()))
                .thenAnswer(inv -> ((List<?>) inv.getArgument(0)).size());
        // 快路径首选桶 0 已空，触发 StockExhaustedException 进入 executeBucketFallbackBatchTx
        when(h.stockBucketMapper.deductByDelta(VOUCHER_ID, 0, 4)).thenReturn(0);
        when(h.stockBucketMapper.selectPositiveBucketsForUpdate(VOUCHER_ID)).thenReturn(List.of(
                bucket(1, 2),
                bucket(2, 5)
        ));
        when(h.stockBucketMapper.deductByDelta(VOUCHER_ID, 1, 2)).thenReturn(1);
        when(h.stockBucketMapper.deductByDelta(VOUCHER_ID, 2, 2)).thenReturn(1);

        List<Message> batch = List.of(
                orderMessage(1001L, 8000L, VOUCHER_ID, 1L),
                orderMessage(1002L, 8004L, VOUCHER_ID, 2L),
                orderMessage(1003L, 8008L, VOUCHER_ID, 3L),
                orderMessage(1004L, 8012L, VOUCHER_ID, 4L)
        );

        h.consumer.handleOrderCreateBatch(batch, h.channel);

        verify(h.stockBucketMapper).selectPositiveBucketsForUpdate(VOUCHER_ID);
        verify(h.voucherOrderMapper, times(1)).insertIgnoreBatch(anyList());
        verify(h.voucherOrderMapper, times(1)).insertIgnoreBatchWithClaimToken(anyList(), anyLong());
        // 无冲突换桶整批全部插入成功，无需额外 selectClaimedOrders
        verify(h.voucherOrderMapper, never()).selectClaimedOrders(anyList(), anyLong());
        InOrder deductOrder = inOrder(h.stockBucketMapper);
        deductOrder.verify(h.stockBucketMapper).deductByDelta(VOUCHER_ID, 0, 4);
        deductOrder.verify(h.stockBucketMapper).deductByDelta(VOUCHER_ID, 1, 2);
        deductOrder.verify(h.stockBucketMapper).deductByDelta(VOUCHER_ID, 2, 2);

        // 确认未回退到逐单兜底路径
        verify(h.voucherOrderMapper, never()).insert(any(VoucherOrder.class));
        verify(h.stockBucketMapper, never()).deduct(anyLong(), anyInt());
        verify(h.voucherMetrics).recordCommitted(4);
        verify(h.channel).basicAck(4L, true);
    }

    @Test
    @DisplayName("冲突路径仅按 claim_token 归属扣减，且接受换桶后不同 stock_bucket_id 的合法重投")
    void conflictAwareBatchAttributesStockOnlyToClaimedRowsAndAcceptsFallbackBucketRedelivery() throws Exception {
        TestHarness h = new TestHarness();
        when(h.voucherMapper.selectStockBucketCount(VOUCHER_ID)).thenReturn(4);
        // 快路径插入数小于批次大小，进入 executeConflictAwareBatchTx
        when(h.voucherOrderMapper.insertIgnoreBatch(anyList())).thenReturn(1);
        when(h.voucherOrderMapper.insertIgnoreBatchWithClaimToken(anyList(), anyLong())).thenReturn(1);
        when(h.voucherOrderMapper.selectClaimedOrders(eq(List.of(2001L, 2002L, 2003L)), anyLong()))
                .thenReturn(List.of(orderRow(2001L, 8000L, VOUCHER_ID, 0)));
        // 2002 已存在（同 orderId/userId/voucherId，但实际落库桶为 3，不同于首选桶 1）-> 合法重投，不误判身份冲突、不补偿 Redis
        // 2003 不存在（uk_user_voucher 冲突）-> 业务重复下单，触发 Redis 补偿
        when(h.voucherOrderMapper.selectExistingOrdersForShare(eq(List.of(2002L, 2003L))))
                .thenReturn(List.of(orderRow(2002L, 8001L, VOUCHER_ID, 3)));
        when(h.stockBucketMapper.deductByDelta(VOUCHER_ID, 0, 1)).thenReturn(1);
        when(h.stringRedisTemplate.execute(any(), anyList(), eq("604800"))).thenReturn(0L);

        List<Message> batch = List.of(
                orderMessage(2001L, 8000L, VOUCHER_ID, 1L),
                orderMessage(2002L, 8001L, VOUCHER_ID, 2L),
                orderMessage(2003L, 8002L, VOUCHER_ID, 3L)
        );

        h.consumer.handleOrderCreateBatch(batch, h.channel);

        verify(h.stockBucketMapper, times(1)).deductByDelta(VOUCHER_ID, 0, 1);
        verify(h.stockBucketMapper, never()).deductByDelta(eq(VOUCHER_ID), eq(1), anyInt());
        verify(h.stockBucketMapper, never()).deductByDelta(eq(VOUCHER_ID), eq(3), anyInt());
        verify(h.stringRedisTemplate, times(1)).execute(
                any(),
                eq(List.of("seckill:stock:" + VOUCHER_ID, "seckill:comp:2003")),
                eq("604800")
        );
        verify(h.voucherOrderMapper, never()).insert(any(VoucherOrder.class));
        verify(h.voucherMetrics).recordCommitted(1);
        verify(h.channel).basicAck(3L, true);
    }

    @Test
    @DisplayName("换桶批处理出现部分冲突时，按持久化 claimed 行的实际 stock_bucket_id 精确扣减并补偿重复下单")
    void bucketFallbackBatchWithPartialConflictAttributesStockByPersistedClaimedBuckets() throws Exception {
        TestHarness h = new TestHarness();
        when(h.voucherMapper.selectStockBucketCount(VOUCHER_ID)).thenReturn(4);
        when(h.voucherOrderMapper.insertIgnoreBatch(anyList())).thenReturn(3);
        when(h.stockBucketMapper.deductByDelta(VOUCHER_ID, 0, 3)).thenReturn(0);
        when(h.stockBucketMapper.selectPositiveBucketsForUpdate(VOUCHER_ID)).thenReturn(List.of(
                bucket(1, 1),
                bucket(2, 5)
        ));
        // 首次 pre-check 返回空；插入时 3003 撞 uk_user_voucher，仅 3001(桶1)/3002(桶2) 新插入
        when(h.voucherOrderMapper.selectExistingOrdersForShare(eq(List.of(3001L, 3002L, 3003L))))
                .thenReturn(List.of());
        when(h.voucherOrderMapper.insertIgnoreBatchWithClaimToken(anyList(), anyLong())).thenReturn(2);
        when(h.voucherOrderMapper.selectClaimedOrders(eq(List.of(3001L, 3002L, 3003L)), anyLong()))
                .thenReturn(List.of(
                        orderRow(3001L, 8000L, VOUCHER_ID, 1),
                        orderRow(3002L, 8004L, VOUCHER_ID, 2)
                ));
        when(h.voucherOrderMapper.selectExistingOrdersForShare(eq(List.of(3003L))))
                .thenReturn(List.of());
        when(h.stockBucketMapper.deductByDelta(VOUCHER_ID, 1, 1)).thenReturn(1);
        when(h.stockBucketMapper.deductByDelta(VOUCHER_ID, 2, 1)).thenReturn(1);
        when(h.stringRedisTemplate.execute(any(), anyList(), eq("604800"))).thenReturn(0L);

        List<Message> batch = List.of(
                orderMessage(3001L, 8000L, VOUCHER_ID, 1L),
                orderMessage(3002L, 8004L, VOUCHER_ID, 2L),
                orderMessage(3003L, 8008L, VOUCHER_ID, 3L)
        );

        h.consumer.handleOrderCreateBatch(batch, h.channel);

        InOrder deductOrder = inOrder(h.stockBucketMapper);
        deductOrder.verify(h.stockBucketMapper).deductByDelta(VOUCHER_ID, 0, 3);
        deductOrder.verify(h.stockBucketMapper).deductByDelta(VOUCHER_ID, 1, 1);
        deductOrder.verify(h.stockBucketMapper).deductByDelta(VOUCHER_ID, 2, 1);
        verify(h.stringRedisTemplate, times(1)).execute(
                any(),
                eq(List.of("seckill:stock:" + VOUCHER_ID, "seckill:comp:3003")),
                eq("604800")
        );
        verify(h.voucherOrderMapper, never()).insert(any(VoucherOrder.class));
        verify(h.voucherMetrics).recordCommitted(2);
        verify(h.channel).basicAck(3L, true);
    }

    @Test
    @DisplayName("同 orderId 但 userId/voucherId 不一致时，批处理与逐单兜底均拒绝静默跳过（不扣库存、不误补偿、转重试/异常路径）")
    void mismatchedBusinessIdentityForExistingOrderIdFailsClosedWithoutSilentSkip() throws Exception {
        TestHarness h = new TestHarness();
        when(h.voucherMapper.selectStockBucketCount(VOUCHER_ID)).thenReturn(4);
        when(h.voucherOrderMapper.insertIgnoreBatch(anyList())).thenReturn(0);
        when(h.voucherOrderMapper.insertIgnoreBatchWithClaimToken(anyList(), anyLong())).thenReturn(0);
        when(h.voucherOrderMapper.selectExistingOrdersForShare(eq(List.of(4001L))))
                .thenReturn(List.of(orderRow(4001L, 9999L, VOUCHER_ID, 0)));
        when(h.voucherOrderMapper.selectById(4001L)).thenReturn(orderRow(4001L, 9999L, VOUCHER_ID, 0));

        List<Message> batch = List.of(orderMessage(4001L, 8000L, VOUCHER_ID, 1L));

        h.consumer.handleOrderCreateBatch(batch, h.channel);

        verify(h.stockBucketMapper, never()).deductByDelta(anyLong(), anyInt(), anyInt());
        verify(h.stockBucketMapper, never()).deduct(anyLong(), anyInt());
        verify(h.stringRedisTemplate, never()).execute(any(), anyList(), any());
        verify(h.rabbitTemplate, times(1)).convertAndSend(
                eq(RabbitMqConfig.ORDER_RETRY_EXCHANGE),
                eq(RabbitMqConfig.ORDER_RETRY_5S_ROUTING_KEY),
                any(Object.class),
                any(MessagePostProcessor.class)
        );
        verify(h.voucherMetrics, never()).recordCommitted(anyInt());
        verify(h.channel).basicAck(1L, true);
    }

    private static final class TestHarness {
        final VoucherMapper voucherMapper = mock(VoucherMapper.class);
        final StockBucketMapper stockBucketMapper = mock(StockBucketMapper.class);
        final VoucherOrderMapper voucherOrderMapper = mock(VoucherOrderMapper.class);
        final RabbitTemplate rabbitTemplate = mock(RabbitTemplate.class);
        final StringRedisTemplate stringRedisTemplate = mock(StringRedisTemplate.class);
        final VoucherMetrics voucherMetrics = mock(VoucherMetrics.class);
        final Channel channel = mock(Channel.class);
        final OrderCreateConsumer consumer;

        TestHarness() {
            TransactionTemplate txTemplate = new TransactionTemplate() {
                @Override
                public <T> T execute(TransactionCallback<T> action) {
                    return action.doInTransaction(new SimpleTransactionStatus());
                }
            };
            StockBucketService stockBucketService = new StockBucketService(voucherMapper, stockBucketMapper, txTemplate);
            this.consumer = new OrderCreateConsumer(
                    voucherOrderMapper,
                    rabbitTemplate,
                    stockBucketService,
                    stringRedisTemplate,
                    txTemplate,
                    voucherMetrics
            );
        }
    }

    private static StockBucketMapper.BucketStock bucket(int bucketId, int stock) {
        StockBucketMapper.BucketStock bs = new StockBucketMapper.BucketStock();
        bs.setBucketId(bucketId);
        bs.setStock(stock);
        return bs;
    }

    private static VoucherOrder orderRow(long orderId, long userId, long voucherId, Integer bucketId) {
        VoucherOrder o = new VoucherOrder();
        o.setId(orderId);
        o.setUserId(userId);
        o.setVoucherId(voucherId);
        o.setStockBucketId(bucketId);
        return o;
    }

    private static Message orderMessage(long orderId, long userId, long voucherId, long deliveryTag) {
        String body = "{\"orderId\":" + orderId + ",\"userId\":" + userId + ",\"voucherId\":" + voucherId + "}";
        MessageProperties props = new MessageProperties();
        props.setDeliveryTag(deliveryTag);
        return new Message(body.getBytes(StandardCharsets.UTF_8), props);
    }
}
