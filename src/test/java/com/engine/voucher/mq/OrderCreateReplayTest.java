package com.engine.voucher.mq;

import com.engine.voucher.config.VoucherMetrics;
import com.engine.voucher.entity.VoucherOrder;
import com.engine.voucher.mapper.MqConsumeLogMapper;
import com.engine.voucher.mapper.VoucherOrderMapper;
import com.engine.voucher.service.LocalMessageService;
import com.engine.voucher.service.StockBucketService;
import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.transaction.TransactionStatus;

import java.util.function.BiFunction;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class OrderCreateReplayTest {
    @Test
    @SuppressWarnings("unchecked")
    void replayAfterConsumeLogCleanupDoesNotCompensateOrDeductAgain() throws Exception {
        long orderId = 9007199254740993L;
        long userId = 9007199254740995L;
        long voucherId = 9007199254740997L;
        String payload = """
                {"orderId":"9007199254740993","userId":"9007199254740995","voucherId":"9007199254740997"}""";
        MqConsumeLogMapper logs = mock(MqConsumeLogMapper.class);
        VoucherOrderMapper orders = mock(VoucherOrderMapper.class);
        StockBucketService stock = mock(StockBucketService.class);
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        RabbitTemplate rabbit = mock(RabbitTemplate.class);
        LocalMessageService localMessages = mock(LocalMessageService.class);
        VoucherMetrics metrics = mock(VoucherMetrics.class);
        TransactionStatus transaction = mock(TransactionStatus.class);
        Channel channel = mock(Channel.class);
        when(stock.execute(eq(voucherId), eq(userId), any())).thenAnswer(invocation ->
                invocation.<BiFunction<Integer, TransactionStatus, Object>>getArgument(2).apply(null, transaction));
        when(orders.insert(any(VoucherOrder.class))).thenThrow(new DuplicateKeyException("PRIMARY"));
        VoucherOrder existing = new VoucherOrder();
        existing.setId(orderId);
        existing.setUserId(userId);
        existing.setVoucherId(voucherId);
        when(orders.selectById(orderId)).thenReturn(existing);
        OrderCreateConsumer consumer = new OrderCreateConsumer(logs, orders, rabbit, stock, redis, localMessages, metrics);

        MessageProperties properties = new MessageProperties();
        properties.setDeliveryTag(10);
        consumer.handleOrderCreate(payload, new Message(new byte[0], properties), channel);

        verify(orders).selectById(orderId);
        verify(transaction).setRollbackOnly();
        verify(channel).basicAck(10, false);
        verify(stock, never()).deduct(anyLong(), nullable(Integer.class));
        verifyNoInteractions(redis, rabbit, localMessages, metrics);
    }
}
