package com.engine.voucher.service;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.List;

import static com.engine.voucher.config.RabbitMqConfig.ORDER_CREATE_ROUTING_KEY;
import static com.engine.voucher.config.RabbitMqConfig.ORDER_EXCHANGE;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class InitialOrderPublisherTest {
    private static final String PAYLOAD = """
            {"orderId":"9007199254740993","userId":"9007199254740995","voucherId":"9007199254740997"}""";
    private static final List<String> KEYS = List.of(InitialOrderPublisher.PENDING, InitialOrderPublisher.ATTEMPTS);

    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final RabbitTemplate rabbit = mock(RabbitTemplate.class);
    private final InitialOrderPublisher publisher = new InitialOrderPublisher(redis, rabbit, true);

    @AfterEach
    void shutdownPublisher() {
        publisher.stopDirectPublisher();
    }

    @Test
    void directPublishRemovesOnlyTheExactMemberAfterAck() {
        publisher.dispatch(PAYLOAD);
        ArgumentCaptor<CorrelationData> captor = ArgumentCaptor.forClass(CorrelationData.class);
        verify(rabbit, timeout(2000)).convertAndSend(eq(ORDER_EXCHANGE), eq(ORDER_CREATE_ROUTING_KEY), eq(PAYLOAD),
                any(MessagePostProcessor.class), captor.capture());
        verifyNoInteractions(redis);

        captor.getValue().getFuture().complete(new CorrelationData.Confirm(true, null));
        verify(redis, timeout(2000)).execute(any(RedisScript.class), eq(KEYS), eq(PAYLOAD));
    }

    @Test
    @SuppressWarnings("unchecked")
    void failedConfirmAndReturnRemainPendingAndRelayUsesTheSamePayload() {
        ZSetOperations<String, String> pending = mock(ZSetOperations.class);
        when(redis.opsForZSet()).thenReturn(pending);
        when(pending.score(InitialOrderPublisher.PENDING, PAYLOAD)).thenReturn(1.0);
        when(redis.execute(any(RedisScript.class), eq(KEYS), eq("16"))).thenReturn(List.of(PAYLOAD));

        publisher.retryDueOrders();
        publisher.retryDueOrders();
        ArgumentCaptor<CorrelationData> captor = ArgumentCaptor.forClass(CorrelationData.class);
        verify(rabbit, times(2)).convertAndSend(eq(ORDER_EXCHANGE), eq(ORDER_CREATE_ROUTING_KEY), eq(PAYLOAD),
                any(MessagePostProcessor.class), captor.capture());
        CorrelationData first = captor.getAllValues().get(0);
        CorrelationData second = captor.getAllValues().get(1);
        assertNotEquals(first.getId(), second.getId());

        first.getFuture().complete(new CorrelationData.Confirm(false, "connection closed"));
        second.setReturned(new ReturnedMessage(new Message(new byte[0]), 312, "NO_ROUTE",
                ORDER_EXCHANGE, ORDER_CREATE_ROUTING_KEY));
        second.getFuture().complete(new CorrelationData.Confirm(true, null));
        verify(redis, never()).execute(any(RedisScript.class), eq(KEYS), eq(PAYLOAD));
    }

    @Test
    void sendExceptionDoesNotMutateRedis() {
        doThrow(new IllegalStateException("connection closed")).when(rabbit).convertAndSend(
                eq(ORDER_EXCHANGE), eq(ORDER_CREATE_ROUTING_KEY), eq(PAYLOAD),
                any(MessagePostProcessor.class), any(CorrelationData.class));
        publisher.dispatch(PAYLOAD);
        verify(rabbit, timeout(2000)).convertAndSend(eq(ORDER_EXCHANGE), eq(ORDER_CREATE_ROUTING_KEY), eq(PAYLOAD),
                any(MessagePostProcessor.class), any(CorrelationData.class));
        verifyNoInteractions(redis);
    }
}
