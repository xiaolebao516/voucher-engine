package com.engine.voucher.config;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConfirmListener;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ReturnCallback;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.ChannelProxy;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.connection.PendingConfirm;
import org.springframework.amqp.rabbit.connection.PublisherCallbackChannel;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

class StripedPublisherConnectionFactoryTest {

    @Test
    @DisplayName("复用长生命周期 confirm 通道且不触发物理关闭，并完整回调 ConfirmListener")
    void reusesLongLivedConfirmChannelsAndPreservesCallbacks() throws Exception {
        com.rabbitmq.client.ConnectionFactory rawFactory = mock(com.rabbitmq.client.ConnectionFactory.class);
        Connection rawConn = mock(Connection.class);
        Channel rawCh = mock(Channel.class);

        when(rawFactory.newConnection(anyString())).thenReturn(rawConn);
        when(rawConn.isOpen()).thenReturn(true);
        when(rawConn.createChannel()).thenReturn(rawCh);
        when(rawCh.isOpen()).thenReturn(true);
        when(rawCh.getChannelNumber()).thenReturn(1);

        CachingConnectionFactory ccf = mock(CachingConnectionFactory.class);
        when(ccf.getRabbitConnectionFactory()).thenReturn(rawFactory);
        when(ccf.isPublisherConfirms()).thenReturn(true);
        when(ccf.isPublisherReturns()).thenReturn(true);

        StripedPublisherConnectionFactory striped = new StripedPublisherConnectionFactory(ccf, 1, 1, 2, 2000);
        try {
            assertTrue(striped.isPublisherConfirms());
            assertTrue(striped.isPublisherReturns());

            org.springframework.amqp.rabbit.connection.Connection springConn = striped.createConnection();
            Channel ch1 = springConn.createChannel(false);
            assertInstanceOf(PublisherCallbackChannel.class, ch1);
            assertInstanceOf(ChannelProxy.class, ch1);
            assertTrue(((ChannelProxy) ch1).isConfirmSelected());

            PublisherCallbackChannel pcb = (PublisherCallbackChannel) ch1;
            CountDownLatch acked = new CountDownLatch(1);
            PublisherCallbackChannel.Listener listener = mock(PublisherCallbackChannel.Listener.class);
            when(listener.getUUID()).thenReturn("listener-1");
            when(listener.isConfirmListener()).thenReturn(true);
            doAnswer(inv -> {
                acked.countDown();
                return null;
            }).when(listener).handleConfirm(any(PendingConfirm.class), eq(true));

            pcb.addListener(listener);
            pcb.addPendingConfirm(listener, 1L, new PendingConfirm(new CorrelationData("SECKILL:1:1:1"), System.currentTimeMillis()));

            // Double close must be idempotent and MUST NOT close the underlying raw channel
            ch1.close();
            ch1.close();
            verify(rawCh, never()).close();

            // Second acquire reuses the exact same raw channel without reopening
            Channel ch2 = springConn.createChannel(false);
            assertSame(((ChannelProxy) ch1).getTargetChannel(), ((ChannelProxy) ch2).getTargetChannel());
            ch2.close();

            verify(rawConn, times(1)).createChannel();
            verify(rawCh, times(1)).confirmSelect();

            // Trigger broker ACK on the captured ConfirmListener
            ArgumentCaptor<ConfirmListener> cap = ArgumentCaptor.forClass(ConfirmListener.class);
            verify(rawCh).addConfirmListener(cap.capture());
            verify(rawCh).addReturnListener(any(ReturnCallback.class));
            cap.getValue().handleAck(1L, false);
            assertTrue(acked.await(3, TimeUnit.SECONDS), "ConfirmCallback must be invoked asynchronously");
        } finally {
            striped.destroy();
        }
        verify(rawCh, atLeastOnce()).close();
        verify(rawConn, atLeastOnce()).close(anyInt());
    }

    @Test
    @DisplayName("底层通道异常关闭后，下次租用自动透明重建且不泄露槽位")
    void recreatesChannelWhenUnderlyingClosesWithoutLeakingSlot() throws Exception {
        com.rabbitmq.client.ConnectionFactory rawFactory = mock(com.rabbitmq.client.ConnectionFactory.class);
        Connection rawConn = mock(Connection.class);
        Channel rawCh1 = mock(Channel.class);
        Channel rawCh2 = mock(Channel.class);

        AtomicBoolean ch1Open = new AtomicBoolean(true);
        when(rawFactory.newConnection(anyString())).thenReturn(rawConn);
        when(rawConn.isOpen()).thenReturn(true);
        AtomicInteger createCnt = new AtomicInteger(0);
        when(rawConn.createChannel()).thenAnswer(inv -> createCnt.incrementAndGet() == 1 ? rawCh1 : rawCh2);
        when(rawCh1.isOpen()).thenAnswer(inv -> ch1Open.get());
        when(rawCh2.isOpen()).thenReturn(true);

        CachingConnectionFactory ccf = mock(CachingConnectionFactory.class);
        when(ccf.getRabbitConnectionFactory()).thenReturn(rawFactory);
        when(ccf.isPublisherConfirms()).thenReturn(true);
        when(ccf.isPublisherReturns()).thenReturn(true);

        StripedPublisherConnectionFactory striped = new StripedPublisherConnectionFactory(ccf, 1, 1, 1, 2000);
        try {
            Channel lease1 = striped.createConnection().createChannel(false);
            ch1Open.set(false);
            lease1.close();

            Channel lease2 = striped.createConnection().createChannel(false);
            assertNotSame(((ChannelProxy) lease1).getTargetChannel(), ((ChannelProxy) lease2).getTargetChannel());
            lease2.close();
            verify(rawConn, times(2)).createChannel();
            verify(rawCh2, times(1)).confirmSelect();
        } finally {
            striped.destroy();
        }
    }

    @Test
    @DisplayName("完整驱动 RabbitTemplate.convertAndSend + CorrelationData + ConfirmCallback")
    void drivesRealRabbitTemplateConvertAndSendWithCorrelatedConfirm() throws Exception {
        com.rabbitmq.client.ConnectionFactory rawFactory = mock(com.rabbitmq.client.ConnectionFactory.class);
        Connection rawConn = mock(Connection.class);
        Channel rawCh = mock(Channel.class);

        when(rawFactory.newConnection(anyString())).thenReturn(rawConn);
        when(rawConn.isOpen()).thenReturn(true);
        when(rawConn.createChannel()).thenReturn(rawCh);
        when(rawCh.isOpen()).thenReturn(true);
        when(rawCh.getChannelNumber()).thenReturn(1);
        AtomicInteger seq = new AtomicInteger(0);
        when(rawCh.getNextPublishSeqNo()).thenAnswer(inv -> (long) seq.incrementAndGet());

        CachingConnectionFactory ccf = mock(CachingConnectionFactory.class);
        when(ccf.getRabbitConnectionFactory()).thenReturn(rawFactory);
        when(ccf.isPublisherConfirms()).thenReturn(true);
        when(ccf.isPublisherReturns()).thenReturn(true);

        StripedPublisherConnectionFactory striped = new StripedPublisherConnectionFactory(ccf, 1, 1, 2, 2000);
        try {
            org.springframework.amqp.rabbit.core.RabbitTemplate template = new org.springframework.amqp.rabbit.core.RabbitTemplate(striped);
            template.setMandatory(true);
            CountDownLatch confirmed = new CountDownLatch(3);
            template.setConfirmCallback((cd, ack, cause) -> {
                if (ack && cd != null && cd.getId() != null && cd.getId().startsWith("SECKILL:")) {
                    confirmed.countDown();
                }
            });

            template.convertAndSend("order.direct.exchange", "order.create", "{\"orderId\":1}", new CorrelationData("SECKILL:1:1:1"));
            template.convertAndSend("order.direct.exchange", "order.create", "{\"orderId\":2}", new CorrelationData("SECKILL:2:1:2"));
            template.convertAndSend("order.direct.exchange", "order.create", "{\"orderId\":3}", new CorrelationData("SECKILL:3:1:3"));

            verify(rawConn, times(1)).createChannel();
            verify(rawCh, times(1)).confirmSelect();
            verify(rawCh, times(3)).basicPublish(eq("order.direct.exchange"), eq("order.create"), eq(true), any(), any());
            verify(rawCh, never()).close();

            ArgumentCaptor<ConfirmListener> cap = ArgumentCaptor.forClass(ConfirmListener.class);
            verify(rawCh).addConfirmListener(cap.capture());
            cap.getValue().handleAck(3L, true);
            assertTrue(confirmed.await(3, TimeUnit.SECONDS), "All 3 correlated confirms must complete via RabbitTemplate");
        } finally {
            striped.destroy();
        }
    }
}
