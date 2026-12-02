package com.engine.voucher.mq;

import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.constant.TraceConstant;
import com.engine.voucher.entity.VoucherOrder;
import com.engine.voucher.mapper.VoucherOrderMapper;
import com.engine.voucher.service.VoucherOrderService;
import com.rabbitmq.client.Channel;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

import java.io.IOException;

import static com.engine.voucher.config.RabbitMqConfig.ORDER_DLQ_ROUTING_KEY;
import static com.engine.voucher.config.RabbitMqConfig.ORDER_DLX_EXCHANGE;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderTimeoutConsumer {
    private static final String RETRY_COUNT_HEADER = "x-retry-count";

    private final VoucherOrderMapper voucherOrderMapper;
    private final VoucherOrderService voucherOrderService;
    private final RabbitTemplate rabbitTemplate;


    @RabbitListener(queues = RabbitMqConfig.ORDER_TIMEOUT_DLQ)
    public void handleOrderTimeout(String orderIdStr, Message message, Channel channel) throws IOException {
        Object traceIdObj = message.getMessageProperties().getHeader(TraceConstant.TRACE_ID_HEADER);
        String traceId = traceIdObj != null ? traceIdObj.toString() : "NO_TRACE";
        MDC.put(TraceConstant.TRACE_ID_KEY, traceId);

        long deliveryTag = message.getMessageProperties().getDeliveryTag();
        Long orderId = null;
        try {
            try {
                orderId = Long.valueOf(orderIdStr);
            } catch (IllegalArgumentException e){
                log.error("参数非法", e);
                sendMessageWithHeaders(ORDER_DLX_EXCHANGE, ORDER_DLQ_ROUTING_KEY, orderIdStr, traceId, 0);
                channel.basicAck(deliveryTag, false);
                return;
            }
            VoucherOrder order = voucherOrderMapper.selectById(orderId);
            if (order == null) {
                channel.basicAck(deliveryTag, false);
                return;
            }
            // DB 退款与 Redis 补偿任务一并提交；无需等待 Redis 可用才 ACK。
            boolean refunded = voucherOrderService.refundOrderAndEnqueueRedis(orderId, order.getVoucherId());
            channel.basicAck(deliveryTag, false);
            if (refunded) {
                log.info("订单超时，DB 已退库，Redis 补偿任务已入表，orderId={}", orderId);
            }

        } catch (Exception e) {
            log.error("处理超时订单异常，转入死信队列，orderId={}", orderId, e);
            sendMessageWithHeaders(ORDER_DLX_EXCHANGE, ORDER_DLQ_ROUTING_KEY, orderIdStr, traceId, 0);
            channel.basicAck(deliveryTag, false);
        } finally {
            MDC.remove(TraceConstant.TRACE_ID_KEY);
        }
    }
    private void sendMessageWithHeaders(String exchange, String routingKey, String payload, String traceId, int retryCount) {
        sendMessageWithHeaders(exchange, routingKey, payload, traceId, retryCount, rabbitTemplate, RETRY_COUNT_HEADER);
    }

    static void sendMessageWithHeaders(String exchange, String routingKey, String payload, String traceId, int retryCount, RabbitTemplate rabbitTemplate, String retryCountHeader) {
        rabbitTemplate.convertAndSend(exchange, routingKey, payload, msg -> {
            if (traceId != null && !"NO_TRACE".equals(traceId)) {
                msg.getMessageProperties().setHeader(TraceConstant.TRACE_ID_HEADER, traceId);
            }
            if (retryCount > 0) {
                msg.getMessageProperties().setHeader(retryCountHeader, retryCount);
            }
            return msg;
        });
    }

}