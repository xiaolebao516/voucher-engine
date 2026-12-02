package com.engine.voucher.config;

import com.engine.voucher.mapper.LocalMessageMapper;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.context.annotation.Configuration;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;

@Slf4j
@Configuration
@RequiredArgsConstructor
public class RabbitConfirmConfig {

    private final RabbitTemplate rabbitTemplate;
    private final LocalMessageMapper localMessageMapper;

    @PostConstruct
    public void initCallbacks() {
        // 1. 路由失败回调（消息进了 Exchange，但找不到匹配 Queue）
        rabbitTemplate.setReturnsCallback(returned ->
                log.error("[ALERT][MQ_RETURN] 消息路由失败被退回，exchange={}, routingKey={}, replyText={}, body={}",
                        returned.getExchange(), returned.getRoutingKey(), returned.getReplyText(),
                        new String(returned.getMessage().getBody(), StandardCharsets.UTF_8))
        );

        // 2. Broker 确认回调（注意：Spring AMQP 会先填好 correlationData.getReturned() 再调这里）
        rabbitTemplate.setConfirmCallback((correlationData, ack, cause) -> {
            if (correlationData == null || correlationData.getId() == null) {
                if (!ack) {
                    log.error("[ALERT][MQ_NACK] 无业务ID消息发送失败，cause={}", cause);
                }
                return;
            }
            String id = correlationData.getId();
            boolean delivered = ack && correlationData.getReturned() == null;

            // 本地消息表（超时关单等）。初始订单在各自的 CorrelationData future 上处理。
            if (id.startsWith("LOCAL_MSG:")) {
                Long msgId = Long.valueOf(id.substring("LOCAL_MSG:".length()));
                if (delivered) {
                    localMessageMapper.markSent(msgId);
                } else {
                    log.error("[ALERT][LOCAL_MSG_CONFIRM_FAIL] 本地消息投递未确认，msgId={}, ack={}, cause={}", msgId, ack, cause);
                    localMessageMapper.markFailed(5, LocalDateTime.now().plusSeconds(10), msgId);
                }
            }
        });
    }
}
