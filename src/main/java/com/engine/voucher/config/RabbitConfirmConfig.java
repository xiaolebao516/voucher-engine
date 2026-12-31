package com.engine.voucher.config;

import com.engine.voucher.mapper.LocalMessageMapper;
import com.engine.voucher.service.LocalMessageService;
import com.engine.voucher.service.PendingOrderTracker;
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
    private final PendingOrderTracker pendingOrderTracker;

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

            // 分支 A：本地消息表（超时关单等）
            if (id.startsWith("LOCAL_MSG:")) {
                Long msgId = Long.valueOf(id.substring("LOCAL_MSG:".length()));
                if (delivered) {
                    localMessageMapper.markSent(msgId);
                } else {
                    log.error("[ALERT][LOCAL_MSG_CONFIRM_FAIL] 本地消息投递未确认，msgId={}, ack={}, cause={}", msgId, ack, cause);
                    localMessageMapper.markFailed(5, LocalMessageService.delayedRetryTime(LocalDateTime.now(), 10L), msgId);
                }
                return;
            }

            // 分支 B：秒杀下单消息（格式 SECKILL:orderId:voucherId:userId）
            if (id.startsWith("SECKILL:")) {
                String[] parts = id.split(":");
                if (parts.length < 4) {
                    return;
                }
                String orderId = parts[1], voucherId = parts[2], userId = parts[3];
                String pendingMember = orderId + ":" + userId;
                if (delivered) {
                    // Broker 已确认持久化接收：无锁入队合并批量 ZREM，正常快路径零额外 Redis RTT
                    pendingOrderTracker.markConfirmed(Long.parseLong(voucherId), pendingMember);
                    return;
                }
                // 发布失败回调只证明「本次投递尝试」未确认，不能证明同 orderId 未被恢复任务重投并落库。
                // 无论是真实 Broker basic.nack(ack=false, cause=null, returned=null)、
                // mandatory basic.return 后 basic.ack(returned!=null)，还是客户端断连合成 NACK(cause!=null)，
                // 一律禁止在此直接回滚 Redis 库存/用户去重集合，保留持久化 pending 凭据，
                // 统一交由 SeckillPendingRecoveryTask 与 MySQL 主键/唯一键/status=4 墓碑线性化裁决。
                String signalType;
                if (correlationData.getReturned() != null) {
                    signalType = "mandatory_return";
                } else if (!ack && cause == null) {
                    signalType = "broker_basic_nack";
                } else if (!ack) {
                    signalType = "client_synthesized_nack";
                } else {
                    signalType = "other_unconfirmed";
                }
                log.warn("[SECKILL_MQ_NOT_CONFIRMED] 保留持久化 pending 交由恢复任务与 MySQL 裁决，signalType={}, orderId={}, ack={}, returned={}, cause={}",
                        signalType, orderId, ack, correlationData.getReturned() != null, cause);
                return;
            }

            // 分支 C：pending 恢复任务安全重投消息（格式 PENDING_RETRY:orderId:voucherId:userId）
            // 注意：重投消息不提前清理 pending，统一由 SeckillPendingRecoveryTask 查 MySQL 确认落库后再 ZREM，形成端到端落库闭环。
            if (id.startsWith("PENDING_RETRY:") && !delivered) {
                log.warn("[ALERT][SECKILL_PENDING_RETRY_FAIL] pending 恢复重投未确认，待下轮重试或兜底补偿，id={}, ack={}, returned={}, cause={}",
                        id, ack, correlationData.getReturned() != null, cause);
            }
        });
    }
}