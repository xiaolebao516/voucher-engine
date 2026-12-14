package com.engine.voucher.config;

import com.engine.voucher.mapper.LocalMessageMapper;
import com.engine.voucher.service.PendingOrderTracker;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.Arrays;

@Slf4j
@Configuration
@RequiredArgsConstructor
public class RabbitConfirmConfig {

    private static final DefaultRedisScript<Long> SECKILL_ROLLBACK_SCRIPT;

    static {
        SECKILL_ROLLBACK_SCRIPT = LuaScripts.loadLong("lua/seckill_rollback.lua");
    }

    private final RabbitTemplate rabbitTemplate;
    private final LocalMessageMapper localMessageMapper;
    private final StringRedisTemplate stringRedisTemplate;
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
                    localMessageMapper.markFailed(5, LocalDateTime.now().plusSeconds(10), msgId);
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
                // 区分「确定未入队」与「断连不确定态」：
                // 1) Broker 主动退回（mandatory=true -> returned!=null）或真实 basic.nack（AMQP 0-9-1 协议帧无 cause，cause==null）：
                //    消息确定未被队列接收，立即原子回滚 Redis 库存、用户集合与 pending 凭据；
                // 2) 本地连接/通道断开触发 PublisherCallbackChannelImpl.shutdownCompleted 合成 NACK（cause!=null 且 returned==null）：
                //    Broker 可能已将消息入队且仅 ACK 帧丢失在断连 TCP 上，禁止盲回滚（防超卖），
                //    保留 seckill:pending:{voucherId} 凭据交由 SeckillPendingRecoveryTask 查库自动重投/收敛闭环。
                boolean definiteBrokerReject = correlationData.getReturned() != null || cause == null;
                if (!definiteBrokerReject) {
                    log.error("[ALERT][SECKILL_MQ_AMBIGUOUS] 发布连接/通道断开导致未确认状态不确定，保留 pending 凭据交由自动恢复任务闭环，orderId={}, cause={}",
                            orderId, cause);
                    return;
                }
                log.error("[ALERT][SECKILL_MQ_FAIL] 秒杀消息确定投递失败，回滚Redis库存与pending凭据，orderId={}, returned={}, cause={}",
                        orderId, correlationData.getReturned() != null, cause);
                try {
                    stringRedisTemplate.execute(
                            SECKILL_ROLLBACK_SCRIPT,
                            Arrays.asList(
                                    "seckill:stock:" + voucherId,
                                    "seckill:order:" + voucherId,
                                    PendingOrderTracker.PENDING_KEY_PREFIX + voucherId,
                                    PendingOrderTracker.RECONCILE_FENCE_PREFIX + voucherId
                            ),
                            userId, pendingMember
                    );
                } catch (Exception e) {
                    log.error("[ALERT][SECKILL_ROLLBACK_FAIL] 确认失败后Redis回滚异常，保留 pending 凭据交由恢复/对账任务修复，orderId={}", orderId, e);
                }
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