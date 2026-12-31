package com.engine.voucher.service;

import cn.hutool.core.util.IdUtil;
import com.engine.voucher.constant.TraceConstant;
import com.engine.voucher.entity.LocalMessage;
import com.engine.voucher.mapper.LocalMessageMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;

@Service
@Slf4j
@RequiredArgsConstructor
public class LocalMessageService {

    public static final String REDIS_REFUND = "REDIS_REFUND";

    private static final int MAX_RETRY_COUNT = 5;
    private static final long BASE_BACKOFF_SECONDS = 10L;
    private static final long MAX_BACKOFF_SECONDS = 600L;

    private final LocalMessageMapper localMessageMapper;
    private final RabbitTemplate rabbitTemplate;
    private final LocalMessageTxService localMessageTxService;

    /**
     * 规范即时扫描任务的 next_retry_time（向下截断至整秒）：
     * MySQL DATETIME(0) 列会对 .500-.999 秒向上舍入至下一秒；向下截断保证写入值 <= now，
     * 紧随其后的定时或测试即时扫描绝不会因四舍五入漏拉取。
     */
    public static LocalDateTime immediateRetryTime(LocalDateTime now) {
        return now.truncatedTo(ChronoUnit.SECONDS);
    }

    /**
     * 规范延迟退避重试的 next_retry_time（向上取整秒后再加 delaySeconds）：
     * 保证退避时间严格 >= delaySeconds（绝不因截断纳秒而提前触发），同时消除 MySQL DATETIME(0) 舍入抖动。
     */
    public static LocalDateTime delayedRetryTime(LocalDateTime now, long delaySeconds) {
        if (delaySeconds <= 0L) {
            return immediateRetryTime(now);
        }
        LocalDateTime base = now.getNano() > 0
                ? now.truncatedTo(ChronoUnit.SECONDS).plusSeconds(1)
                : now;
        return base.plusSeconds(delaySeconds);
    }

    /**
     * 在当前业务事务内写入本地消息；调用方在事务结束、连接归还后即时投递。
     */
    public LocalMessage saveMessage(String bizType, String bizId,
                                       String exchange, String routingKey, String payload) {
        return saveMessage(bizType, bizId, exchange, routingKey, payload, LocalDateTime.now());
    }

    public LocalMessage saveMessage(String bizType, String bizId,
                                    String exchange, String routingKey, String payload, LocalDateTime now) {
        LocalMessage msg = new LocalMessage();
        msg.setId(IdUtil.getSnowflakeNextId());
        msg.setBizType(bizType);
        msg.setBizId(bizId);
        msg.setExchange(exchange);
        msg.setRoutingKey(routingKey);
        msg.setPayload(payload);
        msg.setTraceId(MDC.get(TraceConstant.TRACE_ID_KEY));
        msg.setStatus(0);
        msg.setRetryCount(0);
        msg.setNextRetryTime(immediateRetryTime(now));

        localMessageMapper.insert(msg);

        return msg;
    }

    public void sendMessage(LocalMessage msg) {
        if (REDIS_REFUND.equals(msg.getBizType())) {
            throw new IllegalArgumentException("Redis 补偿任务不能投递 MQ");
        }
        // 即时投递与 relay 都必须在业务事务资源释放后调用。
        if (TransactionSynchronizationManager.isActualTransactionActive()
                || TransactionSynchronizationManager.isSynchronizationActive()) {
            throw new IllegalStateException("本地消息投递必须在事务之外执行");
        }
        try {
            CorrelationData correlationData = new CorrelationData("LOCAL_MSG:" + msg.getId());
            rabbitTemplate.convertAndSend(
                    msg.getExchange(),
                    msg.getRoutingKey(),
                    msg.getPayload(),
                    message -> {
                        message.getMessageProperties().setMessageId(String.valueOf(msg.getId()));
                        if (msg.getTraceId() != null) {
                            message.getMessageProperties().setHeader(TraceConstant.TRACE_ID_HEADER, msg.getTraceId());
                        }
                        return message;
                    },
                    correlationData
            );
            // 由异步 broker confirm 回调确认投递结果，不把 send 返回当作确认。
        } catch (Exception e) {
            // 投递失败，先做延迟重试，指数退避，超过最大重试次数，置为Failed
            int currentRetry = msg.getRetryCount() == null ? 0 :  msg.getRetryCount();
            long delaySeconds = Math.min(BASE_BACKOFF_SECONDS * (1L << Math.min(currentRetry, 10)), MAX_BACKOFF_SECONDS);
            LocalDateTime nextRetryTime = delayedRetryTime(LocalDateTime.now(), delaySeconds);
            log.error("本地消息投递MQ失败，msgId={}, bizId={}, retryCount={}",
                    msg.getId(), msg.getBizId(), currentRetry + 1, e);
            try {
                localMessageTxService.markFailed(MAX_RETRY_COUNT, nextRetryTime, msg.getId());
            } catch (Exception stateEx) {
                // 订单已经提交；更新失败不得触发整单重试。原有待投递记录仍由 relay 扫描。
                log.error("[ALERT][LOCAL_MSG_MARK_FAILED_ERROR] 失败状态更新异常，交由定时扫描处理，msgId={}",
                        msg.getId(), stateEx);
            }
        }
    }

}
