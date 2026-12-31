package com.engine.voucher.service;

import com.engine.voucher.config.RabbitMqConfig;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.boot.autoconfigure.amqp.RabbitProperties;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * P2 单元测试：RabbitQueueInspector 严格 fail-closed 覆盖全部 9 条追踪队列
 * （4 分片下单队列 + retry.5s + retry.30s + dlq + delay + timeout.dlq）。
 */
class RabbitQueueInspectorFailClosedTest {

    private static List<String> allNineQueues() {
        List<String> queues = new ArrayList<>(RabbitMqConfig.allOrderCreateQueueNames(4));
        queues.add(RabbitMqConfig.ORDER_RETRY_5S_QUEUE);
        queues.add(RabbitMqConfig.ORDER_RETRY_30S_QUEUE);
        queues.add(RabbitMqConfig.ORDER_DLQ_QUEUE);
        queues.add(RabbitMqConfig.ORDER_DELAY_QUEUE);
        queues.add(RabbitMqConfig.ORDER_TIMEOUT_DLQ);
        return queues;
    }

    private static AmqpAdmin healthyAmqpAllNineZero() {
        AmqpAdmin amqp = Mockito.mock(AmqpAdmin.class);
        for (String q : allNineQueues()) {
            Mockito.when(amqp.getQueueInfo(q)).thenReturn(new QueueInformation(q, 0, 1));
        }
        return amqp;
    }

    private static RabbitQueueInspector newInspector(AmqpAdmin amqpAdmin, int httpStatus, String mgmtJsonBody) {
        RabbitProperties props = new RabbitProperties();
        props.setHost("127.0.0.1");
        props.setUsername("guest");
        props.setPassword("guest");
        RabbitQueueInspector inspector = new RabbitQueueInspector(amqpAdmin, props);
        ReflectionTestUtils.setField(inspector, "managementPort", 15672);
        ReflectionTestUtils.setField(inspector, "managementTimeoutMs", 2000L);
        ReflectionTestUtils.setField(inspector, "orderQueueShards", 4);
        RabbitQueueInspector.ManagementQueuesFetcher stub = (uri, auth, timeout) ->
                new RabbitQueueInspector.ManagementHttpResult(httpStatus, mgmtJsonBody);
        ReflectionTestUtils.setField(inspector, "managementFetcher", stub);
        return inspector;
    }

    private static String fullZeroJsonExcluding(String excludedQueue) {
        return "[" + allNineQueues().stream()
                .filter(q -> !q.equals(excludedQueue))
                .map(q -> "{\"name\":\"" + q + "\",\"durable\":true,\"messages_ready\":0,\"messages_unacknowledged\":0,\"messages\":0}")
                .collect(Collectors.joining(",")) + "]";
    }

    @Test
    @DisplayName("1. 正向：全 9 条队列 AMQP 与 Management 数值字段完整、durable=true 且均为 0 时通过")
    void completeNineQueueZeroSnapshotPasses() {
        RabbitQueueInspector inspector = newInspector(healthyAmqpAllNineZero(), 200, fullZeroJsonExcluding(null));
        RabbitQueueInspector.QueueAuditSnapshot snap = inspector.inspect();

        Assertions.assertTrue(snap.amqpVerified());
        Assertions.assertTrue(snap.managementVerified());
        Assertions.assertNull(snap.errorReason());
        Assertions.assertEquals(9, snap.perQueue().size());
        Assertions.assertEquals(0, snap.allSixTotal());
        Assertions.assertEquals(0, snap.orderPipelineTotal());
    }

    @Test
    @DisplayName("2. 负向：任一分片或辅助队列 AMQP getQueueInfo()==null 必须 fail-closed")
    void amqpNullOnAnyOfNineQueuesFailsClosed() {
        for (String missingQ : allNineQueues()) {
            AmqpAdmin amqp = healthyAmqpAllNineZero();
            Mockito.when(amqp.getQueueInfo(missingQ)).thenReturn(null);
            RabbitQueueInspector.QueueAuditSnapshot snap =
                    newInspector(amqp, 200, fullZeroJsonExcluding(null)).inspect();

            Assertions.assertFalse(snap.amqpVerified(), "AMQP null 必须 fail-closed: " + missingQ);
            Assertions.assertEquals("amqp_queue_missing:" + missingQ, snap.errorReason());
            Assertions.assertTrue(snap.allSixTotal() >= 1, "缺失队列不得保守记 0: " + missingQ);
        }
    }

    @Test
    @DisplayName("3. 负向：Management HTTP 200 缺少全部 9 条队列中的任意一条均必须 fail-closed")
    void managementHttp200MissingAnyOfNineQueuesFailsClosed() {
        for (String missingQ : allNineQueues()) {
            RabbitQueueInspector.QueueAuditSnapshot snap =
                    newInspector(healthyAmqpAllNineZero(), 200, fullZeroJsonExcluding(missingQ)).inspect();

            Assertions.assertTrue(snap.amqpVerified());
            Assertions.assertFalse(snap.managementVerified(), "HTTP 200 缺队列必须 fail-closed: " + missingQ);
            Assertions.assertEquals("mgmt_queue_missing:" + missingQ, snap.errorReason());
            Assertions.assertTrue(snap.allSixTotal() >= 1, "缺队列保守计数必须 >= 1: " + missingQ);
        }
    }

    @Test
    @DisplayName("4. 负向：Management HTTP 200 缺少或非法 messages_ready / messages_unacknowledged / messages / durable=false 必须 fail-closed")
    void managementHttp200MissingOrInvalidFieldsFailClosed() {
        String[] badSnippets = {
                "{\"name\":\"order.create.queue.1\",\"durable\":true,\"messages_ready\":0}",
                "{\"name\":\"order.create.queue.1\",\"durable\":true,\"messages_unacknowledged\":0}",
                "{\"name\":\"order.create.queue.1\",\"durable\":true,\"messages_ready\":null,\"messages_unacknowledged\":0}",
                "{\"name\":\"order.create.queue.1\",\"durable\":true,\"messages_ready\":false,\"messages_unacknowledged\":0}",
                "{\"name\":\"order.create.queue.1\",\"durable\":true,\"messages_ready\":\"0\",\"messages_unacknowledged\":0}",
                "{\"name\":\"order.create.queue.1\",\"durable\":true,\"messages_ready\":0.5,\"messages_unacknowledged\":0}",
                "{\"name\":\"order.create.queue.1\",\"durable\":true,\"messages_ready\":-1,\"messages_unacknowledged\":0}",
                "{\"name\":\"order.create.queue.1\",\"durable\":true,\"messages_ready\":0,\"messages_unacknowledged\":-1}",
                "{\"name\":\"order.create.queue.1\",\"durable\":true,\"messages_ready\":0,\"messages_unacknowledged\":0,\"messages\":-1}",
                "{\"name\":\"order.create.queue.1\",\"durable\":false,\"messages_ready\":0,\"messages_unacknowledged\":0}"
        };

        for (String badEntry : badSnippets) {
            String body = "[" + allNineQueues().stream()
                    .map(q -> q.equals("order.create.queue.1")
                            ? badEntry
                            : "{\"name\":\"" + q + "\",\"durable\":true,\"messages_ready\":0,\"messages_unacknowledged\":0,\"messages\":0}")
                    .collect(Collectors.joining(",")) + "]";
            RabbitQueueInspector.QueueAuditSnapshot snap =
                    newInspector(healthyAmqpAllNineZero(), 200, body).inspect();
            Assertions.assertFalse(snap.managementVerified(), "非法字段必须 fail-closed: " + badEntry);
            Assertions.assertNotNull(snap.errorReason());
            Assertions.assertTrue(snap.allSixTotal() >= 1, "非法字段保守计数必须 >= 1: " + badEntry);
        }
    }

    @Test
    @DisplayName("5. 负向：Management 非 200 状态码、畸形 JSON 或 AMQP 异常均必须 fail-closed")
    void httpErrorMalformedJsonAndAmqpExceptionFailClosed() {
        RabbitQueueInspector.QueueAuditSnapshot snap503 =
                newInspector(healthyAmqpAllNineZero(), 503, "unavailable").inspect();
        Assertions.assertFalse(snap503.managementVerified());
        Assertions.assertEquals("mgmt_http_status_503", snap503.errorReason());
        Assertions.assertTrue(snap503.allSixTotal() >= 9);

        RabbitQueueInspector.QueueAuditSnapshot snapBadJson =
                newInspector(healthyAmqpAllNineZero(), 200, "{not-an-array}").inspect();
        Assertions.assertFalse(snapBadJson.managementVerified());
        Assertions.assertTrue(snapBadJson.errorReason().startsWith("mgmt_http_error:"));

        AmqpAdmin throwingAmqp = healthyAmqpAllNineZero();
        Mockito.when(throwingAmqp.getQueueInfo("order.retry.30s.queue")).thenThrow(new RuntimeException("broker down"));
        RabbitQueueInspector.QueueAuditSnapshot snapAmqpErr =
                newInspector(throwingAmqp, 200, fullZeroJsonExcluding(null)).inspect();
        Assertions.assertFalse(snapAmqpErr.amqpVerified());
        Assertions.assertEquals("amqp_inspect_failed:order.retry.30s.queue", snapAmqpErr.errorReason());
        Assertions.assertTrue(snapAmqpErr.orderPipelineTotal() >= 1);
    }
}
