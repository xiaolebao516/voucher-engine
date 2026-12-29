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
 * RabbitQueueInspector 严格 fail-closed 单元测试：
 * 覆盖 AMQP getQueueInfo 返回 null、Management HTTP 200 缺失被追踪队列、
 * 以及 HTTP 200 缺失/非数值 messages_ready / messages_unacknowledged 字段四类缺项边界。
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

    private static RabbitQueueInspector newInspector(AmqpAdmin amqpAdmin, String mgmtJsonBody) {
        RabbitProperties props = new RabbitProperties();
        props.setHost("127.0.0.1");
        props.setUsername("guest");
        props.setPassword("guest");
        RabbitQueueInspector inspector = new RabbitQueueInspector(amqpAdmin, props);
        ReflectionTestUtils.setField(inspector, "managementPort", 15672);
        ReflectionTestUtils.setField(inspector, "managementTimeoutMs", 2000L);
        ReflectionTestUtils.setField(inspector, "orderQueueShards", 4);
        RabbitQueueInspector.ManagementQueuesFetcher stub = (uri, auth, timeout) ->
                new RabbitQueueInspector.ManagementHttpResult(200, mgmtJsonBody);
        ReflectionTestUtils.setField(inspector, "managementFetcher", stub);
        return inspector;
    }

    private static String fullZeroJsonExcluding(String excludedQueue) {
        return "[" + allNineQueues().stream()
                .filter(q -> !q.equals(excludedQueue))
                .map(q -> "{\"name\":\"" + q + "\",\"messages_ready\":0,\"messages_unacknowledged\":0,\"messages\":0}")
                .collect(Collectors.joining(",")) + "]";
    }

    @Test
    @DisplayName("1. AMQP getQueueInfo 返回 null 时必须标记 amqpVerified=false 并保守计入非 0 积压")
    void amqpNullQueueInfoMustFailClosed() {
        AmqpAdmin amqp = Mockito.mock(AmqpAdmin.class);
        for (String q : allNineQueues()) {
            if (q.equals("order.create.queue.2")) {
                Mockito.when(amqp.getQueueInfo(q)).thenReturn(null);
            } else {
                Mockito.when(amqp.getQueueInfo(q)).thenReturn(new QueueInformation(q, 0, 1));
            }
        }
        RabbitQueueInspector inspector = newInspector(amqp, fullZeroJsonExcluding(null));
        RabbitQueueInspector.QueueAuditSnapshot snap = inspector.inspect();

        Assertions.assertFalse(snap.amqpVerified(), "AMQP getQueueInfo=null 必须 fail-closed");
        Assertions.assertTrue(snap.managementVerified(), "Mgmt 完整时 mgmtVerified 独立反映真实状态");
        Assertions.assertEquals("amqp_queue_missing:order.create.queue.2", snap.errorReason());
        Assertions.assertTrue(snap.orderPipelineTotal() >= 1, "缺失分片队列必须保守记非 0");
        Assertions.assertTrue(snap.allSixTotal() >= 1);
    }

    @Test
    @DisplayName("2. Management HTTP 200 响应缺少任意被追踪队列时必须标记 managementVerified=false")
    void managementHttp200MissingTrackedQueueMustFailClosed() {
        AmqpAdmin amqp = Mockito.mock(AmqpAdmin.class);
        for (String q : allNineQueues()) {
            Mockito.when(amqp.getQueueInfo(q)).thenReturn(new QueueInformation(q, 0, 1));
        }
        RabbitQueueInspector inspector = newInspector(amqp, fullZeroJsonExcluding("order.create.queue.3"));
        RabbitQueueInspector.QueueAuditSnapshot snap = inspector.inspect();

        Assertions.assertTrue(snap.amqpVerified());
        Assertions.assertFalse(snap.managementVerified(), "HTTP 200 缺少被追踪队列绝不可返回 managementVerified=true");
        Assertions.assertEquals("mgmt_queue_missing:order.create.queue.3", snap.errorReason());
    }

    @Test
    @DisplayName("3. Management HTTP 200 缺少 messages_unacknowledged 或 messages_ready 数值字段时必须 fail-closed")
    void managementHttp200MissingCounterFieldMustFailClosed() {
        AmqpAdmin amqp = Mockito.mock(AmqpAdmin.class);
        for (String q : allNineQueues()) {
            Mockito.when(amqp.getQueueInfo(q)).thenReturn(new QueueInformation(q, 0, 1));
        }

        // Case A: 缺少 messages_unacknowledged 字段
        String missingUnackedJson = "[" + allNineQueues().stream()
                .map(q -> q.equals("order.create.queue.1")
                        ? "{\"name\":\"" + q + "\",\"messages_ready\":0}"
                        : "{\"name\":\"" + q + "\",\"messages_ready\":0,\"messages_unacknowledged\":0,\"messages\":0}")
                .collect(Collectors.joining(",")) + "]";
        RabbitQueueInspector.QueueAuditSnapshot snapA = newInspector(amqp, missingUnackedJson).inspect();
        Assertions.assertTrue(snapA.amqpVerified());
        Assertions.assertFalse(snapA.managementVerified(), "缺少 messages_unacknowledged 字段不得默认 0");
        Assertions.assertEquals("mgmt_fields_missing:order.create.queue.1", snapA.errorReason());

        // Case B: messages_ready 为 null / 非数值
        String nullReadyJson = "[" + allNineQueues().stream()
                .map(q -> q.equals("order.delay.queue")
                        ? "{\"name\":\"" + q + "\",\"messages_ready\":null,\"messages_unacknowledged\":0}"
                        : "{\"name\":\"" + q + "\",\"messages_ready\":0,\"messages_unacknowledged\":0,\"messages\":0}")
                .collect(Collectors.joining(",")) + "]";
        RabbitQueueInspector.QueueAuditSnapshot snapB = newInspector(amqp, nullReadyJson).inspect();
        Assertions.assertTrue(snapB.amqpVerified());
        Assertions.assertFalse(snapB.managementVerified(), "messages_ready=null 必须 fail-closed");
        Assertions.assertEquals("mgmt_fields_missing:order.delay.queue", snapB.errorReason());
    }

    @Test
    @DisplayName("4. 全 9 条队列 AMQP 与 Management 数值字段齐备且均为 0 时正常通过")
    void completeZeroSnapshotVerifiesCleanly() {
        AmqpAdmin amqp = Mockito.mock(AmqpAdmin.class);
        for (String q : allNineQueues()) {
            Mockito.when(amqp.getQueueInfo(q)).thenReturn(new QueueInformation(q, 0, 1));
        }
        RabbitQueueInspector.QueueAuditSnapshot snap = newInspector(amqp, fullZeroJsonExcluding(null)).inspect();
        Assertions.assertTrue(snap.amqpVerified());
        Assertions.assertTrue(snap.managementVerified());
        Assertions.assertNull(snap.errorReason());
        Assertions.assertEquals(0, snap.allSixTotal());
        Assertions.assertEquals(0, snap.orderPipelineTotal());
        Assertions.assertEquals(9, snap.perQueue().size());
    }
}
