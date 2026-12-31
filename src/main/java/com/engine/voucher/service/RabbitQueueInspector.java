package com.engine.voucher.service;

import cn.hutool.json.JSONArray;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.engine.voucher.config.RabbitMqConfig;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.amqp.RabbitProperties;
import org.springframework.stereotype.Component;

import java.math.BigInteger;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 全量追踪队列（4 分片下单队列 + 5 条重试/延迟/死信队列，共 9 条）严格 fail-closed 积压与 Unacked 检查器：
 * 1. 通过 AmqpAdmin.getQueueInfo() 获取 0ms 实时 ready 数；任一队列返回 null/负值/异常均标记 amqpVerified=false 并保守记非 0；
 * 2. 通过 RabbitMQ Management HTTP API (/api/queues/{vhost}) 获取全部追踪队列的真实 messages_ready 与 messages_unacknowledged；
 * 3. 严格 fail-closed：HTTP 非 200、JSON 畸形、缺失任一追踪队列、缺失或非法(null/bool/string/float/负数)计数字段、
 *    或显式 durable=false 均拒绝标记 managementVerified=true，绝不默认按 0 处理；
 * 4. 当 AMQP 或 Management 任一核验未通过时，调用方（Pending 恢复补偿、静默最终对账）必须拒绝做出“安全清零”结论。
 */
@Slf4j
@Component
public class RabbitQueueInspector {

    public static final List<String> ALL_SIX_QUEUES = List.of(
            RabbitMqConfig.ORDER_CREATE_QUEUE,
            RabbitMqConfig.ORDER_RETRY_5S_QUEUE,
            RabbitMqConfig.ORDER_RETRY_30S_QUEUE,
            RabbitMqConfig.ORDER_DLQ_QUEUE,
            RabbitMqConfig.ORDER_DELAY_QUEUE,
            RabbitMqConfig.ORDER_TIMEOUT_DLQ
    );

    public static final Set<String> ORDER_PIPELINE_QUEUES = Set.of(
            RabbitMqConfig.ORDER_CREATE_QUEUE,
            RabbitMqConfig.ORDER_RETRY_5S_QUEUE,
            RabbitMqConfig.ORDER_RETRY_30S_QUEUE,
            RabbitMqConfig.ORDER_DLQ_QUEUE
    );

    public record QueueCounts(int ready, int unacked) {
        public int total() {
            return ready + unacked;
        }
    }

    public record QueueAuditSnapshot(
            boolean managementVerified,
            boolean amqpVerified,
            int allSixReady,
            int allSixUnacked,
            int orderPipelineReady,
            int orderPipelineUnacked,
            Map<String, QueueCounts> perQueue,
            String errorReason
    ) {
        public int allSixTotal() {
            return allSixReady + allSixUnacked;
        }

        public int orderPipelineTotal() {
            return orderPipelineReady + orderPipelineUnacked;
        }
    }

    @FunctionalInterface
    interface ManagementQueuesFetcher {
        ManagementHttpResult fetch(URI uri, String basicAuth, long timeoutMs) throws Exception;
    }

    record ManagementHttpResult(int statusCode, String body) {}

    private final AmqpAdmin amqpAdmin;
    private final RabbitProperties rabbitProperties;
    private final HttpClient httpClient;
    private volatile ManagementQueuesFetcher managementFetcher;

    @Value("${seckill.reconcile.rabbitmq-management-port:15672}")
    private int managementPort;

    @Value("${seckill.reconcile.rabbitmq-management-timeout-ms:2000}")
    private long managementTimeoutMs;

    @Value("${seckill.mq.order-queue-shards:4}")
    private int orderQueueShards = 4;

    public List<String> allTrackedQueues() {
        List<String> list = new ArrayList<>(RabbitMqConfig.allOrderCreateQueueNames(orderQueueShards));
        list.add(RabbitMqConfig.ORDER_RETRY_5S_QUEUE);
        list.add(RabbitMqConfig.ORDER_RETRY_30S_QUEUE);
        list.add(RabbitMqConfig.ORDER_DLQ_QUEUE);
        list.add(RabbitMqConfig.ORDER_DELAY_QUEUE);
        list.add(RabbitMqConfig.ORDER_TIMEOUT_DLQ);
        return Collections.unmodifiableList(list);
    }

    private Set<String> orderPipelineQueueSet() {
        Set<String> set = new LinkedHashSet<>(RabbitMqConfig.allOrderCreateQueueNames(orderQueueShards));
        set.add(RabbitMqConfig.ORDER_RETRY_5S_QUEUE);
        set.add(RabbitMqConfig.ORDER_RETRY_30S_QUEUE);
        set.add(RabbitMqConfig.ORDER_DLQ_QUEUE);
        return set;
    }

    public RabbitQueueInspector(AmqpAdmin amqpAdmin, RabbitProperties rabbitProperties) {
        this.amqpAdmin = amqpAdmin;
        this.rabbitProperties = rabbitProperties;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(2))
                .build();
        this.managementFetcher = (uri, basicAuth, timeoutMs) -> {
            HttpRequest req = HttpRequest.newBuilder(uri)
                    .timeout(Duration.ofMillis(Math.max(500L, timeoutMs)))
                    .header("Authorization", "Basic " + basicAuth)
                    .GET()
                    .build();
            HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            return new ManagementHttpResult(resp.statusCode(), resp.body());
        };
    }

    private static Integer parseNonNegativeStrictInt(Object raw) {
        if (raw == null || raw instanceof Boolean) {
            return null;
        }
        if (raw instanceof Integer i) {
            return i >= 0 ? i : null;
        }
        if (raw instanceof Long l) {
            return (l >= 0L && l <= Integer.MAX_VALUE) ? l.intValue() : null;
        }
        if (raw instanceof Short s) {
            return s >= 0 ? s.intValue() : null;
        }
        if (raw instanceof Byte b) {
            return b >= 0 ? b.intValue() : null;
        }
        if (raw instanceof BigInteger bi) {
            return (bi.signum() >= 0 && bi.compareTo(BigInteger.valueOf(Integer.MAX_VALUE)) <= 0)
                    ? bi.intValue() : null;
        }
        // 严格拒绝 String、Double、Float、BigDecimal 等非整型字段
        return null;
    }

    /** 严格 fail-closed 检查全部追踪队列（默认 9 条）的 ready + unacked 状态。 */
    public QueueAuditSnapshot inspect() {
        List<String> trackedQueues = allTrackedQueues();
        Set<String> orderPipelineSet = orderPipelineQueueSet();
        Map<String, Integer> amqpReadyMap = new LinkedHashMap<>();
        boolean amqpOk = true;
        String err = null;
        for (String q : trackedQueues) {
            try {
                QueueInformation info = amqpAdmin.getQueueInfo(q);
                if (info == null) {
                    // Fail-closed：队列缺失或 passive declare 无信息绝不默认 0
                    amqpOk = false;
                    if (err == null) {
                        err = "amqp_queue_missing:" + q;
                    }
                    amqpReadyMap.put(q, 1);
                } else if (info.getMessageCount() < 0) {
                    amqpOk = false;
                    if (err == null) {
                        err = "amqp_count_invalid:" + q;
                    }
                    amqpReadyMap.put(q, 1);
                } else {
                    amqpReadyMap.put(q, info.getMessageCount());
                }
            } catch (Exception e) {
                amqpOk = false;
                if (err == null) {
                    err = "amqp_inspect_failed:" + q;
                }
                amqpReadyMap.put(q, 1);
            }
        }

        Map<String, QueueCounts> mgmtMap = new LinkedHashMap<>();
        boolean mgmtOk = false;
        try {
            String host = rabbitProperties.determineHost();
            String user = rabbitProperties.determineUsername();
            String pass = rabbitProperties.determinePassword();
            String vhost = rabbitProperties.determineVirtualHost();
            if (vhost == null || vhost.isEmpty()) {
                vhost = "/";
            }
            String encodedVhost = URLEncoder.encode(vhost, StandardCharsets.UTF_8);
            URI uri = URI.create("http://" + host + ":" + managementPort + "/api/queues/" + encodedVhost);
            String basicAuth = Base64.getEncoder().encodeToString((user + ":" + pass).getBytes(StandardCharsets.UTF_8));
            ManagementHttpResult resp = managementFetcher.fetch(uri, basicAuth, managementTimeoutMs);
            if (resp != null && resp.statusCode() == 200 && resp.body() != null) {
                JSONArray arr = JSONUtil.parseArray(resp.body());
                Set<String> trackedSet = new LinkedHashSet<>(trackedQueues);
                String mgmtParseErr = null;
                for (int i = 0; i < arr.size(); i++) {
                    JSONObject obj = arr.getJSONObject(i);
                    if (obj == null) {
                        continue;
                    }
                    String name = obj.getStr("name");
                    if (name == null || !trackedSet.contains(name)) {
                        continue;
                    }
                    if (obj.containsKey("durable") && !Boolean.TRUE.equals(obj.get("durable"))) {
                        if (mgmtParseErr == null) {
                            mgmtParseErr = "mgmt_queue_not_durable:" + name;
                        }
                        continue;
                    }
                    Integer ready = parseNonNegativeStrictInt(obj.get("messages_ready"));
                    Integer unacked = parseNonNegativeStrictInt(obj.get("messages_unacknowledged"));
                    if (ready == null || unacked == null) {
                        // Fail-closed：缺少或非非负整数计数字段（null/bool/string/float/负数）绝不默认 0
                        if (mgmtParseErr == null) {
                            mgmtParseErr = "mgmt_fields_missing:" + name;
                        }
                        continue;
                    }
                    int effectiveUnacked = unacked;
                    if (obj.containsKey("messages") && obj.get("messages") != null) {
                        Integer total = parseNonNegativeStrictInt(obj.get("messages"));
                        if (total == null) {
                            if (mgmtParseErr == null) {
                                mgmtParseErr = "mgmt_fields_invalid:" + name;
                            }
                            continue;
                        }
                        effectiveUnacked = Math.max(unacked, Math.max(0, total - ready));
                    }
                    mgmtMap.put(name, new QueueCounts(ready, effectiveUnacked));
                }
                if (mgmtParseErr != null) {
                    if (err == null) {
                        err = mgmtParseErr;
                    }
                } else {
                    String missingQueue = null;
                    for (String q : trackedQueues) {
                        if (!mgmtMap.containsKey(q)) {
                            missingQueue = q;
                            break;
                        }
                    }
                    if (missingQueue != null) {
                        // Fail-closed：HTTP 200 响应缺少任一被追踪队列，拒绝标记 managementVerified=true
                        if (err == null) {
                            err = "mgmt_queue_missing:" + missingQueue;
                        }
                    } else {
                        mgmtOk = true;
                    }
                }
            } else {
                int code = resp != null ? resp.statusCode() : -1;
                if (err == null) {
                    err = "mgmt_http_status_" + code;
                }
            }
        } catch (Exception e) {
            if (err == null) {
                err = "mgmt_http_error:" + e.getClass().getSimpleName();
            }
            log.debug("[MQ_INSPECT_MGMT_UNAVAILABLE] RabbitMQ Management API 不可达或响应异常，按保守策略标记 managementVerified=false", e);
        }

        Map<String, QueueCounts> merged = new LinkedHashMap<>();
        int allSixReady = 0;
        int allSixUnacked = 0;
        int orderReady = 0;
        int orderUnacked = 0;

        for (String q : trackedQueues) {
            int amqpR = amqpReadyMap.getOrDefault(q, 1);
            QueueCounts mc = mgmtMap.get(q);
            int ready = mc != null ? Math.max(amqpR, mc.ready()) : amqpR;
            // Fail-closed：Management 核验未通过且该队列缺失有效统计时，保守记 unacked=1，绝不按 0 处理
            int unacked = mc != null ? mc.unacked() : (mgmtOk ? 0 : 1);
            QueueCounts counts = new QueueCounts(ready, unacked);
            merged.put(q, counts);
            allSixReady += ready;
            allSixUnacked += unacked;
            if (orderPipelineSet.contains(q)) {
                orderReady += ready;
                orderUnacked += unacked;
            }
        }

        return new QueueAuditSnapshot(
                mgmtOk,
                amqpOk,
                allSixReady,
                allSixUnacked,
                orderReady,
                orderUnacked,
                Collections.unmodifiableMap(merged),
                err
        );
    }
}
