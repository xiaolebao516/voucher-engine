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
 * 全 6 队列精确积压与 Unacked 检查器：
 * 1. 通过 AmqpAdmin.getQueueInfo() 获取 0ms 实时 ready 数；
 * 2. 通过 RabbitMQ Management HTTP API (/api/queues/{vhost}) 获取全部 6 条队列的真实 messages_ready 与 messages_unacknowledged；
 * 3. 取 max(amqpReady, mgmtReady) + mgmtUnacked，彻底消除 AMQP passive queue.declare 漏看 unacked 及只查 3 队列的竞态缺口；
 * 4. 当 Management API 不可达时标记 managementVerified=false，由调用方按 fail-closed 策略保守跳过修改。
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

    private List<String> allTrackedQueues() {
        List<String> list = new ArrayList<>(RabbitMqConfig.allOrderCreateQueueNames(orderQueueShards));
        list.add(RabbitMqConfig.ORDER_RETRY_5S_QUEUE);
        list.add(RabbitMqConfig.ORDER_RETRY_30S_QUEUE);
        list.add(RabbitMqConfig.ORDER_DLQ_QUEUE);
        list.add(RabbitMqConfig.ORDER_DELAY_QUEUE);
        list.add(RabbitMqConfig.ORDER_TIMEOUT_DLQ);
        return list;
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

    /** 检查全部下单分片队列及 5 条重试/延迟/死信队列的 ready + unacked 状态（严格 fail-closed）。 */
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
                    // Fail-closed：目标队列缺失或未声明时绝不可视作 0 积压
                    amqpOk = false;
                    if (err == null) {
                        err = "amqp_queue_missing:" + q;
                    }
                    amqpReadyMap.put(q, 1);
                } else {
                    amqpReadyMap.put(q, Math.max(0, info.getMessageCount()));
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
                    Object rawReady = obj.get("messages_ready");
                    Object rawUnacked = obj.get("messages_unacknowledged");
                    if (!(rawReady instanceof Number readyNum) || !(rawUnacked instanceof Number unackedNum)) {
                        // Fail-closed：缺少真实数值计数字段（如统计未就绪或精简响应）绝不可默认 0
                        if (mgmtParseErr == null) {
                            mgmtParseErr = "mgmt_fields_missing:" + name;
                        }
                        continue;
                    }
                    int ready = Math.max(0, readyNum.intValue());
                    int unacked = Math.max(0, unackedNum.intValue());
                    Object rawTotal = obj.get("messages");
                    int total = rawTotal instanceof Number totalNum ? Math.max(0, totalNum.intValue()) : (ready + unacked);
                    int effectiveUnacked = Math.max(unacked, Math.max(0, total - ready));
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
                        // Fail-closed：HTTP 200 响应缺少任意被追踪队列，拒绝标记 managementVerified=true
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
            int amqpR = amqpReadyMap.getOrDefault(q, 0);
            QueueCounts mc = mgmtMap.get(q);
            int ready = mc != null ? Math.max(amqpR, mc.ready()) : amqpR;
            int unacked = mc != null ? mc.unacked() : 0;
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
