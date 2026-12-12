package com.engine.voucher.mq;

import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.engine.voucher.config.LuaScripts;
import com.engine.voucher.config.RabbitMqConfig;
import com.engine.voucher.config.VoucherMetrics;
import com.engine.voucher.constant.TraceConstant;
import com.engine.voucher.entity.VoucherOrder;
import com.engine.voucher.mapper.StockBucketMapper;
import com.engine.voucher.mapper.VoucherOrderMapper;
import com.engine.voucher.service.StockBucketService;
import com.rabbitmq.client.Channel;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.engine.voucher.config.RabbitMqConfig.ORDER_DLQ_ROUTING_KEY;
import static com.engine.voucher.config.RabbitMqConfig.ORDER_DLX_EXCHANGE;
import static com.engine.voucher.config.RabbitMqConfig.ORDER_RETRY_30S_ROUTING_KEY;
import static com.engine.voucher.config.RabbitMqConfig.ORDER_RETRY_5S_ROUTING_KEY;
import static com.engine.voucher.config.RabbitMqConfig.ORDER_RETRY_EXCHANGE;

/**
 * P0 批量异步下单消费者：
 * 1. 微批聚合（batch-size=250, receive-timeout=10ms），单事务合批落库并按桶聚合扣减，
 *    消除 99%+ InnoDB 刷盘与热点行锁放大；
 * 2. 移除 tb_mq_consume_log 与 tb_local_message(ORDER_TIMEOUT) 写入，
 *    分别由 tb_voucher_order 主键/唯一键与 OrderTimeoutScanTask 覆盖索引扫表兜底；
 * 3. 首选桶不足时在单事务内按 bucket_id ASC 锁正库存桶一次性换桶，消除整笔回滚风暴；
 * 4. 事务提交后再统一执行 Redis 重复下单补偿与单次 multiple=true ACK。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderCreateConsumer {

    private static final String RETRY_COUNT_HEADER = "x-retry-count";
    private static final String SECKILL_STOCK_PREFIX = "seckill:stock:";
    private static final String SECKILL_COMP_PREFIX = "seckill:comp:";
    private static final int MAX_DIAG_CAUSES = 5;
    private static final int MAX_DIAG_FRAMES = 8;
    private static final AtomicBoolean FULL_FALLBACK_DIAG_LOGGED = new AtomicBoolean(false);
    private static final DefaultRedisScript<Long> COMPENSATE_STOCK_SCRIPT =
            LuaScripts.loadLong("lua/seckill_compensate_stock.lua");

    private final VoucherOrderMapper voucherOrderMapper;
    private final RabbitTemplate rabbitTemplate;
    private final StockBucketService stockBucketService;
    private final StringRedisTemplate stringRedisTemplate;
    private final TransactionTemplate transactionTemplate;
    private final VoucherMetrics voucherMetrics;

    private record ParsedOrder(
            Long orderId,
            Long userId,
            Long voucherId,
            String rawJson,
            String traceId,
            int retryCount
    ) {}

    private record BatchOutcome(int committedCount, List<ParsedOrder> duplicateOrders) {}

    private static final class BatchDiagContext {
        String phase = "bucket_count";
        int bucketCount = -1;
    }

    private static final class BatchConflictException extends RuntimeException {}

    private static final class PartialStockException extends RuntimeException {}

    @RabbitListener(
            queues = RabbitMqConfig.ORDER_CREATE_QUEUE,
            containerFactory = "batchRabbitListenerContainerFactory",
            concurrency = "${seckill.order-consumer.concurrency:4}"
    )
    public void handleOrderCreateBatch(List<Message> messages, Channel channel) throws IOException {
        if (messages == null || messages.isEmpty()) {
            return;
        }
        long lastDeliveryTag = messages.get(messages.size() - 1).getMessageProperties().getDeliveryTag();

        // 1. 解析批次、隔离毒消息，并在内存内做批内去重
        Map<Long, List<ParsedOrder>> groupedByVoucher = new LinkedHashMap<>();
        Set<Long> seenOrderIds = new HashSet<>(messages.size() * 2);
        Map<String, Boolean> seenUserVoucher = new HashMap<>(messages.size() * 2);
        List<ParsedOrder> inBatchDuplicateOrders = new ArrayList<>();

        for (Message message : messages) {
            String traceId = extractTraceId(message);
            String msgJson = new String(message.getBody(), StandardCharsets.UTF_8);
            int retryCount = getRetryCount(message);
            try {
                JSONObject json = JSONUtil.parseObj(msgJson);
                Long orderId = json.getLong("orderId");
                Long userId = json.getLong("userId");
                Long voucherId = json.getLong("voucherId");
                if (orderId == null || userId == null || voucherId == null) {
                    throw new IllegalArgumentException("消息缺少必要业务字段");
                }
                if (!seenOrderIds.add(orderId)) {
                    log.warn("批内检测到重复消息 orderId={}，直接幂等跳过", orderId);
                    continue;
                }
                ParsedOrder parsed = new ParsedOrder(orderId, userId, voucherId, msgJson, traceId, retryCount);
                String uvKey = userId + ":" + voucherId;
                if (seenUserVoucher.putIfAbsent(uvKey, Boolean.TRUE) != null) {
                    inBatchDuplicateOrders.add(parsed);
                    continue;
                }
                groupedByVoucher.computeIfAbsent(voucherId, k -> new ArrayList<>()).add(parsed);
            } catch (Exception parseEx) {
                log.error("非法下单消息，直接转入死信队列，msgJson={}", msgJson, parseEx);
                sendMessageWithHeaders(ORDER_DLX_EXCHANGE, ORDER_DLQ_ROUTING_KEY, msgJson, traceId, 0);
            }
        }

        int totalCommitted = 0;
        List<ParsedOrder> allDuplicateOrders = new ArrayList<>(inBatchDuplicateOrders);

        // 2. 按 voucherId 逐组批量落库
        for (Map.Entry<Long, List<ParsedOrder>> entry : groupedByVoucher.entrySet()) {
            Long voucherId = entry.getKey();
            List<ParsedOrder> group = entry.getValue();
            BatchDiagContext diag = new BatchDiagContext();
            try {
                BatchOutcome outcome = processVoucherGroup(voucherId, group, diag);
                totalCommitted += outcome.committedCount();
                allDuplicateOrders.addAll(outcome.duplicateOrders());
            } catch (Exception batchEx) {
                logBatchFallbackDiag(voucherId, group.size(), diag, batchEx);
                for (ParsedOrder item : group) {
                    SingleOutcome single = processSingleFallback(item);
                    if (single == SingleOutcome.COMMITTED) {
                        totalCommitted++;
                    } else if (single == SingleOutcome.DUPLICATE_ORDER) {
                        allDuplicateOrders.add(item);
                    }
                }
            }
        }

        // 3. 事务全部提交后，再补偿 Redis 重复下单库存并上报遥测
        for (ParsedOrder dup : allDuplicateOrders) {
            compensateDuplicateOrder(dup);
        }
        if (totalCommitted > 0) {
            voucherMetrics.recordCommitted(totalCommitted);
        }

        // 4. 单次批量 ACK（multiple=true）
        channel.basicAck(lastDeliveryTag, true);
    }

    private BatchOutcome processVoucherGroup(Long voucherId, List<ParsedOrder> group, BatchDiagContext diag) {
        int bucketCount = stockBucketService.getBucketCount(voucherId);
        diag.bucketCount = bucketCount;
        // Fast path：无冲突、首选桶充足（99%+ 正常流量路径）
        try {
            diag.phase = "fast";
            return executeFastBatchTx(voucherId, bucketCount, group);
        } catch (BatchConflictException conflict) {
            // 批次内包含重复消息或重复下单：先区分 preExistingIds，再精确扣库存
            diag.phase = "conflict";
            return executeConflictAwareBatchTx(voucherId, bucketCount, group, diag);
        } catch (StockBucketService.StockExhaustedException exhausted) {
            if (bucketCount == 0) {
                throw exhausted;
            }
            // 分桶模式首选桶不足：单事务锁正库存桶一次性重分配（消除逐单回滚风暴）
            diag.phase = "fallback";
            return executeBucketFallbackBatchTx(voucherId, bucketCount, group);
        }
    }

    private BatchOutcome executeFastBatchTx(Long voucherId, int bucketCount, List<ParsedOrder> group) {
        LocalDateTime now = LocalDateTime.now();
        return transactionTemplate.execute(status -> {
            List<VoucherOrder> orders = new ArrayList<>(group.size());
            Map<Integer, Integer> bucketDeltas = new HashMap<>();
            for (ParsedOrder item : group) {
                Integer bucketId = bucketCount == 0 ? null : Math.floorMod(item.userId(), bucketCount);
                orders.add(buildOrder(item, bucketId, now));
                bucketDeltas.merge(bucketId, 1, Integer::sum);
            }
            int inserted = voucherOrderMapper.insertIgnoreBatch(orders);
            if (inserted < orders.size()) {
                throw new BatchConflictException();
            }
            stockBucketService.deductByDeltas(voucherId, bucketDeltas);
            return new BatchOutcome(inserted, List.of());
        });
    }

    private BatchOutcome executeConflictAwareBatchTx(Long voucherId, int bucketCount, List<ParsedOrder> group, BatchDiagContext diag) {
        LocalDateTime now = LocalDateTime.now();
        try {
            return transactionTemplate.execute(status -> {
                List<Long> allIds = group.stream().map(ParsedOrder::orderId).toList();
                Set<Long> preExistingIds = new HashSet<>(voucherOrderMapper.selectExistingIds(allIds));

                List<ParsedOrder> candidates = new ArrayList<>(group.size());
                for (ParsedOrder item : group) {
                    if (preExistingIds.contains(item.orderId())) {
                        log.warn("检测到重复消费消息，直接幂等跳过，orderId={}", item.orderId());
                    } else {
                        candidates.add(item);
                    }
                }
                if (candidates.isEmpty()) {
                    return new BatchOutcome(0, List.of());
                }

                List<VoucherOrder> orders = new ArrayList<>(candidates.size());
                for (ParsedOrder item : candidates) {
                    Integer bucketId = bucketCount == 0 ? null : Math.floorMod(item.userId(), bucketCount);
                    orders.add(buildOrder(item, bucketId, now));
                }
                voucherOrderMapper.insertIgnoreBatch(orders);

                List<Long> candidateIds = candidates.stream().map(ParsedOrder::orderId).toList();
                Set<Long> insertedIds = new HashSet<>(voucherOrderMapper.selectExistingIds(candidateIds));

                Map<Integer, Integer> bucketDeltas = new HashMap<>();
                List<ParsedOrder> duplicateOrders = new ArrayList<>();
                for (int i = 0; i < candidates.size(); i++) {
                    ParsedOrder item = candidates.get(i);
                    if (insertedIds.contains(item.orderId())) {
                        bucketDeltas.merge(orders.get(i).getStockBucketId(), 1, Integer::sum);
                    } else {
                        duplicateOrders.add(item);
                    }
                }
                if (!bucketDeltas.isEmpty()) {
                    stockBucketService.deductByDeltas(voucherId, bucketDeltas);
                }
                return new BatchOutcome(insertedIds.size(), duplicateOrders);
            });
        } catch (StockBucketService.StockExhaustedException exhausted) {
            if (bucketCount == 0) {
                throw exhausted;
            }
            diag.phase = "conflict_fallback";
            return executeBucketFallbackBatchTx(voucherId, bucketCount, group);
        }
    }

    /**
     * 分桶回退批处理：按 bucket_id ASC 锁正库存桶，一次性为整批订单分配可用桶并扣减。
     * 若总剩余库存不足整批（售罄尾声），抛 PartialStockException 回退到逐单精确售罄。
     */
    private BatchOutcome executeBucketFallbackBatchTx(Long voucherId, int bucketCount, List<ParsedOrder> group) {
        LocalDateTime now = LocalDateTime.now();
        return transactionTemplate.execute(status -> {
            List<StockBucketMapper.BucketStock> positiveBuckets = stockBucketService.lockPositiveBuckets(voucherId);
            TreeMap<Integer, Integer> remainingByBucket = new TreeMap<>();
            int totalAvailable = 0;
            for (StockBucketMapper.BucketStock bs : positiveBuckets) {
                if (bs.getStock() != null && bs.getStock() > 0) {
                    remainingByBucket.put(bs.getBucketId(), bs.getStock());
                    totalAvailable += bs.getStock();
                }
            }
            if (totalAvailable == 0) {
                throw new StockBucketService.StockExhaustedException();
            }

            List<Long> allIds = group.stream().map(ParsedOrder::orderId).toList();
            Set<Long> preExistingIds = new HashSet<>(voucherOrderMapper.selectExistingIds(allIds));
            List<ParsedOrder> candidates = new ArrayList<>(group.size());
            for (ParsedOrder item : group) {
                if (!preExistingIds.contains(item.orderId())) {
                    candidates.add(item);
                }
            }
            if (candidates.isEmpty()) {
                return new BatchOutcome(0, List.of());
            }
            if (totalAvailable < candidates.size()) {
                throw new PartialStockException();
            }

            // 为每个候选订单分配桶（优先首选桶，否则取第一个正库存桶）
            List<VoucherOrder> orders = new ArrayList<>(candidates.size());
            for (ParsedOrder item : candidates) {
                int preferred = Math.floorMod(item.userId(), bucketCount);
                Integer assigned = allocateBucket(remainingByBucket, preferred);
                if (assigned == null) {
                    throw new PartialStockException();
                }
                orders.add(buildOrder(item, assigned, now));
            }

            int inserted = voucherOrderMapper.insertIgnoreBatch(orders);
            Map<Integer, Integer> actualDeltas = new TreeMap<>();
            List<ParsedOrder> duplicateOrders = new ArrayList<>();
            if (inserted == orders.size()) {
                for (VoucherOrder order : orders) {
                    actualDeltas.merge(order.getStockBucketId(), 1, Integer::sum);
                }
            } else {
                List<Long> candidateIds = candidates.stream().map(ParsedOrder::orderId).toList();
                Set<Long> insertedIds = new HashSet<>(voucherOrderMapper.selectExistingIds(candidateIds));
                for (int i = 0; i < candidates.size(); i++) {
                    ParsedOrder item = candidates.get(i);
                    if (insertedIds.contains(item.orderId())) {
                        actualDeltas.merge(orders.get(i).getStockBucketId(), 1, Integer::sum);
                    } else {
                        duplicateOrders.add(item);
                    }
                }
            }

            if (!actualDeltas.isEmpty()) {
                stockBucketService.deductByDeltas(voucherId, actualDeltas);
            }
            return new BatchOutcome(orders.size() - duplicateOrders.size(), duplicateOrders);
        });
    }

    private Integer allocateBucket(TreeMap<Integer, Integer> remainingByBucket, int preferred) {
        Integer prefRem = remainingByBucket.get(preferred);
        if (prefRem != null && prefRem > 0) {
            if (prefRem == 1) {
                remainingByBucket.remove(preferred);
            } else {
                remainingByBucket.put(preferred, prefRem - 1);
            }
            return preferred;
        }
        Map.Entry<Integer, Integer> first = remainingByBucket.firstEntry();
        if (first == null) {
            return null;
        }
        int bucketId = first.getKey();
        int rem = first.getValue();
        if (rem <= 1) {
            remainingByBucket.remove(bucketId);
        } else {
            remainingByBucket.put(bucketId, rem - 1);
        }
        return bucketId;
    }

    private enum SingleOutcome {
        COMMITTED,
        DUPLICATE_MSG,
        DUPLICATE_ORDER,
        RETRIED_OR_DLQ
    }

    private SingleOutcome processSingleFallback(ParsedOrder item) {
        MDC.put(TraceConstant.TRACE_ID_KEY, item.traceId());
        try {
            SingleOutcome outcome = stockBucketService.execute(item.voucherId(), item.userId(), (bucketId, status) -> {
                if (voucherOrderMapper.selectById(item.orderId()) != null) {
                    return SingleOutcome.DUPLICATE_MSG;
                }
                VoucherOrder order = buildOrder(item, bucketId, LocalDateTime.now());
                try {
                    voucherOrderMapper.insert(order);
                } catch (DuplicateKeyException e) {
                    status.setRollbackOnly();
                    String msg = e.getMostSpecificCause() != null ? e.getMostSpecificCause().getMessage() : "";
                    if (msg != null && msg.contains("uk_user_voucher")) {
                        return SingleOutcome.DUPLICATE_ORDER;
                    }
                    return SingleOutcome.DUPLICATE_MSG;
                }
                stockBucketService.deduct(item.voucherId(), bucketId);
                return SingleOutcome.COMMITTED;
            });
            return outcome;
        } catch (Exception bizEx) {
            if (item.retryCount() == 0) {
                log.warn("异步下单异常，进入5秒延迟重试队列，orderId={}", item.orderId(), bizEx);
                sendMessageWithHeaders(ORDER_RETRY_EXCHANGE, ORDER_RETRY_5S_ROUTING_KEY, item.rawJson(), item.traceId(), 1);
            } else if (item.retryCount() == 1) {
                log.warn("异步下单再次异常，进入30秒延迟重试队列，orderId={}", item.orderId(), bizEx);
                sendMessageWithHeaders(ORDER_RETRY_EXCHANGE, ORDER_RETRY_30S_ROUTING_KEY, item.rawJson(), item.traceId(), 2);
            } else {
                log.error("异步下单达到最大重试次数，转入死信队列，orderId={}", item.orderId(), bizEx);
                sendMessageWithHeaders(ORDER_DLX_EXCHANGE, ORDER_DLQ_ROUTING_KEY, item.rawJson(), item.traceId(), item.retryCount());
            }
            return SingleOutcome.RETRIED_OR_DLQ;
        } finally {
            MDC.remove(TraceConstant.TRACE_ID_KEY);
        }
    }

    private void compensateDuplicateOrder(ParsedOrder dup) {
        try {
            Long compResult = stringRedisTemplate.execute(
                    COMPENSATE_STOCK_SCRIPT,
                    Arrays.asList(SECKILL_STOCK_PREFIX + dup.voucherId(), SECKILL_COMP_PREFIX + dup.orderId()),
                    "604800"
            );
            if (Long.valueOf(0L).equals(compResult)) {
                log.warn("用户重复下单，已回滚DB并原子补偿Redis库存，orderId={}, userId={}, voucherId={}",
                        dup.orderId(), dup.userId(), dup.voucherId());
            } else if (Long.valueOf(1L).equals(compResult)) {
                log.warn("用户重复下单，该订单已补偿过Redis库存，幂等跳过，orderId={}", dup.orderId());
            } else if (Long.valueOf(2L).equals(compResult)) {
                log.warn("用户重复下单，但券库存Key已不存在(可能已下架)，跳过补偿，orderId={}, voucherId={}",
                        dup.orderId(), dup.voucherId());
            } else {
                log.error("[ALERT][REDIS_COMP_EMPTY] Redis库存补偿脚本返回为空，orderId={}", dup.orderId());
            }
        } catch (Exception e) {
            log.error("[ALERT][REDIS_COMP_ERROR] 重复下单补偿Redis库存异常，需对账修复，orderId={}, voucherId={}",
                    dup.orderId(), dup.voucherId(), e);
        }
    }

    private static void logBatchFallbackDiag(Long voucherId, int groupSize, BatchDiagContext diag, Exception batchEx) {
        try {
            String exClass = batchEx.getClass().getName();
            if (FULL_FALLBACK_DIAG_LOGGED.compareAndSet(false, true)) {
                log.warn("批量落库回退至逐单处理，voucherId={}, size={}, bucketCount={}, phase={}, exClass={}, causeChain={}, frames={}, rootFrames={}",
                        voucherId, groupSize, diag.bucketCount, diag.phase,
                        exClass,
                        formatCauseClasses(batchEx),
                        formatStackFrames(batchEx),
                        formatRootCauseFrames(batchEx));
            } else {
                log.warn("批量落库回退至逐单处理，voucherId={}, size={}, bucketCount={}, phase={}, exClass={}",
                        voucherId, groupSize, diag.bucketCount, diag.phase, exClass);
            }
        } catch (Throwable ignored) {
            // 诊断日志异常与业务回退隔离，确保逐单兜底继续执行
        }
    }

    private static String formatCauseClasses(Throwable ex) {
        StringJoiner joiner = new StringJoiner(" -> ");
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable cur = ex;
        int depth = 0;
        while (cur != null && depth < MAX_DIAG_CAUSES && seen.add(cur)) {
            joiner.add(cur.getClass().getName());
            cur = cur.getCause();
            depth++;
        }
        if (cur != null) {
            joiner.add("...");
        }
        return joiner.toString();
    }

    private static String formatStackFrames(Throwable ex) {
        StackTraceElement[] trace = ex.getStackTrace();
        if (trace == null || trace.length == 0) {
            return "[]";
        }
        StringJoiner joiner = new StringJoiner(" | ", "[", "]");
        int limit = Math.min(trace.length, MAX_DIAG_FRAMES);
        for (int i = 0; i < limit; i++) {
            StackTraceElement f = trace[i];
            joiner.add(f.getClassName() + "#" + f.getMethodName() + ":" + f.getLineNumber());
        }
        return joiner.toString();
    }

    private static String formatRootCauseFrames(Throwable ex) {
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable cur = ex;
        Throwable root = ex;
        int depth = 0;
        while (cur != null && depth < MAX_DIAG_CAUSES && seen.add(cur)) {
            root = cur;
            cur = cur.getCause();
            depth++;
        }
        if (root == ex) {
            return "same";
        }
        return formatStackFrames(root);
    }

    private VoucherOrder buildOrder(ParsedOrder item, Integer bucketId, LocalDateTime now) {
        VoucherOrder order = new VoucherOrder();
        order.setId(item.orderId());
        order.setUserId(item.userId());
        order.setVoucherId(item.voucherId());
        order.setStockBucketId(bucketId);
        order.setStatus(0);
        order.setCreateTime(now);
        return order;
    }

    private String extractTraceId(Message message) {
        Object traceIdObj = message.getMessageProperties().getHeader(TraceConstant.TRACE_ID_HEADER);
        return traceIdObj != null ? traceIdObj.toString() : "NO_TRACE";
    }

    private int getRetryCount(Message message) {
        Object countObj = message.getMessageProperties().getHeader(RETRY_COUNT_HEADER);
        if (countObj instanceof Number) {
            return ((Number) countObj).intValue();
        }
        return 0;
    }

    private void sendMessageWithHeaders(String exchange, String routingKey, String payload, String traceId, int retryCount) {
        rabbitTemplate.convertAndSend(exchange, routingKey, payload, msg -> {
            if (traceId != null && !"NO_TRACE".equals(traceId)) {
                msg.getMessageProperties().setHeader(TraceConstant.TRACE_ID_HEADER, traceId);
            }
            if (retryCount > 0) {
                msg.getMessageProperties().setHeader(RETRY_COUNT_HEADER, retryCount);
            }
            return msg;
        });
    }
}
