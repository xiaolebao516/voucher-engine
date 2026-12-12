package com.engine.voucher.mq;

import cn.hutool.core.util.IdUtil;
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
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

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
            try {
                BatchOutcome outcome = processVoucherGroup(voucherId, group);
                totalCommitted += outcome.committedCount();
                allDuplicateOrders.addAll(outcome.duplicateOrders());
            } catch (Exception batchEx) {
                log.warn("批量落库回退至逐单处理，voucherId={}, size={}, reason={}",
                        voucherId, group.size(), batchEx.getMessage());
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

    private BatchOutcome processVoucherGroup(Long voucherId, List<ParsedOrder> group) {
        int bucketCount = stockBucketService.getBucketCount(voucherId);
        // Fast path：无冲突、首选桶充足（99%+ 正常流量路径）
        try {
            return executeFastBatchTx(voucherId, bucketCount, group);
        } catch (BatchConflictException conflict) {
            // 批次内包含重复消息或重复下单：基于事务内唯一 claim_token 精准归属库存扣减
            return executeConflictAwareBatchTx(voucherId, bucketCount, group);
        } catch (StockBucketService.StockExhaustedException exhausted) {
            if (bucketCount == 0) {
                throw exhausted;
            }
            // 分桶模式首选桶不足：单事务锁正库存桶一次性重分配（消除逐单回滚风暴）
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

    private BatchOutcome executeConflictAwareBatchTx(Long voucherId, int bucketCount, List<ParsedOrder> group) {
        LocalDateTime now = LocalDateTime.now();
        try {
            return transactionTemplate.execute(status -> {
                List<VoucherOrder> orders = new ArrayList<>(group.size());
                for (ParsedOrder item : group) {
                    Integer bucketId = bucketCount == 0 ? null : Math.floorMod(item.userId(), bucketCount);
                    orders.add(buildOrder(item, bucketId, now));
                }

                long claimToken = IdUtil.getSnowflakeNextId();
                int inserted = voucherOrderMapper.insertIgnoreBatchWithClaimToken(orders, claimToken);

                Map<Integer, Integer> bucketDeltas = new HashMap<>();
                List<ParsedOrder> duplicateOrders;
                if (inserted == orders.size()) {
                    for (VoucherOrder order : orders) {
                        bucketDeltas.merge(order.getStockBucketId(), 1, Integer::sum);
                    }
                    duplicateOrders = List.of();
                } else {
                    duplicateOrders = reconcileClaimedAndUnclaimed(
                            group, inserted, claimToken, bucketDeltas);
                }

                if (!bucketDeltas.isEmpty()) {
                    stockBucketService.deductByDeltas(voucherId, bucketDeltas);
                }
                return new BatchOutcome(inserted, duplicateOrders);
            });
        } catch (StockBucketService.StockExhaustedException exhausted) {
            if (bucketCount == 0) {
                throw exhausted;
            }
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

            // 以当前读（FOR SHARE）过滤已落库的合法重投消息，保证 RR/RC 下一致且校验业务身份
            List<Long> sortedAllIds = group.stream().map(ParsedOrder::orderId).sorted().toList();
            Map<Long, VoucherOrder> preExistingById = indexOrdersById(
                    voucherOrderMapper.selectExistingOrdersForShare(sortedAllIds));
            List<ParsedOrder> candidates = new ArrayList<>(group.size());
            for (ParsedOrder item : group) {
                VoucherOrder existing = preExistingById.get(item.orderId());
                if (existing != null) {
                    verifyOrderBusinessIdentity(item, existing);
                    log.warn("检测到重复消费消息，直接幂等跳过，orderId={}", item.orderId());
                } else {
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

            long claimToken = IdUtil.getSnowflakeNextId();
            int inserted = voucherOrderMapper.insertIgnoreBatchWithClaimToken(orders, claimToken);
            Map<Integer, Integer> actualDeltas = new TreeMap<>();
            List<ParsedOrder> duplicateOrders;
            if (inserted == orders.size()) {
                for (VoucherOrder order : orders) {
                    actualDeltas.merge(order.getStockBucketId(), 1, Integer::sum);
                }
                duplicateOrders = List.of();
            } else {
                duplicateOrders = reconcileClaimedAndUnclaimed(
                        candidates, inserted, claimToken, actualDeltas);
            }

            if (!actualDeltas.isEmpty()) {
                stockBucketService.deductByDeltas(voucherId, actualDeltas);
            }
            return new BatchOutcome(inserted, duplicateOrders);
        });
    }

    /**
     * 归属对账与未认领行分类：
     * 1. 仅按本事务唯一 claimToken 回查实际新写入的订单行，并以持久化行的实际 stock_bucket_id 汇总扣减量；
     * 2. 对未被本事务认领的候选订单，以当前读（FOR SHARE）按主键回查，在 RR/RC 两种隔离级别下均可可靠区分
     *    「同 orderId 合法重投（校验 userId/voucherId 业务身份一致，不比较首选桶与实际桶）」与
     *    「uk_user_voucher 业务重复下单（加入 duplicateOrders 供提交后补偿 Redis）」。
     */
    private List<ParsedOrder> reconcileClaimedAndUnclaimed(
            List<ParsedOrder> candidates,
            int inserted,
            long claimToken,
            Map<Integer, Integer> bucketDeltas) {
        Set<Long> claimedIds = new HashSet<>(Math.max(inserted * 2, 16));
        if (inserted > 0) {
            List<Long> candidateIds = candidates.stream().map(ParsedOrder::orderId).toList();
            List<VoucherOrder> claimedOrders = voucherOrderMapper.selectClaimedOrders(candidateIds, claimToken);
            if (claimedOrders.size() != inserted) {
                throw new IllegalStateException("订单归属回查数量与插入行数不一致: inserted="
                        + inserted + ", claimed=" + claimedOrders.size() + ", claimToken=" + claimToken);
            }
            for (VoucherOrder claimed : claimedOrders) {
                claimedIds.add(claimed.getId());
                bucketDeltas.merge(claimed.getStockBucketId(), 1, Integer::sum);
            }
        }

        List<ParsedOrder> unclaimed = new ArrayList<>();
        for (ParsedOrder item : candidates) {
            if (!claimedIds.contains(item.orderId())) {
                unclaimed.add(item);
            }
        }
        if (unclaimed.isEmpty()) {
            return List.of();
        }

        List<Long> sortedUnclaimedIds = unclaimed.stream().map(ParsedOrder::orderId).sorted().toList();
        Map<Long, VoucherOrder> existingById = indexOrdersById(
                voucherOrderMapper.selectExistingOrdersForShare(sortedUnclaimedIds));

        List<ParsedOrder> duplicateOrders = new ArrayList<>();
        for (ParsedOrder item : unclaimed) {
            VoucherOrder existing = existingById.get(item.orderId());
            if (existing != null) {
                verifyOrderBusinessIdentity(item, existing);
                log.warn("检测到重复消费消息，直接幂等跳过，orderId={}", item.orderId());
            } else {
                duplicateOrders.add(item);
            }
        }
        return duplicateOrders;
    }

    private static Map<Long, VoucherOrder> indexOrdersById(List<VoucherOrder> orders) {
        if (orders == null || orders.isEmpty()) {
            return Map.of();
        }
        Map<Long, VoucherOrder> byId = new HashMap<>(orders.size() * 2);
        for (VoucherOrder order : orders) {
            byId.put(order.getId(), order);
        }
        return byId;
    }

    /**
     * 校验同 orderId 已存在订单的业务身份（orderId / userId / voucherId）。
     * 注意：stock_bucket_id 是实际库存分配结果，正常换桶会合法变更桶号，不得作为身份冲突判定依据。
     */
    private static void verifyOrderBusinessIdentity(ParsedOrder item, VoucherOrder existing) {
        if (!Objects.equals(item.userId(), existing.getUserId())
                || !Objects.equals(item.voucherId(), existing.getVoucherId())) {
            throw new IllegalStateException("同 orderId 已存在订单与消息业务身份不一致: orderId=" + item.orderId()
                    + ", msgUserId=" + item.userId() + ", dbUserId=" + existing.getUserId()
                    + ", msgVoucherId=" + item.voucherId() + ", dbVoucherId=" + existing.getVoucherId());
        }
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
                VoucherOrder existing = voucherOrderMapper.selectById(item.orderId());
                if (existing != null) {
                    verifyOrderBusinessIdentity(item, existing);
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
