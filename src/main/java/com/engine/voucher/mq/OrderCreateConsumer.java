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
import com.engine.voucher.service.PendingOrderTracker;
import com.engine.voucher.service.StockBucketService;
import com.rabbitmq.client.Channel;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;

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
    private static final DateTimeFormatter SQL_TS_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final DefaultRedisScript<Long> COMPENSATE_STOCK_SCRIPT =
            LuaScripts.loadLong("lua/seckill_compensate_stock.lua");

    private final VoucherOrderMapper voucherOrderMapper;
    private final RabbitTemplate rabbitTemplate;
    private final StockBucketService stockBucketService;
    private final StringRedisTemplate stringRedisTemplate;
    private final TransactionTemplate transactionTemplate;
    private final VoucherMetrics voucherMetrics;

    @Autowired(required = false)
    private DataSource dataSource;

    @Value("${seckill.order-consumer.concurrency:4}")
    private int consumerConcurrency = 4;

    private final AtomicInteger consumerSlotSeq = new AtomicInteger(0);
    private final ThreadLocal<ConsumerBucketCursor> consumerBucketCursor =
            ThreadLocal.withInitial(() -> new ConsumerBucketCursor(consumerSlotSeq.getAndIncrement()));

    private static final class ConsumerBucketCursor {
        private final int slot;
        private long seq;

        private ConsumerBucketCursor(int slot) {
            this.slot = slot;
        }

        private long nextSeq() {
            return seq++;
        }
    }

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
        voucherMetrics.beginOrderConsumeBatch();
        try {
            handleOrderCreateBatchInternal(messages, channel);
        } finally {
            voucherMetrics.endOrderConsumeBatch();
        }
    }

    private void handleOrderCreateBatchInternal(List<Message> messages, Channel channel) throws IOException {
        long lastDeliveryTag = messages.get(messages.size() - 1).getMessageProperties().getDeliveryTag();

        // 1. 解析批次、隔离毒消息，并在内存内做同 orderId 批内去重
        //    注意：同 (userId, voucherId) 但不同 orderId 的消息不提前在内存旁路补偿，
        //    统一交由 DB INSERT IGNORE + 唯一键锁同步后再按提交后真实视图决定是否补偿 Redis，
        //    防止并发消费与 REPEATABLE-READ 快照读将已提交主单误判为重复下单而多补库存。
        Map<Long, List<ParsedOrder>> groupedByVoucher = new LinkedHashMap<>();
        Set<Long> seenOrderIds = new HashSet<>(messages.size() * 2);

        for (Message message : messages) {
            String traceId = extractTraceId(message);
            String msgJson = new String(message.getBody(), StandardCharsets.UTF_8);
            int retryCount = getRetryCount(message);
            try {
                ParsedOrder parsed = parseOrderPayload(msgJson, traceId, retryCount);
                if (!seenOrderIds.add(parsed.orderId())) {
                    log.warn("批内检测到重复消息 orderId={}，直接幂等跳过", parsed.orderId());
                    continue;
                }
                groupedByVoucher.computeIfAbsent(parsed.voucherId(), k -> new ArrayList<>()).add(parsed);
            } catch (Exception parseEx) {
                log.error("非法下单消息，直接转入死信队列，msgJson={}", msgJson, parseEx);
                sendMessageWithHeaders(ORDER_DLX_EXCHANGE, ORDER_DLQ_ROUTING_KEY, msgJson, traceId, 0);
            }
        }

        int totalCommitted = 0;
        List<ParsedOrder> allDuplicateOrders = new ArrayList<>();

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

        // 3. 事务全部提交后，用独立快照复核候选重复单的 orderId 是否已被并发事务提交：
        //    在 MySQL REPEATABLE-READ 下，本事务内 selectExistingIds 读不到并发事务刚提交的同 orderId，
        //    因此必须在事务外用最新快照过滤掉已落库的 orderId（重投消息），只对真正被 uk_user_voucher 拦截的单补偿 Redis。
        if (!allDuplicateOrders.isEmpty()) {
            List<Long> dupIds = allDuplicateOrders.stream().map(ParsedOrder::orderId).distinct().toList();
            Set<Long> committedIds = new HashSet<>(voucherOrderMapper.selectExistingIds(dupIds));
            for (ParsedOrder dup : allDuplicateOrders) {
                if (committedIds.contains(dup.orderId())) {
                    log.warn("事务提交后复核发现 orderId={} 已在库中（并发重投），幂等跳过 Redis 补偿", dup.orderId());
                    continue;
                }
                compensateDuplicateOrder(dup);
            }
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
            // 批次内包含重复消息或重复下单：先区分 preExistingIds，再精确扣库存
            return executeConflictAwareBatchTx(voucherId, bucketCount, group);
        } catch (StockBucketService.StockExhaustedException exhausted) {
            if (bucketCount == 0) {
                throw exhausted;
            }
            // 分桶模式首选桶不足：单事务锁正库存桶一次性重分配（消除逐单回滚风暴）
            return executeBucketFallbackBatchTx(voucherId, bucketCount, group);
        }
    }

    /**
     * 为当前消费者线程从互斥桶切片中轮询选择单个库存桶，避免多个并发批量消费者
     * 在每笔事务中同时锁住全部 16 个桶而退化为串行提交（让 InnoDB 行锁零冲突并触发
     * MySQL 8.0 Binlog Group Commit）。若选中桶库存不足整批，仍由 StockExhaustedException
     * 触发 executeBucketFallbackBatchTx 按 bucket_id ASC 锁正库存桶无死锁重分配。
     */
    Integer selectBatchBucket(int bucketCount) {
        if (bucketCount <= 0) {
            return null;
        }
        int concurrency = Math.max(1, Math.min(consumerConcurrency, bucketCount));
        ConsumerBucketCursor cursor = consumerBucketCursor.get();
        int mySlot = Math.floorMod(cursor.slot, concurrency);
        int start = (mySlot * bucketCount) / concurrency;
        int end = ((mySlot + 1) * bucketCount) / concurrency;
        int span = Math.max(1, end - start);
        long seq = cursor.nextSeq();
        return start + (int) Math.floorMod(seq, span);
    }

    private BatchOutcome executeFastBatchTx(Long voucherId, int bucketCount, List<ParsedOrder> group) {
        LocalDateTime now = LocalDateTime.now();
        Integer batchBucket = selectBatchBucket(bucketCount);
        return transactionTemplate.execute(status -> {
            List<VoucherOrder> orders = new ArrayList<>(group.size());
            for (ParsedOrder item : group) {
                orders.add(buildOrder(item, batchBucket, now));
            }
            int inserted = insertIgnoreBatchFast(orders);
            if (inserted < orders.size()) {
                throw new BatchConflictException();
            }
            Map<Integer, Integer> bucketDeltas = new HashMap<>(2);
            bucketDeltas.put(batchBucket, inserted);
            stockBucketService.deductByDeltas(voucherId, bucketDeltas);
            return new BatchOutcome(inserted, List.of());
        });
    }

    private BatchOutcome executeConflictAwareBatchTx(Long voucherId, int bucketCount, List<ParsedOrder> group) {
        LocalDateTime now = LocalDateTime.now();
        Integer batchBucket = selectBatchBucket(bucketCount);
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
                // 按 (userId ASC, orderId ASC) 排序，降低多批次并发 INSERT IGNORE 时的 uk_user_voucher 锁序反转死锁概率
                candidates.sort(java.util.Comparator.comparing(ParsedOrder::userId).thenComparing(ParsedOrder::orderId));

                List<VoucherOrder> orders = new ArrayList<>(candidates.size());
                for (ParsedOrder item : candidates) {
                    orders.add(buildOrder(item, batchBucket, now));
                }
                voucherOrderMapper.insertIgnoreBatch(orders);

                List<Long> candidateIds = candidates.stream().map(ParsedOrder::orderId).toList();
                Set<Long> insertedIds = new HashSet<>(voucherOrderMapper.selectExistingIds(candidateIds));

                Map<Integer, Integer> bucketDeltas = new HashMap<>(2);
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
                    Arrays.asList(
                            SECKILL_STOCK_PREFIX + dup.voucherId(),
                            SECKILL_COMP_PREFIX + dup.orderId(),
                            PendingOrderTracker.reconcileFenceKey(dup.voucherId())
                    ),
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

    private int insertIgnoreBatchFast(List<VoucherOrder> orders) {
        if (dataSource == null || orders.isEmpty()) {
            return voucherOrderMapper.insertIgnoreBatch(orders);
        }
        // 在当前 Spring TransactionTemplate 管理的同一 InnoDB 事务连接上执行直接多行 INSERT IGNORE，
        // 消除 MyBatis <foreach> 每批数千次 OGNL 反射与占位符重扫描；全部字段为强类型数字与固定格式时间戳。
        StringBuilder sql = new StringBuilder(96 + orders.size() * 68);
        sql.append("INSERT IGNORE INTO tb_voucher_order (id, user_id, voucher_id, stock_bucket_id, status, create_time) VALUES ");
        String tsLiteral = SQL_TS_FMT.format(orders.get(0).getCreateTime());
        for (int i = 0; i < orders.size(); i++) {
            if (i > 0) {
                sql.append(',');
            }
            VoucherOrder o = orders.get(i);
            sql.append('(')
                    .append(o.getId()).append(',')
                    .append(o.getUserId()).append(',')
                    .append(o.getVoucherId()).append(',')
                    .append(o.getStockBucketId() == null ? "NULL" : o.getStockBucketId()).append(',')
                    .append(o.getStatus()).append(",'")
                    .append(tsLiteral).append("')");
        }
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try (Statement stmt = conn.createStatement()) {
            return stmt.executeUpdate(sql.toString());
        } catch (SQLException e) {
            throw new org.springframework.jdbc.UncategorizedSQLException("insertIgnoreBatchFast", "INSERT IGNORE batch", e);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /** 零 DOM 快路径解析标准秒杀 JSON，任何非标准格式自动回退 Hutool JSONUtil.parseObj 保持 100% 兼容。 */
    private static ParsedOrder parseOrderPayload(String msgJson, String traceId, int retryCount) {
        if (msgJson != null && msgJson.startsWith("{\"orderId\":")) {
            int p1 = 11;
            int c1 = msgJson.indexOf(",\"userId\":", p1);
            if (c1 > p1) {
                int p2 = c1 + 10;
                int c2 = msgJson.indexOf(",\"voucherId\":", p2);
                if (c2 > p2) {
                    int p3 = c2 + 13;
                    int end = msgJson.indexOf('}', p3);
                    if (end == msgJson.length() - 1 && end > p3) {
                        long oid = parsePositiveLong(msgJson, p1, c1);
                        long uid = parsePositiveLong(msgJson, p2, c2);
                        long vid = parsePositiveLong(msgJson, p3, end);
                        if (oid >= 0 && uid >= 0 && vid >= 0) {
                            return new ParsedOrder(oid, uid, vid, msgJson, traceId, retryCount);
                        }
                    }
                }
            }
        }
        JSONObject json = JSONUtil.parseObj(msgJson);
        Long orderId = json.getLong("orderId");
        Long userId = json.getLong("userId");
        Long voucherId = json.getLong("voucherId");
        if (orderId == null || userId == null || voucherId == null) {
            throw new IllegalArgumentException("消息缺少必要业务字段");
        }
        return new ParsedOrder(orderId, userId, voucherId, msgJson, traceId, retryCount);
    }

    private static long parsePositiveLong(String s, int start, int end) {
        if (start >= end || end - start > 19) {
            return -1L;
        }
        long val = 0L;
        for (int i = start; i < end; i++) {
            char ch = s.charAt(i);
            if (ch < '0' || ch > '9') {
                return -1L;
            }
            val = val * 10L + (ch - '0');
        }
        return val;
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
