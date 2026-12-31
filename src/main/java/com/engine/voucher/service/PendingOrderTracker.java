package com.engine.voucher.service;

import com.engine.voucher.config.LuaScripts;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 初始下单链路待恢复凭据（seckill:pending:{voucherId}）的低开销批量清理器。
 *
 * 设计目标：
 * 1. 下单快路径在 seckill.lua 同一原子命令（同条 Redis AOF）中 ZADD 写入 pending 凭据，零额外 RTT；
 * 2. RabbitMQ Broker 返回 Publisher Confirm ACK 后，ConfirmCallback 仅做 O(1) 无锁入队（约 50ns），
 *    避免在 20k QPS 下产生 20k/s 额外单条 Redis ZREM 压垮 Redis 单线程；
 * 3. 独立单线程后台每 50ms（或单券攒满 500 条）合并执行一次变参 ZREM，将 20,000 QPS 压缩为约 40 次/秒 Redis 命令；
 * 4. 若进程在 flush 前被 SIGKILL 强杀，凭据仍持久化在 Redis AOF 中，重启后由 SeckillPendingRecoveryTask
 *    查 MySQL 区分「已落库（直接清理）」与「未落库（安全重投或兜底补偿）」，天然具备崩溃安全闭环。
 */
@Slf4j
@Component
public class PendingOrderTracker implements DisposableBean {

    public static final String PENDING_KEY_PREFIX = "seckill:pending:";
    public static final String PENDING_RETRY_PREFIX = "seckill:pending:retry:";
    public static final String RECONCILE_FENCE_PREFIX = "seckill:reconcile:fence:";
    public static final String ROLLBACK_GUARD_PREFIX = "seckill:rollback:";
    // 使用 O(1) Redis Hash + 小批 100 / 20ms 合并 HDEL，避免大批量 ZREM 造成单线程 Redis 毫秒级抖动
    private static final int BATCH_SIZE = 100;
    private static final int MAX_REQUEUE_DEPTH = 50_000;
    private static final long FLUSH_INTERVAL_MS = 20L;
    private static final DefaultRedisScript<Long> PENDING_CLEAR_SCRIPT =
            LuaScripts.loadLong("lua/seckill_pending_clear.lua");

    private final StringRedisTemplate stringRedisTemplate;
    private final ConcurrentHashMap<Long, VoucherBuffer> buffers = new ConcurrentHashMap<>();
    private final ScheduledExecutorService flusher;
    private final AtomicBoolean fastFlushScheduled = new AtomicBoolean(false);
    private volatile boolean closed = false;

    private static final class VoucherBuffer {
        final ConcurrentLinkedQueue<String> queue = new ConcurrentLinkedQueue<>();
        final AtomicInteger approxSize = new AtomicInteger(0);
    }

    public PendingOrderTracker(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
        this.flusher = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "seckill-pending-flusher");
            t.setDaemon(true);
            return t;
        });
        this.flusher.scheduleWithFixedDelay(this::flushAllQuietly, FLUSH_INTERVAL_MS, FLUSH_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    public static String pendingKey(long voucherId) {
        return PENDING_KEY_PREFIX + voucherId;
    }

    public static String pendingRetryKey(long voucherId) {
        return PENDING_RETRY_PREFIX + voucherId;
    }

    public static String reconcileFenceKey(long voucherId) {
        return RECONCILE_FENCE_PREFIX + voucherId;
    }

    public static String rollbackGuardKey(long orderId) {
        return ROLLBACK_GUARD_PREFIX + orderId;
    }

    public static String member(long orderId, long userId) {
        return orderId + ":" + userId;
    }

    /** ConfirmCallback 确认 Broker 接收成功后调用：O(1) 无锁入队，不阻塞回调线程。 */
    public void markConfirmed(long voucherId, String member) {
        if (closed || member == null || member.isEmpty()) {
            return;
        }
        VoucherBuffer buf = buffers.computeIfAbsent(voucherId, k -> new VoucherBuffer());
        buf.queue.offer(member);
        int size = buf.approxSize.incrementAndGet();
        if (size >= BATCH_SIZE && fastFlushScheduled.compareAndSet(false, true)) {
            flusher.execute(() -> {
                try {
                    flushAllQuietly();
                } finally {
                    fastFlushScheduled.set(false);
                }
            });
        }
    }

    /** 供测试或优雅停机主动落盘全部已确认的 ZREM 批次。 */
    public void flushNow() {
        flushAllQuietly();
    }

    private void flushAllQuietly() {
        for (Map.Entry<Long, VoucherBuffer> entry : buffers.entrySet()) {
            flushVoucher(entry.getKey(), entry.getValue());
        }
    }

    private void flushVoucher(long voucherId, VoucherBuffer buf) {
        if (buf.queue.isEmpty()) {
            return;
        }
        String key = pendingKey(voucherId);
        String retryKey = pendingRetryKey(voucherId);
        List<String> batch = new ArrayList<>(BATCH_SIZE);
        while (true) {
            batch.clear();
            for (int i = 0; i < BATCH_SIZE; i++) {
                String m = buf.queue.poll();
                if (m == null) {
                    break;
                }
                buf.approxSize.decrementAndGet();
                batch.add(m);
            }
            if (batch.isEmpty()) {
                return;
            }
            try {
                // 单条原子 Lua 同时清理 pending 与可能存在的 retry 计数（常态 retry key 不存在时仅 O(1) EXISTS，零额外写入）
                stringRedisTemplate.execute(PENDING_CLEAR_SCRIPT, Arrays.asList(key, retryKey), batch.toArray());
            } catch (Exception e) {
                log.warn("[PENDING_FLUSH_WARN] 批量清理已确认 pending 凭据失败，交由恢复任务按 DB 状态幂等清理，voucherId={}, batchSize={}",
                        voucherId, batch.size(), e);
                // 有界放回，避免 Redis 故障时内存无限增长；即便丢弃也会被 SeckillPendingRecoveryTask 按 DB 幂等清理
                if (!closed && buf.approxSize.get() < MAX_REQUEUE_DEPTH) {
                    for (String m : batch) {
                        buf.queue.offer(m);
                        buf.approxSize.incrementAndGet();
                    }
                }
                return;
            }
            if (batch.size() < BATCH_SIZE) {
                return;
            }
        }
    }

    @Override
    public void destroy() {
        closed = true;
        try {
            flushAllQuietly();
        } finally {
            flusher.shutdown();
            try {
                if (!flusher.awaitTermination(2, TimeUnit.SECONDS)) {
                    flusher.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                flusher.shutdownNow();
            }
        }
    }
}
