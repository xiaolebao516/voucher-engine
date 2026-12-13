package com.engine.voucher.util;

import java.util.function.LongSupplier;

/**
 * Monotonic-clock 64-bit Snowflake ID generator immune to NTP / VM wall-clock rollbacks.
 *
 * Uses wall-clock epoch (System.currentTimeMillis()) once at initialization and advances
 * strictly via CLOCK_MONOTONIC (System.nanoTime()), preventing IllegalStateException
 * ("Clock moved backwards") during Hyper-V / WSL2 / NTP host time resynchronization.
 */
public final class MonotonicSnowflake {

    // Match Hutool Snowflake default twepoch (2010-11-04T01:42:54.657Z)
    private static final long TWEPOCH = 1288834974657L;
    private static final long WORKER_ID_BITS = 5L;
    private static final long DATACENTER_ID_BITS = 5L;
    private static final long SEQUENCE_BITS = 12L;
    private static final long MAX_WORKER_ID = ~(-1L << WORKER_ID_BITS);
    private static final long MAX_DATACENTER_ID = ~(-1L << DATACENTER_ID_BITS);
    private static final long SEQUENCE_MASK = ~(-1L << SEQUENCE_BITS);
    private static final long WORKER_ID_SHIFT = SEQUENCE_BITS;
    private static final long DATACENTER_ID_SHIFT = SEQUENCE_BITS + WORKER_ID_BITS;
    private static final long TIMESTAMP_LEFT_SHIFT = SEQUENCE_BITS + WORKER_ID_BITS + DATACENTER_ID_BITS;

    private static final MonotonicSnowflake DEFAULT = new MonotonicSnowflake(1L, 1L);

    private final long workerId;
    private final long datacenterId;
    private final long startWallMs;
    private final long startNano;
    private final LongSupplier nanoClock;

    private long lastTimestamp = -1L;
    private long sequence = 0L;

    public MonotonicSnowflake(long workerId, long datacenterId) {
        this(workerId, datacenterId, System.currentTimeMillis(), System::nanoTime);
    }

    MonotonicSnowflake(long workerId, long datacenterId, long startWallMs, LongSupplier nanoClock) {
        if (workerId < 0 || workerId > MAX_WORKER_ID) {
            throw new IllegalArgumentException("workerId out of range: " + workerId);
        }
        if (datacenterId < 0 || datacenterId > MAX_DATACENTER_ID) {
            throw new IllegalArgumentException("datacenterId out of range: " + datacenterId);
        }
        this.workerId = workerId;
        this.datacenterId = datacenterId;
        this.startWallMs = startWallMs;
        this.nanoClock = nanoClock;
        this.startNano = nanoClock.getAsLong();
    }

    public static long nextId() {
        return DEFAULT.generateNextId();
    }

    public synchronized long generateNextId() {
        long timestamp = currentMonotonicMs();
        if (timestamp < lastTimestamp) {
            // Defensive guard even if an injected test clock goes backwards
            timestamp = lastTimestamp;
        }
        if (timestamp == lastTimestamp) {
            sequence = (sequence + 1L) & SEQUENCE_MASK;
            if (sequence == 0L) {
                timestamp = tilNextMillis(lastTimestamp);
            }
        } else {
            sequence = 0L;
        }
        lastTimestamp = timestamp;
        return ((timestamp - TWEPOCH) << TIMESTAMP_LEFT_SHIFT)
                | (datacenterId << DATACENTER_ID_SHIFT)
                | (workerId << WORKER_ID_SHIFT)
                | sequence;
    }

    private long currentMonotonicMs() {
        long elapsedNanos = nanoClock.getAsLong() - startNano;
        return startWallMs + (elapsedNanos / 1_000_000L);
    }

    private long tilNextMillis(long lastTs) {
        long ts = currentMonotonicMs();
        while (ts <= lastTs) {
            Thread.onSpinWait();
            ts = currentMonotonicMs();
        }
        return ts;
    }
}
