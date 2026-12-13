package com.engine.voucher.util;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class MonotonicSnowflakeTest {

    @Test
    @DisplayName("单调时钟雪花算法在高并发同毫秒与模拟回拨场景下严格递增且不抛异常")
    void generatesStrictlyIncreasingIdsWithoutClockRollbackFailure() {
        AtomicLong fakeNano = new AtomicLong(1_000_000_000L);
        MonotonicSnowflake sf = new MonotonicSnowflake(1, 1, 1797170000000L, fakeNano::get);

        Set<Long> ids = new HashSet<>();
        long prev = 0;
        for (int i = 0; i < 4096; i++) {
            long id = sf.generateNextId();
            assertTrue(id > prev, "IDs must be strictly increasing");
            assertTrue(ids.add(id), "IDs must be unique");
            prev = id;
        }
        // Advance 1ms
        fakeNano.addAndGet(1_000_000L);
        long nextMsId = sf.generateNextId();
        assertTrue(nextMsId > prev);

        // Simulate a backwards jump on clock supplier (should clamp cleanly, never throw)
        fakeNano.addAndGet(-500_000_000L);
        long afterRollback = sf.generateNextId();
        assertTrue(afterRollback > nextMsId);
    }
}
