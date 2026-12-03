package com.engine.voucher;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.springframework.amqp.rabbit.connection.CorrelationData;

public final class Faults {
    private static final Path CONTROL = Path.of("/faults");
    private static final Set<String> FIRED = ConcurrentHashMap.newKeySet();

    private Faults() {}

    private static boolean armed(String name) {
        return Files.exists(CONTROL.resolve(name));
    }

    private static void event(String name, long user, long order) {
        System.err.printf("FAULT_EXPERIMENT %s user=%d order=%d%n", name, user, order);
    }

    public static void afterReserve(long user) {
        if (user == 91001 && armed("halt")) {
            event("after-reserve-halt", user, 0);
            Runtime.getRuntime().halt(86);
        }
    }

    public static void beforePublish(long user, long order) {
        if (user >= 91001 && user <= 91004) {
            event("publish-attempt", user, order);
        }
        if (user == 91002 && armed("send-failure") && FIRED.add("send-failure")) {
            event("before-publish-failed", user, order);
            throw new IllegalStateException("Fault experiment: publish unavailable");
        }
    }

    public static void beforeRollback(long user, long order) {
        if (user == 91002 && armed("send-failure")) {
            event("rollback-unavailable", user, order);
            throw new org.springframework.data.redis.RedisConnectionFailureException(
                    "Fault experiment: Redis unavailable at rollback invocation");
        }
    }

    public static void afterPublish(long user, long order, CorrelationData correlation) {
        if (user != 91003 || !armed("ambiguous") || !FIRED.add("ambiguous")) {
            return;
        }
        try {
            if (!correlation.getFuture().get(8, TimeUnit.SECONDS).isAck()
                    || correlation.getReturned() != null) {
                throw new IllegalStateException("Expected routed broker acknowledgement");
            }
        } catch (Exception e) {
            event("injection-precondition-failed", user, order);
            throw new IllegalStateException(e);
        }
        event("broker-routed-then-exception", user, order);
        throw new IllegalStateException("Fault experiment: caller lost publish result after routing");
    }

    public static boolean suppressConfirm(long user, long order) {
        if (user == 91004 && armed("confirm-gate")) {
            event("observer-confirm-suppressed", user, order);
            return true;
        }
        return false;
    }

    public static void beforeConsume(long voucher, long user, long order) {
        if (user >= 91001 && user <= 91004) {
            event("delivery", user, order);
        }
        while (voucher == 8104 && armed("consume-gate")) {
            try {
                Thread.sleep(25);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
    }
}
