package com.engine.voucher.service;

import io.lettuce.core.AbstractRedisClient;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisNoScriptException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.codec.StringCodec;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/**
 * 基于 Lettuce 原生 Netty EventLoop 的非阻塞 Lua 脚本执行器。
 *
 * <p>为什么不直接用 {@code StringRedisTemplate.execute}：
 * {@code StringRedisTemplate} 底层同步阻塞等待 {@code RedisFuture.get()}，
 * 每次限流/预扣都会把 Tomcat 工作线程挂起等待 Redis RTT。
 * 本组件复用 Lettuce 的单连接多路复用能力（RESP 流水线），以 {@code EVALSHA} 异步派发，
 * 遇到 {@code NOSCRIPT}（如 Redis 重启或 {@code SCRIPT FLUSH}）自动异步降级为 {@code EVAL}。
 */
@Slf4j
@Component
public class AsyncRedisLuaExecutor {

    private final RedisConnectionFactory connectionFactory;
    private final StringRedisTemplate fallbackTemplate;
    private final ThreadPoolTaskExecutor fallbackExecutor;
    private final long commandTimeoutMs;

    private volatile StatefulRedisConnection<String, String> nativeConnection;

    public AsyncRedisLuaExecutor(
            RedisConnectionFactory connectionFactory,
            StringRedisTemplate fallbackTemplate,
            @Qualifier("mqPublishExecutor") ThreadPoolTaskExecutor fallbackExecutor,
            @Value("${seckill.edge.redis-command-timeout-ms:2000}") long commandTimeoutMs) {
        this.connectionFactory = connectionFactory;
        this.fallbackTemplate = fallbackTemplate;
        this.fallbackExecutor = fallbackExecutor;
        this.commandTimeoutMs = commandTimeoutMs;
    }

    @PostConstruct
    public void init() {
        if (!(connectionFactory instanceof LettuceConnectionFactory lcf)) {
            log.warn("AsyncRedisLuaExecutor: 非 LettuceConnectionFactory，将退回线程池同步执行");
            return;
        }
        AbstractRedisClient nativeClient = lcf.getNativeClient();
        if (!(nativeClient instanceof RedisClient redisClient)) {
            log.warn("AsyncRedisLuaExecutor: 非单机 RedisClient（如 Cluster），将退回线程池同步执行");
            return;
        }
        try {
            RedisStandaloneConfiguration standalone = lcf.getStandaloneConfiguration();
            RedisURI.Builder uriBuilder = RedisURI.builder()
                    .withHost(standalone.getHostName())
                    .withPort(standalone.getPort())
                    .withDatabase(standalone.getDatabase())
                    .withTimeout(Duration.ofMillis(commandTimeoutMs));
            if (standalone.getPassword().isPresent()) {
                char[] pwd = standalone.getPassword().get();
                if (standalone.getUsername() != null && !standalone.getUsername().isEmpty()) {
                    uriBuilder.withAuthentication(standalone.getUsername(), pwd);
                } else {
                    uriBuilder.withPassword(pwd);
                }
            }
            StatefulRedisConnection<String, String> conn =
                    redisClient.connect(StringCodec.UTF8, uriBuilder.build());
            conn.setTimeout(Duration.ofMillis(commandTimeoutMs));
            this.nativeConnection = conn;
            log.info("AsyncRedisLuaExecutor 已初始化原生 Lettuce 异步连接: {}:{}/db{}, timeout={}ms",
                    standalone.getHostName(), standalone.getPort(), standalone.getDatabase(), commandTimeoutMs);
        } catch (Exception e) {
            log.warn("AsyncRedisLuaExecutor 初始化原生异步连接失败，将退回线程池同步执行", e);
        }
    }

    @PreDestroy
    public void destroy() {
        StatefulRedisConnection<String, String> conn = this.nativeConnection;
        if (conn != null) {
            try {
                conn.close();
            } catch (Exception e) {
                log.debug("关闭原生 Lettuce 异步连接异常", e);
            }
        }
    }

    /**
     * 异步执行返回 Long 的 Lua 脚本：优先 {@code EVALSHA}，遇 {@code NOSCRIPT} 自动异步回退 {@code EVAL}。
     */
    public CompletableFuture<Long> evalLongAsync(
            DefaultRedisScript<Long> script,
            String cachedSha1,
            String[] keys,
            String... args) {
        StatefulRedisConnection<String, String> conn = this.nativeConnection;
        if (conn == null || !conn.isOpen()) {
            return CompletableFuture.supplyAsync(
                    () -> fallbackTemplate.execute(script, Arrays.asList(keys), (Object[]) args),
                    fallbackExecutor);
        }

        RedisAsyncCommands<String, String> async = conn.async();
        CompletableFuture<Long> promise = new CompletableFuture<>();
        try {
            async.<Long>evalsha(cachedSha1, ScriptOutputType.INTEGER, keys, args)
                    .whenComplete((val, ex) -> {
                        if (ex == null) {
                            promise.complete(val);
                            return;
                        }
                        Throwable cause = unwrap(ex);
                        if (isNoScript(cause)) {
                            try {
                                async.<Long>eval(script.getScriptAsString(), ScriptOutputType.INTEGER, keys, args)
                                        .whenComplete((evalVal, evalEx) -> {
                                            if (evalEx == null) {
                                                promise.complete(evalVal);
                                            } else {
                                                promise.completeExceptionally(unwrap(evalEx));
                                            }
                                        });
                            } catch (Exception evalSubmitEx) {
                                promise.completeExceptionally(evalSubmitEx);
                            }
                        } else {
                            promise.completeExceptionally(cause);
                        }
                    });
        } catch (Exception submitEx) {
            promise.completeExceptionally(submitEx);
        }
        return promise;
    }

    public boolean isNativeAsyncActive() {
        StatefulRedisConnection<String, String> conn = this.nativeConnection;
        return conn != null && conn.isOpen();
    }

    static boolean isNoScript(Throwable t) {
        Throwable cur = t;
        while (cur != null) {
            if (cur instanceof RedisNoScriptException) {
                return true;
            }
            String msg = cur.getMessage();
            if (msg != null && msg.contains("NOSCRIPT")) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    private static Throwable unwrap(Throwable t) {
        Throwable cur = t;
        while ((cur instanceof CompletionException || cur instanceof ExecutionException)
                && cur.getCause() != null) {
            cur = cur.getCause();
        }
        return cur;
    }
}
