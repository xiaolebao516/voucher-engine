package com.engine.voucher.config;

import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.web.servlet.config.annotation.AsyncSupportConfigurer;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import java.util.Map;
import java.util.concurrent.ThreadPoolExecutor;

/**
 * P2 异步非阻塞接入层配置（独立候选分支，不依赖 P0/P1 代码）。
 *
 * <p>核心隔离边界：
 * <ul>
 *   <li>HTTP 接入层释放 Tomcat NIO 工作线程（Servlet 3.1+ Async {@code CompletableFuture}）；</li>
 *   <li>Redis 限流/预扣 Lua 走 Lettuce 原生 Netty EventLoop 非阻塞执行；</li>
 *   <li>阻塞型 RabbitMQ 发布（{@code RabbitTemplate.convertAndSend} + Confirm 登记）
 *       强制隔离到独立有界线程池 {@code mqPublishExecutor}，绝不阻塞 Lettuce EventLoop 或 Tomcat 工作线程。</li>
 * </ul>
 */
@Configuration
public class AsyncEdgeConfig implements WebMvcConfigurer {

    @Value("${seckill.edge.mvc-async-timeout-ms:15000}")
    private long mvcAsyncTimeoutMs;

    @Value("${seckill.edge.mq-publish.core-pool-size:8}")
    private int mqCorePoolSize;

    @Value("${seckill.edge.mq-publish.max-pool-size:16}")
    private int mqMaxPoolSize;

    @Value("${seckill.edge.mq-publish.queue-capacity:1024}")
    private int mqQueueCapacity;

    @Override
    public void configureAsyncSupport(AsyncSupportConfigurer configurer) {
        configurer.setDefaultTimeout(mvcAsyncTimeoutMs);
    }

    @Bean("mqPublishExecutor")
    public ThreadPoolTaskExecutor mqPublishExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(mqCorePoolSize);
        executor.setMaxPoolSize(mqMaxPoolSize);
        executor.setQueueCapacity(mqQueueCapacity);
        executor.setKeepAliveSeconds(60);
        executor.setThreadNamePrefix("seckill-mq-pub-");
        executor.setTaskDecorator(runnable -> {
            Map<String, String> contextMap = MDC.getCopyOfContextMap();
            return () -> {
                try {
                    if (contextMap != null) {
                        MDC.setContextMap(contextMap);
                    }
                    runnable.run();
                } finally {
                    MDC.clear();
                }
            };
        });
        // 队列满直接拒绝（AbortPolicy），由上层触发 Redis 库存回滚并返回兜底提示，避免无界堆积 OOM
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.AbortPolicy());
        executor.initialize();
        return executor;
    }
}
