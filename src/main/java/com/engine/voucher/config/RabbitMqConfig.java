package com.engine.voucher.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.ArrayList;
import java.util.List;

@Slf4j
@Configuration
public class RabbitMqConfig {

    // 1. 正常异步下单队列（durable = true 开启持久化，断电不丢消息；支持多分片并行突破单队列 Erlang Actor 瓶颈）
    public static final String ORDER_EXCHANGE = "order.direct.exchange";
    public static final String ORDER_CREATE_QUEUE = "order.create.queue";
    public static final String ORDER_CREATE_ROUTING_KEY = "order.create";

    // 2. 延迟队列（保留兼容历史在途消息；P0 新订单改由 OrderTimeoutScanTask 批量扫描退库）
    public static final String ORDER_DELAY_EXCHANGE = "order.delay.exchange";
    public static final String ORDER_DELAY_QUEUE = "order.delay.queue";
    public static final String ORDER_DELAY_ROUTING_KEY = "order.delay";

    // 3. 死信队列（接收超时未核销的订单，执行退库存）
    public static final String ORDER_DLX_EXCHANGE = "order.dlx.exchange";
    public static final String ORDER_TIMEOUT_DLQ = "order.timeout.dlq";
    public static final String ORDER_TIMEOUT_ROUTING_KEY = "order.timeout";

    // 重试与死信相关常量
    public static final String ORDER_RETRY_EXCHANGE = "order.retry.exchange";
    public static final String ORDER_RETRY_5S_QUEUE = "order.retry.5s.queue";
    public static final String ORDER_RETRY_5S_ROUTING_KEY = "order.retry.5s";
    public static final String ORDER_RETRY_30S_QUEUE = "order.retry.30s.queue";
    public static final String ORDER_RETRY_30S_ROUTING_KEY = "order.retry.30s";

    public static final String ORDER_DLQ_QUEUE = "order.dlq.queue";
    public static final String ORDER_DLQ_ROUTING_KEY = "order.dlq";

    public static String orderCreateQueueName(int shard) {
        return shard == 0 ? ORDER_CREATE_QUEUE : ORDER_CREATE_QUEUE + "." + shard;
    }

    public static String orderCreateRoutingKeyForShard(int shard) {
        return shard == 0 ? ORDER_CREATE_ROUTING_KEY : ORDER_CREATE_ROUTING_KEY + "." + shard;
    }

    public static String orderCreateRoutingKey(long orderId, int shardCount) {
        int count = Math.max(1, shardCount);
        int shard = count == 1 ? 0 : Math.floorMod(orderId, count);
        return orderCreateRoutingKeyForShard(shard);
    }

    public static List<String> allOrderCreateQueueNames(int shardCount) {
        int count = Math.max(1, shardCount);
        List<String> names = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            names.add(orderCreateQueueName(i));
        }
        return List.copyOf(names);
    }

    @Bean("orderCreateQueueNames")
    public String[] orderCreateQueueNames(
            @Value("${seckill.mq.order-queue-shards:1}") int orderQueueShards) {
        return allOrderCreateQueueNames(orderQueueShards).toArray(new String[0]);
    }

    @Bean
    public Declarables orderCreateShardDeclarables(
            DirectExchange orderExchange,
            @Value("${seckill.mq.order-queue-shards:1}") int orderQueueShards) {
        int count = Math.max(1, orderQueueShards);
        List<Declarable> list = new ArrayList<>(count * 2);
        for (int i = 0; i < count; i++) {
            Queue q = QueueBuilder.durable(orderCreateQueueName(i))
                    .deadLetterExchange(ORDER_DLX_EXCHANGE)
                    .deadLetterRoutingKey(ORDER_DLQ_ROUTING_KEY)
                    .build();
            Binding b = BindingBuilder.bind(q).to(orderExchange).with(orderCreateRoutingKeyForShard(i));
            list.add(q);
            list.add(b);
        }
        log.info("Declared {} durable order-create queue shards: {}", count, allOrderCreateQueueNames(count));
        return new Declarables(list);
    }

    public static final class ConsumerConnectionPool implements DisposableBean {
        private final ConnectionFactory connectionFactory;
        private final CachingConnectionFactory ownedToDestroy;

        ConsumerConnectionPool(ConnectionFactory connectionFactory, CachingConnectionFactory ownedToDestroy) {
            this.connectionFactory = connectionFactory;
            this.ownedToDestroy = ownedToDestroy;
        }

        public ConnectionFactory getConnectionFactory() {
            return connectionFactory;
        }

        @Override
        public void destroy() {
            if (ownedToDestroy != null) {
                ownedToDestroy.destroy();
            }
        }
    }

    @Bean("batchConsumerConnectionPool")
    public ConsumerConnectionPool batchConsumerConnectionPool(
            ConnectionFactory primaryConnectionFactory,
            @Value("${seckill.mq.consumer-pool-enabled:true}") boolean consumerPoolEnabled,
            @Value("${seckill.order-consumer.concurrency:4}") int concurrency) {
        if (!consumerPoolEnabled || !(primaryConnectionFactory instanceof CachingConnectionFactory ccf)) {
            log.info("ConsumerConnectionPool disabled or non-CachingConnectionFactory; sharing primary ConnectionFactory");
            return new ConsumerConnectionPool(primaryConnectionFactory, null);
        }
        CachingConnectionFactory consumerCf = new CachingConnectionFactory(ccf.getRabbitConnectionFactory());
        consumerCf.setCacheMode(CachingConnectionFactory.CacheMode.CONNECTION);
        int poolSize = Math.max(2, Math.min(8, concurrency));
        consumerCf.setConnectionCacheSize(poolSize);
        consumerCf.setChannelCacheSize(Math.max(16, concurrency * 4));
        consumerCf.setPublisherConfirmType(CachingConnectionFactory.ConfirmType.NONE);
        consumerCf.setPublisherReturns(false);
        log.info("Configured independent ConsumerConnectionPool: connections={}, concurrency={}", poolSize, concurrency);
        return new ConsumerConnectionPool(consumerCf, consumerCf);
    }

    /**
     * Wire a fixed striped publisher ConnectionFactory into RabbitTemplate when
     * correlated publisher confirms are enabled, eliminating CachingConnectionFactory's
     * per-confirm channel withholding and unbounded waitForConfirms thread churn while
     * preserving correlated ConfirmCallback and ReturnsCallback semantics.
     */
    @Bean("stripedPublisherLifecycle")
    public DisposableBean stripedPublisherLifecycle(
            ConnectionFactory connectionFactory,
            RabbitTemplate rabbitTemplate,
            @Value("${seckill.mq-publisher.striped-enabled:true}") boolean stripedEnabled,
            @Value("${seckill.mq-publisher.connections:4}") int connections,
            @Value("${seckill.mq-publisher.channels-per-connection:8}") int channelsPerConnection,
            @Value("${seckill.mq-publisher.callback-threads:4}") int callbackThreads,
            @Value("${seckill.mq-publisher.checkout-timeout-ms:5000}") long checkoutTimeoutMs) {
        if (!stripedEnabled || !(connectionFactory instanceof CachingConnectionFactory ccf) || !ccf.isPublisherConfirms()) {
            return () -> {};
        }
        StripedPublisherConnectionFactory stripedCf = new StripedPublisherConnectionFactory(
                ccf, connections, channelsPerConnection, callbackThreads, checkoutTimeoutMs
        );
        rabbitTemplate.setConnectionFactory(stripedCf);
        log.info("Configured StripedPublisherConnectionFactory for RabbitTemplate: connections={}, channelsPerConnection={}, callbackThreads={}",
                connections, channelsPerConnection, callbackThreads);
        return stripedCf::destroy;
    }

    /**
     * P0 批量消费容器工厂：手动 ACK + 消费者侧微批聚合（最多攒够 batchSize 条或等待 receiveTimeoutMs 毫秒）。
     */
    @Bean("batchRabbitListenerContainerFactory")
    public SimpleRabbitListenerContainerFactory batchRabbitListenerContainerFactory(
            ConsumerConnectionPool batchConsumerConnectionPool,
            @Value("${seckill.order-consumer.batch-size:250}") int batchSize,
            @Value("${seckill.order-consumer.receive-timeout-ms:10}") long receiveTimeoutMs,
            @Value("${seckill.order-consumer.prefetch:500}") int prefetch) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(batchConsumerConnectionPool.getConnectionFactory());
        factory.setAcknowledgeMode(AcknowledgeMode.MANUAL);
        factory.setBatchListener(true);
        factory.setConsumerBatchEnabled(true);
        factory.setDeBatchingEnabled(true);
        factory.setBatchSize(batchSize);
        factory.setReceiveTimeout(receiveTimeoutMs);
        factory.setPrefetchCount(Math.max(prefetch, batchSize));
        return factory;
    }

    @Bean
    public DirectExchange orderRetryExchange() {
        return new DirectExchange(ORDER_RETRY_EXCHANGE, true, false);
    }

    @Bean
    public Queue orderRetry5sQueue() {
        return QueueBuilder.durable(ORDER_RETRY_5S_QUEUE)
                .ttl(5000)
                .deadLetterExchange(ORDER_EXCHANGE)
                .deadLetterRoutingKey(ORDER_CREATE_ROUTING_KEY)
                .build();
    }

    @Bean
    public Queue orderRetry30sQueue() {
        return QueueBuilder.durable(ORDER_RETRY_30S_QUEUE)
                .ttl(30000)
                .deadLetterExchange(ORDER_EXCHANGE)
                .deadLetterRoutingKey(ORDER_CREATE_ROUTING_KEY)
                .build();
    }

    @Bean
    public Queue orderDlqQueue() {
        return QueueBuilder.durable(ORDER_DLQ_QUEUE).build();
    }

    @Bean
    public Binding orderRetry5sBinding() {
        return BindingBuilder.bind(orderRetry5sQueue()).to(orderRetryExchange()).with(ORDER_RETRY_5S_ROUTING_KEY);
    }

    @Bean
    public Binding orderRetry30sBinding() {
        return BindingBuilder.bind(orderRetry30sQueue()).to(orderRetryExchange()).with(ORDER_RETRY_30S_ROUTING_KEY);
    }

    @Bean
    public Binding orderDlqBinding() {
        return BindingBuilder.bind(orderDlqQueue()).to(orderDlxExchange()).with(ORDER_DLQ_ROUTING_KEY);
    }

    @Bean
    public DirectExchange orderExchange() {
        return new DirectExchange(ORDER_EXCHANGE, true, false);
    }

    @Bean
    public DirectExchange orderDelayExchange() {
        return new DirectExchange(ORDER_DELAY_EXCHANGE, true, false);
    }

    @Bean
    public Queue orderDelayQueue() {
        return QueueBuilder.durable(ORDER_DELAY_QUEUE)
                .ttl(900000)
                .deadLetterExchange(ORDER_DLX_EXCHANGE)
                .deadLetterRoutingKey(ORDER_TIMEOUT_ROUTING_KEY)
                .build();
    }

    @Bean
    public Binding orderDelayBinding() {
        return BindingBuilder.bind(orderDelayQueue()).to(orderDelayExchange()).with(ORDER_DELAY_ROUTING_KEY);
    }

    @Bean
    public DirectExchange orderDlxExchange() {
        return new DirectExchange(ORDER_DLX_EXCHANGE, true, false);
    }

    @Bean
    public Queue orderTimeoutDlq() {
        return QueueBuilder.durable(ORDER_TIMEOUT_DLQ).build();
    }

    @Bean
    public Binding orderTimeoutBinding() {
        return BindingBuilder.bind(orderTimeoutDlq()).to(orderDlxExchange()).with(ORDER_TIMEOUT_ROUTING_KEY);
    }
}
