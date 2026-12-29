package com.engine.voucher.config;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.AlreadyClosedException;
import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.CancelCallback;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Command;
import com.rabbitmq.client.ConfirmCallback;
import com.rabbitmq.client.ConfirmListener;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.ConsumerShutdownSignalCallback;
import com.rabbitmq.client.DeliverCallback;
import com.rabbitmq.client.GetResponse;
import com.rabbitmq.client.Method;
import com.rabbitmq.client.ReturnCallback;
import com.rabbitmq.client.ReturnListener;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.AmqpIOException;
import org.springframework.amqp.AmqpTimeoutException;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.ChannelProxy;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.connection.ConnectionListener;
import org.springframework.amqp.rabbit.connection.PendingConfirm;
import org.springframework.amqp.rabbit.connection.PublisherCallbackChannel;
import org.springframework.amqp.rabbit.connection.PublisherCallbackChannelImpl;
import org.springframework.amqp.rabbit.connection.RabbitUtils;
import org.springframework.amqp.rabbit.support.RabbitExceptionTranslator;
import org.springframework.beans.factory.DisposableBean;

import java.io.IOException;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Striped, long-lived confirm-mode publisher ConnectionFactory for RabbitTemplate.
 *
 * Uses a direct, zero-reflection {@link LeasedPublisherChannel} wrapper around
 * {@link PublisherCallbackChannelImpl} (eliminating per-publish JDK Proxy allocation and
 * reflection overhead) and {@link ThreadLocalRandom} stripe selection (eliminating shared
 * round-robin AtomicInteger cache-line contention), while preserving 100% correlated
 * ConfirmCallback / ReturnsCallback / deliveryTag ordering semantics.
 */
@Slf4j
public class StripedPublisherConnectionFactory implements ConnectionFactory, DisposableBean {

    private final CachingConnectionFactory delegateFactory;
    private final com.rabbitmq.client.ConnectionFactory rawFactory;
    private final boolean publisherConfirms;
    private final boolean publisherReturns;
    private final long checkoutTimeoutMs;
    private final ConnectionStripe[] stripes;
    private final ExecutorService confirmCallbackExecutor;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final Connection connectionFacade = new StripedConnectionFacade();

    public StripedPublisherConnectionFactory(CachingConnectionFactory delegateFactory,
                                             int connectionCount,
                                             int channelsPerConnection,
                                             int callbackThreads,
                                             long checkoutTimeoutMs) {
        if (connectionCount <= 0 || channelsPerConnection <= 0 || callbackThreads <= 0) {
            throw new IllegalArgumentException("Striped publisher pool sizes must be positive");
        }
        this.delegateFactory = delegateFactory;
        this.rawFactory = delegateFactory.getRabbitConnectionFactory();
        this.publisherConfirms = delegateFactory.isPublisherConfirms();
        this.publisherReturns = delegateFactory.isPublisherReturns();
        this.checkoutTimeoutMs = Math.max(100L, checkoutTimeoutMs);

        AtomicInteger threadSeq = new AtomicInteger(1);
        this.confirmCallbackExecutor = Executors.newFixedThreadPool(callbackThreads, r -> {
            Thread t = new Thread(r, "mq-pub-confirm-" + threadSeq.getAndIncrement());
            t.setDaemon(true);
            return t;
        });

        this.stripes = new ConnectionStripe[connectionCount];
        for (int i = 0; i < connectionCount; i++) {
            this.stripes[i] = new ConnectionStripe(i, channelsPerConnection);
        }
    }

    @Override
    public Connection createConnection() throws AmqpException {
        if (closed.get()) {
            throw new AmqpIOException(new IOException("StripedPublisherConnectionFactory is closed"));
        }
        return connectionFacade;
    }

    @Override
    public String getHost() {
        return delegateFactory.getHost();
    }

    @Override
    public int getPort() {
        return delegateFactory.getPort();
    }

    @Override
    public String getVirtualHost() {
        return delegateFactory.getVirtualHost();
    }

    @Override
    public String getUsername() {
        return delegateFactory.getUsername();
    }

    @Override
    public void addConnectionListener(ConnectionListener listener) {
        delegateFactory.addConnectionListener(listener);
    }

    @Override
    public boolean removeConnectionListener(ConnectionListener listener) {
        return delegateFactory.removeConnectionListener(listener);
    }

    @Override
    public void clearConnectionListeners() {
        delegateFactory.clearConnectionListeners();
    }

    @Override
    public boolean isPublisherConfirms() {
        return publisherConfirms;
    }

    @Override
    public boolean isPublisherReturns() {
        return publisherReturns;
    }

    public int getConnectionCount() {
        return stripes.length;
    }

    private Channel acquirePublisherChannel() {
        if (closed.get()) {
            throw new AmqpIOException(new IOException("StripedPublisherConnectionFactory is closed"));
        }
        int len = stripes.length;
        int start = len == 1 ? 0 : ThreadLocalRandom.current().nextInt(len);
        // Fast path: non-blocking scan across all connection stripes
        for (int offset = 0; offset < len; offset++) {
            ConnectionStripe stripe = stripes[(start + offset) % len];
            ChannelSlot slot = stripe.pool.poll();
            if (slot != null) {
                return ensureOpenAndWrap(stripe, slot);
            }
        }
        // Contended fallback: bounded wait on assigned stripe
        ConnectionStripe stripe = stripes[start];
        ChannelSlot slot;
        try {
            slot = stripe.pool.poll(checkoutTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AmqpException("Interrupted while waiting for striped publisher channel", e);
        }
        if (slot == null) {
            throw new AmqpTimeoutException("Timed out after " + checkoutTimeoutMs + "ms waiting for striped publisher channel");
        }
        return ensureOpenAndWrap(stripe, slot);
    }

    private Channel ensureOpenAndWrap(ConnectionStripe stripe, ChannelSlot slot) {
        try {
            PublisherCallbackChannelImpl ch = slot.channel;
            if (ch == null || !ch.isOpen()) {
                slot.channel = null;
                closeQuietly(ch);
                com.rabbitmq.client.Connection rawConn = stripe.getOrCreateConnection();
                Channel rawCh = rawConn.createChannel();
                if (rawCh == null) {
                    throw new IOException("RabbitMQ connection returned null channel on stripe " + stripe.index);
                }
                if (publisherConfirms) {
                    rawCh.confirmSelect();
                }
                ch = new PublisherCallbackChannelImpl(rawCh, confirmCallbackExecutor);
                slot.channel = ch;
            }
            return new LeasedPublisherChannel(stripe, slot, ch);
        } catch (Throwable t) {
            slot.channel = null;
            stripe.pool.offer(slot);
            if (t instanceof RuntimeException rx) {
                throw rx;
            }
            throw RabbitExceptionTranslator.convertRabbitAccessException(t);
        }
    }

    private void releaseSlot(ConnectionStripe stripe, ChannelSlot slot, PublisherCallbackChannelImpl leasedChannel) {
        boolean forcePhysicalClose = RabbitUtils.isPhysicalCloseRequired();
        if (forcePhysicalClose || closed.get() || !leasedChannel.isOpen()) {
            slot.channel = null;
            closeQuietly(leasedChannel);
        }
        stripe.pool.offer(slot);
    }

    private static void closeQuietly(Channel ch) {
        if (ch == null) {
            return;
        }
        try {
            if (ch.isOpen()) {
                ch.close();
            }
        } catch (AlreadyClosedException ignored) {
            // already closed
        } catch (Exception e) {
            log.debug("Ignoring channel close exception during cleanup: {}", e.getMessage());
        }
    }

    @Override
    public void destroy() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        for (ConnectionStripe stripe : stripes) {
            stripe.closeAll();
        }
        confirmCallbackExecutor.shutdown();
        try {
            if (!confirmCallbackExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                confirmCallbackExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            confirmCallbackExecutor.shutdownNow();
        }
    }

    private final class ConnectionStripe {
        private final int index;
        private final Object connLock = new Object();
        private final ArrayBlockingQueue<ChannelSlot> pool;
        private volatile com.rabbitmq.client.Connection rawConnection;

        private ConnectionStripe(int index, int channelsPerConnection) {
            this.index = index;
            this.pool = new ArrayBlockingQueue<>(channelsPerConnection);
            for (int i = 0; i < channelsPerConnection; i++) {
                this.pool.offer(new ChannelSlot());
            }
        }

        private com.rabbitmq.client.Connection getOrCreateConnection() throws IOException, TimeoutException {
            com.rabbitmq.client.Connection conn = this.rawConnection;
            if (conn != null && conn.isOpen()) {
                return conn;
            }
            synchronized (connLock) {
                conn = this.rawConnection;
                if (conn != null && conn.isOpen()) {
                    return conn;
                }
                if (closed.get()) {
                    throw new IOException("StripedPublisherConnectionFactory is closed");
                }
                conn = rawFactory.newConnection("voucher-pub-" + index);
                this.rawConnection = conn;
                return conn;
            }
        }

        private void closeAll() {
            ChannelSlot slot;
            while ((slot = pool.poll()) != null) {
                PublisherCallbackChannelImpl ch = slot.channel;
                slot.channel = null;
                if (ch != null && ch.isOpen()) {
                    try {
                        ch.waitForConfirms(2000);
                    } catch (Exception ignored) {
                        // best-effort flush on shutdown
                    }
                    closeQuietly(ch);
                }
            }
            synchronized (connLock) {
                com.rabbitmq.client.Connection conn = this.rawConnection;
                this.rawConnection = null;
                if (conn != null && conn.isOpen()) {
                    try {
                        conn.close(2000);
                    } catch (Exception e) {
                        log.debug("Ignoring connection close exception on stripe {}: {}", index, e.getMessage());
                    }
                }
            }
        }
    }

    private static final class ChannelSlot {
        private volatile PublisherCallbackChannelImpl channel;
    }

    /** Direct non-reflective leased channel wrapper replacing JDK dynamic proxy on the publish hot path. */
    private final class LeasedPublisherChannel implements PublisherCallbackChannel, ChannelProxy {
        private final ConnectionStripe stripe;
        private final ChannelSlot slot;
        private final PublisherCallbackChannelImpl delegate;
        private final AtomicBoolean released = new AtomicBoolean(false);

        private LeasedPublisherChannel(ConnectionStripe stripe, ChannelSlot slot, PublisherCallbackChannelImpl delegate) {
            this.stripe = stripe;
            this.slot = slot;
            this.delegate = delegate;
        }

        private PublisherCallbackChannelImpl active() {
            if (released.get()) {
                throw new IllegalStateException("Attempted to use LeasedPublisherChannel after close()");
            }
            return delegate;
        }

        @Override public Channel getTargetChannel() { return delegate; }
        @Override public boolean isTransactional() { return false; }
        @Override public boolean isConfirmSelected() { return publisherConfirms; }
        @Override public boolean isPublisherConfirms() { return publisherConfirms; }
        @Override public String toString() { return "LeasedPublisherChannel[stripe=" + stripe.index + ", ch=" + delegate.getChannelNumber() + "]"; }

        @Override public void close() {
            if (released.compareAndSet(false, true)) {
                releaseSlot(stripe, slot, delegate);
            }
        }
        @Override public void close(int closeCode, String closeMessage) { close(); }

        // PublisherCallbackChannel
        @Override public void addListener(Listener listener) { active().addListener(listener); }
        @Override public Collection<PendingConfirm> expire(Listener listener, long cutoffTime) { return active().expire(listener, cutoffTime); }
        @Override public int getPendingConfirmsCount(Listener listener) { return active().getPendingConfirmsCount(listener); }
        @Override public int getPendingConfirmsCount() { return active().getPendingConfirmsCount(); }
        @Override public void addPendingConfirm(Listener listener, long seq, PendingConfirm pendingConfirm) { active().addPendingConfirm(listener, seq, pendingConfirm); }
        @Override public Channel getDelegate() { return active().getDelegate(); }
        @Override public void setAfterAckCallback(java.util.function.Consumer<Channel> callback) { active().setAfterAckCallback(callback); }

        // ShutdownNotifier
        @Override public void addShutdownListener(ShutdownListener listener) { active().addShutdownListener(listener); }
        @Override public void removeShutdownListener(ShutdownListener listener) { active().removeShutdownListener(listener); }
        @Override public ShutdownSignalException getCloseReason() { return active().getCloseReason(); }
        @Override public void notifyListeners() { active().notifyListeners(); }
        @Override public boolean isOpen() { return !released.get() && delegate.isOpen(); }

        // Channel hot path & full delegation
        @Override public int getChannelNumber() { return active().getChannelNumber(); }
        @Override public com.rabbitmq.client.Connection getConnection() { return active().getConnection(); }
        @Override public void abort() throws IOException { active().abort(); }
        @Override public void abort(int closeCode, String closeMessage) throws IOException { active().abort(closeCode, closeMessage); }
        @Override public void addReturnListener(ReturnListener listener) { active().addReturnListener(listener); }
        @Override public ReturnListener addReturnListener(ReturnCallback returnCallback) { return active().addReturnListener(returnCallback); }
        @Override public boolean removeReturnListener(ReturnListener listener) { return active().removeReturnListener(listener); }
        @Override public void clearReturnListeners() { active().clearReturnListeners(); }
        @Override public void addConfirmListener(ConfirmListener listener) { active().addConfirmListener(listener); }
        @Override public ConfirmListener addConfirmListener(ConfirmCallback ackCallback, ConfirmCallback nackCallback) { return active().addConfirmListener(ackCallback, nackCallback); }
        @Override public boolean removeConfirmListener(ConfirmListener listener) { return active().removeConfirmListener(listener); }
        @Override public void clearConfirmListeners() { active().clearConfirmListeners(); }
        @Override public Consumer getDefaultConsumer() { return active().getDefaultConsumer(); }
        @Override public void setDefaultConsumer(Consumer consumer) { active().setDefaultConsumer(consumer); }
        @Override public void basicQos(int prefetchSize, int prefetchCount, boolean global) throws IOException { active().basicQos(prefetchSize, prefetchCount, global); }
        @Override public void basicQos(int prefetchCount, boolean global) throws IOException { active().basicQos(prefetchCount, global); }
        @Override public void basicQos(int prefetchCount) throws IOException { active().basicQos(prefetchCount); }
        @Override public void basicPublish(String exchange, String routingKey, AMQP.BasicProperties props, byte[] body) throws IOException { active().basicPublish(exchange, routingKey, props, body); }
        @Override public void basicPublish(String exchange, String routingKey, boolean mandatory, AMQP.BasicProperties props, byte[] body) throws IOException { active().basicPublish(exchange, routingKey, mandatory, props, body); }
        @Override public void basicPublish(String exchange, String routingKey, boolean mandatory, boolean immediate, AMQP.BasicProperties props, byte[] body) throws IOException { active().basicPublish(exchange, routingKey, mandatory, immediate, props, body); }
        @Override public AMQP.Exchange.DeclareOk exchangeDeclare(String exchange, String type) throws IOException { return active().exchangeDeclare(exchange, type); }
        @Override public AMQP.Exchange.DeclareOk exchangeDeclare(String exchange, BuiltinExchangeType type) throws IOException { return active().exchangeDeclare(exchange, type); }
        @Override public AMQP.Exchange.DeclareOk exchangeDeclare(String exchange, String type, boolean durable) throws IOException { return active().exchangeDeclare(exchange, type, durable); }
        @Override public AMQP.Exchange.DeclareOk exchangeDeclare(String exchange, BuiltinExchangeType type, boolean durable) throws IOException { return active().exchangeDeclare(exchange, type, durable); }
        @Override public AMQP.Exchange.DeclareOk exchangeDeclare(String exchange, String type, boolean durable, boolean autoDelete, Map<String, Object> arguments) throws IOException { return active().exchangeDeclare(exchange, type, durable, autoDelete, arguments); }
        @Override public AMQP.Exchange.DeclareOk exchangeDeclare(String exchange, BuiltinExchangeType type, boolean durable, boolean autoDelete, Map<String, Object> arguments) throws IOException { return active().exchangeDeclare(exchange, type, durable, autoDelete, arguments); }
        @Override public AMQP.Exchange.DeclareOk exchangeDeclare(String exchange, String type, boolean durable, boolean autoDelete, boolean internal, Map<String, Object> arguments) throws IOException { return active().exchangeDeclare(exchange, type, durable, autoDelete, internal, arguments); }
        @Override public AMQP.Exchange.DeclareOk exchangeDeclare(String exchange, BuiltinExchangeType type, boolean durable, boolean autoDelete, boolean internal, Map<String, Object> arguments) throws IOException { return active().exchangeDeclare(exchange, type, durable, autoDelete, internal, arguments); }
        @Override public void exchangeDeclareNoWait(String exchange, String type, boolean durable, boolean autoDelete, boolean internal, Map<String, Object> arguments) throws IOException { active().exchangeDeclareNoWait(exchange, type, durable, autoDelete, internal, arguments); }
        @Override public void exchangeDeclareNoWait(String exchange, BuiltinExchangeType type, boolean durable, boolean autoDelete, boolean internal, Map<String, Object> arguments) throws IOException { active().exchangeDeclareNoWait(exchange, type, durable, autoDelete, internal, arguments); }
        @Override public AMQP.Exchange.DeclareOk exchangeDeclarePassive(String name) throws IOException { return active().exchangeDeclarePassive(name); }
        @Override public AMQP.Exchange.DeleteOk exchangeDelete(String exchange, boolean ifUnused) throws IOException { return active().exchangeDelete(exchange, ifUnused); }
        @Override public void exchangeDeleteNoWait(String exchange, boolean ifUnused) throws IOException { active().exchangeDeleteNoWait(exchange, ifUnused); }
        @Override public AMQP.Exchange.DeleteOk exchangeDelete(String exchange) throws IOException { return active().exchangeDelete(exchange); }
        @Override public AMQP.Exchange.BindOk exchangeBind(String destination, String source, String routingKey) throws IOException { return active().exchangeBind(destination, source, routingKey); }
        @Override public AMQP.Exchange.BindOk exchangeBind(String destination, String source, String routingKey, Map<String, Object> arguments) throws IOException { return active().exchangeBind(destination, source, routingKey, arguments); }
        @Override public void exchangeBindNoWait(String destination, String source, String routingKey, Map<String, Object> arguments) throws IOException { active().exchangeBindNoWait(destination, source, routingKey, arguments); }
        @Override public AMQP.Exchange.UnbindOk exchangeUnbind(String destination, String source, String routingKey) throws IOException { return active().exchangeUnbind(destination, source, routingKey); }
        @Override public AMQP.Exchange.UnbindOk exchangeUnbind(String destination, String source, String routingKey, Map<String, Object> arguments) throws IOException { return active().exchangeUnbind(destination, source, routingKey, arguments); }
        @Override public void exchangeUnbindNoWait(String destination, String source, String routingKey, Map<String, Object> arguments) throws IOException { active().exchangeUnbindNoWait(destination, source, routingKey, arguments); }
        @Override public AMQP.Queue.DeclareOk queueDeclare() throws IOException { return active().queueDeclare(); }
        @Override public AMQP.Queue.DeclareOk queueDeclare(String queue, boolean durable, boolean exclusive, boolean autoDelete, Map<String, Object> arguments) throws IOException { return active().queueDeclare(queue, durable, exclusive, autoDelete, arguments); }
        @Override public void queueDeclareNoWait(String queue, boolean durable, boolean exclusive, boolean autoDelete, Map<String, Object> arguments) throws IOException { active().queueDeclareNoWait(queue, durable, exclusive, autoDelete, arguments); }
        @Override public AMQP.Queue.DeclareOk queueDeclarePassive(String queue) throws IOException { return active().queueDeclarePassive(queue); }
        @Override public AMQP.Queue.DeleteOk queueDelete(String queue) throws IOException { return active().queueDelete(queue); }
        @Override public AMQP.Queue.DeleteOk queueDelete(String queue, boolean ifUnused, boolean ifEmpty) throws IOException { return active().queueDelete(queue, ifUnused, ifEmpty); }
        @Override public void queueDeleteNoWait(String queue, boolean ifUnused, boolean ifEmpty) throws IOException { active().queueDeleteNoWait(queue, ifUnused, ifEmpty); }
        @Override public AMQP.Queue.BindOk queueBind(String queue, String exchange, String routingKey) throws IOException { return active().queueBind(queue, exchange, routingKey); }
        @Override public AMQP.Queue.BindOk queueBind(String queue, String exchange, String routingKey, Map<String, Object> arguments) throws IOException { return active().queueBind(queue, exchange, routingKey, arguments); }
        @Override public void queueBindNoWait(String queue, String exchange, String routingKey, Map<String, Object> arguments) throws IOException { active().queueBindNoWait(queue, exchange, routingKey, arguments); }
        @Override public AMQP.Queue.UnbindOk queueUnbind(String queue, String exchange, String routingKey) throws IOException { return active().queueUnbind(queue, exchange, routingKey); }
        @Override public AMQP.Queue.UnbindOk queueUnbind(String queue, String exchange, String routingKey, Map<String, Object> arguments) throws IOException { return active().queueUnbind(queue, exchange, routingKey, arguments); }
        @Override public AMQP.Queue.PurgeOk queuePurge(String queue) throws IOException { return active().queuePurge(queue); }
        @Override public GetResponse basicGet(String queue, boolean autoAck) throws IOException { return active().basicGet(queue, autoAck); }
        @Override public void basicAck(long deliveryTag, boolean multiple) throws IOException { active().basicAck(deliveryTag, multiple); }
        @Override public void basicNack(long deliveryTag, boolean multiple, boolean requeue) throws IOException { active().basicNack(deliveryTag, multiple, requeue); }
        @Override public void basicReject(long deliveryTag, boolean requeue) throws IOException { active().basicReject(deliveryTag, requeue); }
        @Override public String basicConsume(String queue, Consumer callback) throws IOException { return active().basicConsume(queue, callback); }
        @Override public String basicConsume(String queue, DeliverCallback deliverCallback, CancelCallback cancelCallback) throws IOException { return active().basicConsume(queue, deliverCallback, cancelCallback); }
        @Override public String basicConsume(String queue, DeliverCallback deliverCallback, ConsumerShutdownSignalCallback shutdownSignalCallback) throws IOException { return active().basicConsume(queue, deliverCallback, shutdownSignalCallback); }
        @Override public String basicConsume(String queue, DeliverCallback deliverCallback, CancelCallback cancelCallback, ConsumerShutdownSignalCallback shutdownSignalCallback) throws IOException { return active().basicConsume(queue, deliverCallback, cancelCallback, shutdownSignalCallback); }
        @Override public String basicConsume(String queue, boolean autoAck, Consumer callback) throws IOException { return active().basicConsume(queue, autoAck, callback); }
        @Override public String basicConsume(String queue, boolean autoAck, DeliverCallback deliverCallback, CancelCallback cancelCallback) throws IOException { return active().basicConsume(queue, autoAck, deliverCallback, cancelCallback); }
        @Override public String basicConsume(String queue, boolean autoAck, DeliverCallback deliverCallback, ConsumerShutdownSignalCallback shutdownSignalCallback) throws IOException { return active().basicConsume(queue, autoAck, deliverCallback, shutdownSignalCallback); }
        @Override public String basicConsume(String queue, boolean autoAck, DeliverCallback deliverCallback, CancelCallback cancelCallback, ConsumerShutdownSignalCallback shutdownSignalCallback) throws IOException { return active().basicConsume(queue, autoAck, deliverCallback, cancelCallback, shutdownSignalCallback); }
        @Override public String basicConsume(String queue, boolean autoAck, Map<String, Object> arguments, Consumer callback) throws IOException { return active().basicConsume(queue, autoAck, arguments, callback); }
        @Override public String basicConsume(String queue, boolean autoAck, Map<String, Object> arguments, DeliverCallback deliverCallback, CancelCallback cancelCallback) throws IOException { return active().basicConsume(queue, autoAck, arguments, deliverCallback, cancelCallback); }
        @Override public String basicConsume(String queue, boolean autoAck, Map<String, Object> arguments, DeliverCallback deliverCallback, ConsumerShutdownSignalCallback shutdownSignalCallback) throws IOException { return active().basicConsume(queue, autoAck, arguments, deliverCallback, shutdownSignalCallback); }
        @Override public String basicConsume(String queue, boolean autoAck, Map<String, Object> arguments, DeliverCallback deliverCallback, CancelCallback cancelCallback, ConsumerShutdownSignalCallback shutdownSignalCallback) throws IOException { return active().basicConsume(queue, autoAck, arguments, deliverCallback, cancelCallback, shutdownSignalCallback); }
        @Override public String basicConsume(String queue, boolean autoAck, String consumerTag, Consumer callback) throws IOException { return active().basicConsume(queue, autoAck, consumerTag, callback); }
        @Override public String basicConsume(String queue, boolean autoAck, String consumerTag, DeliverCallback deliverCallback, CancelCallback cancelCallback) throws IOException { return active().basicConsume(queue, autoAck, consumerTag, deliverCallback, cancelCallback); }
        @Override public String basicConsume(String queue, boolean autoAck, String consumerTag, DeliverCallback deliverCallback, ConsumerShutdownSignalCallback shutdownSignalCallback) throws IOException { return active().basicConsume(queue, autoAck, consumerTag, deliverCallback, shutdownSignalCallback); }
        @Override public String basicConsume(String queue, boolean autoAck, String consumerTag, DeliverCallback deliverCallback, CancelCallback cancelCallback, ConsumerShutdownSignalCallback shutdownSignalCallback) throws IOException { return active().basicConsume(queue, autoAck, consumerTag, deliverCallback, cancelCallback, shutdownSignalCallback); }
        @Override public String basicConsume(String queue, boolean autoAck, String consumerTag, boolean noLocal, boolean exclusive, Map<String, Object> arguments, Consumer callback) throws IOException { return active().basicConsume(queue, autoAck, consumerTag, noLocal, exclusive, arguments, callback); }
        @Override public String basicConsume(String queue, boolean autoAck, String consumerTag, boolean noLocal, boolean exclusive, Map<String, Object> arguments, DeliverCallback deliverCallback, CancelCallback cancelCallback) throws IOException { return active().basicConsume(queue, autoAck, consumerTag, noLocal, exclusive, arguments, deliverCallback, cancelCallback); }
        @Override public String basicConsume(String queue, boolean autoAck, String consumerTag, boolean noLocal, boolean exclusive, Map<String, Object> arguments, DeliverCallback deliverCallback, ConsumerShutdownSignalCallback shutdownSignalCallback) throws IOException { return active().basicConsume(queue, autoAck, consumerTag, noLocal, exclusive, arguments, deliverCallback, shutdownSignalCallback); }
        @Override public String basicConsume(String queue, boolean autoAck, String consumerTag, boolean noLocal, boolean exclusive, Map<String, Object> arguments, DeliverCallback deliverCallback, CancelCallback cancelCallback, ConsumerShutdownSignalCallback shutdownSignalCallback) throws IOException { return active().basicConsume(queue, autoAck, consumerTag, noLocal, exclusive, arguments, deliverCallback, cancelCallback, shutdownSignalCallback); }
        @Override public void basicCancel(String consumerTag) throws IOException { active().basicCancel(consumerTag); }
        @Override public AMQP.Basic.RecoverOk basicRecover() throws IOException { return active().basicRecover(); }
        @Override public AMQP.Basic.RecoverOk basicRecover(boolean requeue) throws IOException { return active().basicRecover(requeue); }
        @Override public AMQP.Tx.SelectOk txSelect() throws IOException { return active().txSelect(); }
        @Override public AMQP.Tx.CommitOk txCommit() throws IOException { return active().txCommit(); }
        @Override public AMQP.Tx.RollbackOk txRollback() throws IOException { return active().txRollback(); }
        @Override public AMQP.Confirm.SelectOk confirmSelect() throws IOException { return active().confirmSelect(); }
        @Override public long getNextPublishSeqNo() { return active().getNextPublishSeqNo(); }
        @Override public boolean waitForConfirms() throws InterruptedException { return active().waitForConfirms(); }
        @Override public boolean waitForConfirms(long timeout) throws InterruptedException, TimeoutException { return active().waitForConfirms(timeout); }
        @Override public void waitForConfirmsOrDie() throws IOException, InterruptedException { active().waitForConfirmsOrDie(); }
        @Override public void waitForConfirmsOrDie(long timeout) throws IOException, InterruptedException, TimeoutException { active().waitForConfirmsOrDie(timeout); }
        @Override public void asyncRpc(Method method) throws IOException { active().asyncRpc(method); }
        @Override public Command rpc(Method method) throws IOException { return active().rpc(method); }
        @Override public long messageCount(String queue) throws IOException { return active().messageCount(queue); }
        @Override public long consumerCount(String queue) throws IOException { return active().consumerCount(queue); }
        @Override public CompletableFuture<Command> asyncCompletableRpc(Method method) throws IOException { return active().asyncCompletableRpc(method); }
    }

    private final class StripedConnectionFacade implements Connection {
        @Override
        public Channel createChannel(boolean transactional) throws AmqpException {
            if (transactional) {
                return delegateFactory.createConnection().createChannel(true);
            }
            return acquirePublisherChannel();
        }

        @Override
        public void close() throws AmqpException {
            // No-op: underlying connections are pooled and closed in destroy()
        }

        @Override
        public boolean isOpen() {
            return !closed.get();
        }

        @Override
        public int getLocalPort() {
            return 0;
        }

        @Override
        public com.rabbitmq.client.Connection getDelegate() {
            return null;
        }

        @Override
        public void addBlockedListener(com.rabbitmq.client.BlockedListener listener) {
            // Managed per underlying connection stripe
        }

        @Override
        public boolean removeBlockedListener(com.rabbitmq.client.BlockedListener listener) {
            return false;
        }
    }
}
