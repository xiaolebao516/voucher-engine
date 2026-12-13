package com.engine.voucher.config;

import com.rabbitmq.client.AlreadyClosedException;
import com.rabbitmq.client.Channel;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.AmqpIOException;
import org.springframework.amqp.AmqpTimeoutException;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.ChannelProxy;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.connection.ConnectionListener;
import org.springframework.amqp.rabbit.connection.PublisherCallbackChannel;
import org.springframework.amqp.rabbit.connection.PublisherCallbackChannelImpl;
import org.springframework.amqp.rabbit.connection.RabbitUtils;
import org.springframework.amqp.rabbit.support.RabbitExceptionTranslator;
import org.springframework.beans.factory.DisposableBean;

import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Striped, long-lived confirm-mode publisher ConnectionFactory for RabbitTemplate.
 *
 * Why this exists:
 * Under publisher-confirm-type=correlated, Spring AMQP's default CachingConnectionFactory
 * refuses to return a channel to its cache whenever pendingConfirms > 0, instead holding
 * the channel in channelsAwaitingAcks and submitting waitForConfirms(5000) to an unbounded
 * cached thread pool. Under sustained high QPS or brief broker confirm latency spikes, this
 * causes severe channel open/close RPC storms, unbounded thread growth, and single-connection
 * SocketFrameHandler.writeFrame contention.
 *
 * This factory keeps a fixed set of dedicated publisher TCP connections (default 4) with a
 * fixed set of long-lived PublisherCallbackChannelImpl channels per connection (default 8,
 * total 32). Each publish exclusively leases one channel for the microsecond-scale
 * setupConfirm() + basicPublish() critical section (preserving strict AMQP deliveryTag
 * ordering) and immediately returns the channel to the pool without closing or spawning
 * per-message waitForConfirms tasks. Broker ACK/NACK/Return callbacks remain 100% intact
 * via PublisherCallbackChannelImpl on a bounded callback executor.
 */
@Slf4j
public class StripedPublisherConnectionFactory implements ConnectionFactory, DisposableBean {

    private static final Class<?>[] LEASED_INTERFACES = new Class<?>[]{
            PublisherCallbackChannel.class,
            ChannelProxy.class
    };

    private final CachingConnectionFactory delegateFactory;
    private final com.rabbitmq.client.ConnectionFactory rawFactory;
    private final boolean publisherConfirms;
    private final boolean publisherReturns;
    private final long checkoutTimeoutMs;
    private final ConnectionStripe[] stripes;
    private final ExecutorService confirmCallbackExecutor;
    private final AtomicInteger roundRobin = new AtomicInteger(0);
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
        int start = Math.floorMod(roundRobin.getAndIncrement(), stripes.length);
        // Fast path: non-blocking scan across all connection stripes
        for (int offset = 0; offset < stripes.length; offset++) {
            ConnectionStripe stripe = stripes[(start + offset) % stripes.length];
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
            return (Channel) Proxy.newProxyInstance(
                    StripedPublisherConnectionFactory.class.getClassLoader(),
                    LEASED_INTERFACES,
                    new LeasedChannelHandler(stripe, slot, ch)
            );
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

    private final class LeasedChannelHandler implements InvocationHandler {
        private final ConnectionStripe stripe;
        private final ChannelSlot slot;
        private final PublisherCallbackChannelImpl delegate;
        private final AtomicBoolean released = new AtomicBoolean(false);

        private LeasedChannelHandler(ConnectionStripe stripe, ChannelSlot slot, PublisherCallbackChannelImpl delegate) {
            this.stripe = stripe;
            this.slot = slot;
            this.delegate = delegate;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            String name = method.getName();
            if ("equals".equals(name) && method.getParameterCount() == 1) {
                return proxy == args[0];
            }
            if ("hashCode".equals(name) && method.getParameterCount() == 0) {
                return System.identityHashCode(proxy);
            }
            if ("toString".equals(name) && method.getParameterCount() == 0) {
                return "LeasedPublisherChannel[stripe=" + stripe.index + ", ch=" + delegate.getChannelNumber() + "]";
            }
            if ("getTargetChannel".equals(name) && method.getParameterCount() == 0) {
                return delegate;
            }
            if ("isTransactional".equals(name) && method.getParameterCount() == 0) {
                return Boolean.FALSE;
            }
            if ("isConfirmSelected".equals(name) && method.getParameterCount() == 0) {
                return publisherConfirms;
            }
            if ("isPublisherConfirms".equals(name) && method.getParameterCount() == 0) {
                return publisherConfirms;
            }
            if ("close".equals(name)) {
                if (released.compareAndSet(false, true)) {
                    releaseSlot(stripe, slot, delegate);
                }
                return null;
            }
            if (released.get()) {
                throw new IllegalStateException("Attempted to use LeasedPublisherChannel after close()");
            }
            try {
                return method.invoke(delegate, args);
            } catch (InvocationTargetException e) {
                throw e.getTargetException();
            }
        }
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
