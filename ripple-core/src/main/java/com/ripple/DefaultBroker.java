package com.ripple;

import com.ripple.api.*;

import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/** DefaultBroker lifecycle, scoped to one runtime instead of global SPI state. */
public final class DefaultBroker implements LifeCycle, AutoCloseable {
    private final StorageEngine storage;
    private final String instance;
    private final int maxBytes;
    private final RippleAdmin.Rule rule;
    private final BrokerObservers events = new BrokerObservers();
    private final FlowControl flow;
    private final BrokerRuntime runtime;
    private final ProducerDispatch producer;
    private volatile boolean closed;
    public DefaultBroker(StorageEngine storage) {
        this(storage, "", 4 * 1024 * 1024, false, 0);
    }

    public DefaultBroker(
            StorageEngine storage,
            String instance,
            int maxBytes,
            boolean notifications,
            long retention) {
        this(storage, instance, maxBytes, notifications, retention, RippleAdmin.Rule.FULL);
    }

    public DefaultBroker(
            StorageEngine storage,
            String instance,
            int maxBytes,
            boolean notifications,
            long retention,
            RippleAdmin.Rule rule) {
        this(
                storage,
                instance,
                maxBytes,
                notifications,
                retention,
                rule,
                BrokerTiming.DEFAULT);
    }

    public DefaultBroker(
            StorageEngine storage,
            String instance,
            int maxBytes,
            boolean notifications,
            long retention,
            RippleAdmin.Rule rule,
            BrokerTiming timing) {
        this(storage, instance, maxBytes, notifications, retention, rule, timing, 0);
    }

    public DefaultBroker(
            StorageEngine storage,
            String instance,
            int maxBytes,
            boolean notifications,
            long retention,
            RippleAdmin.Rule rule,
            BrokerTiming timing,
            int maxInFlight) {
        this(storage, instance, maxBytes, notifications, retention, rule, timing, maxInFlight, SendPolicy.DEFAULT);
    }

    public DefaultBroker(StorageEngine storage, String instance, int maxBytes, boolean notifications,
                         long retention, RippleAdmin.Rule rule, BrokerTiming timing, int maxInFlight,
                         SendPolicy policy) {
        this(storage, instance, maxBytes, notifications, retention, rule, timing, maxInFlight,
                policy, FlowPolicy.UNLIMITED);
    }

    public DefaultBroker(StorageEngine storage, String instance, int maxBytes, boolean notifications,
                         long retention, RippleAdmin.Rule rule, BrokerTiming timing, int maxInFlight,
                         SendPolicy policy, FlowPolicy limits) {
        flow = new FlowControl(Objects.requireNonNull(limits), storage);
        producer = new ProducerDispatch(Objects.requireNonNull(policy));
        if (maxInFlight < 0) {
            throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "Negative maxInFlight");
        }
        this.rule = Objects.requireNonNull(rule);
        this.storage = Objects.requireNonNull(storage);
        this.instance = Objects.requireNonNull(instance);
        if (maxBytes <= 0 || retention < 0) {
            throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "Invalid broker limits");
        }
        this.maxBytes = maxBytes;
        runtime = new BrokerRuntime(storage, instance, notifications, retention,
                Objects.requireNonNull(timing), maxInFlight, flow);
    }

    public FlowControl flow() {
        return flow;
    }

    public int resize(String topic, String group, int threads) {
        return runtime.resize(topic, group, threads);
    }

    public AutoCloseable observe(RippleObserver observer) {
        return events.register(observer);
    }

    public StorageEngine storage() {
        return storage;
    }

    public RippleAdmin.Rule rule() {
        return rule;
    }

    public UUID send(Message message) {
        long start = System.nanoTime();
        try {
            message = RippleTrace.inherit(message);
            validateWrite(message);
            Message snapshot = message;
            Map<String, Integer> counts = flow.admit(Collections.singletonList(snapshot));
            UUID id = producer.send(storage, snapshot.businessKey() != null,
                    () -> flow.write(counts, () -> storage.append(snapshot)));
            events.emit("APPEND", message, "", id, 0, start, null);
            return id;
        } catch (RuntimeException failure) {
            if (message != null) {
                events.emit("APPEND_ERROR", message, "", null, 0, start, failure);
            }
            throw failure;
        }
    }

    public List<UUID> sendBatch(List<Message> input) {
        List<Message> batch = input.stream().map(RippleTrace::inherit).collect(Collectors.toList());
        if (batch.isEmpty()) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Empty batch");
        }
        long start = System.nanoTime();
        try {
            batch.forEach(this::validateWrite);
            Map<String, Integer> counts = flow.admit(batch);
            List<UUID> ids = producer.send(storage, batch.stream().allMatch(m -> m.businessKey() != null),
                    () -> flow.write(counts, () -> storage.appendBatch(batch)));
            for (int i = 0; i < batch.size(); i++) {
                events.emit("APPEND", batch.get(i), "", ids.get(i), 0, start, null);
            }
            return ids;
        } catch (RuntimeException failure) {
            for (Message m : batch) {
                events.emit("APPEND_ERROR", m, "", null, 0, start, failure);
            }
            throw failure;
        }
    }

    void validateWrite(Message message) {
        checkWrite();
        if (message.payload().getBytes(StandardCharsets.UTF_8).length > maxBytes) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Payload exceeds " + maxBytes + " bytes");
        }
    }

    void checkRead() {
        if (closed) {
            throw new RippleException(RippleFailure.Code.BROKER_CLOSED, "Broker closed");
        }
        if (rule == RippleAdmin.Rule.WRITE || rule == RippleAdmin.Rule.DENY) {
            throw new RippleException(RippleFailure.Code.ACCESS_DENIED, "Broker read disabled");
        }
    }

    void checkWrite() {
        if (rule == RippleAdmin.Rule.READ || rule == RippleAdmin.Rule.DENY) {
            throw new RippleException(RippleFailure.Code.ACCESS_DENIED, "Broker write disabled");
        }
        if (closed) {
            throw new RippleException(RippleFailure.Code.BROKER_CLOSED, "Broker closed");
        }
    }

    public Set<String> subscribedTopics() {
        return runtime.subscribedTopics();
    }

    void reportCheck(MessageTransactions.Check check, String outcome, long start, Throwable error) {
        events.emit("CHECK_" + outcome, check.message(), "", check.transactionId(),
                check.attempt(), start, error);
    }

    public Set<String> getSubGroups() {
        return runtime.getSubGroups();
    }

    @Override
    public synchronized void start() {
        if (closed) {
            throw new RippleException(RippleFailure.Code.BROKER_CLOSED, "Broker closed");
        }
        runtime.start();
    }

    public String groupKey(String group, GroupType mode) {
        return Objects.requireNonNull(mode) == GroupType.BROADCASTING
                ? RippleAdmin.broadcast(group, instance)
                : group;
    }

    public synchronized Subscription subscribe(
            String topic,
            String group,
            GroupType mode,
            int threads,
            Duration lease,
            Duration delay,
            int retries,
            Consumer<StorageEngine.Delivery> handler) {
        return subscribe(
                topic, group, mode, threads, lease, RetryPolicy.fixed(delay), retries, handler);
    }

    public synchronized Subscription subscribe(
            String topic,
            String group,
            GroupType mode,
            int threads,
            Duration lease,
            RetryPolicy policy,
            int retries,
            Consumer<StorageEngine.Delivery> handler) {
        if (threads < 1 || group == null || RippleStrings.isBlank(group)
                || topic == null || RippleStrings.isBlank(topic)) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Invalid subscription");
        }
        if (rule == RippleAdmin.Rule.WRITE || rule == RippleAdmin.Rule.DENY) {
            throw new RippleException(RippleFailure.Code.ACCESS_DENIED, "Broker read disabled");
        }
        start();
        String key = groupKey(group, mode);
        RippleWorker worker =
                new RippleWorker(
                        storage, topic, key, lease, policy, handler, retries, runtime.timers(), events);
        return new Subscription(runtime.attach(worker, threads));
    }

    @Override
    public synchronized void stop() {
        runtime.stop();
    }

    @Override
    public synchronized void close() {
        closed = true;
        producer.close();
        stop();
    }

    public final class Subscription implements AutoCloseable {
        private final BrokerRuntime.Subscription delegate;

        private Subscription(BrokerRuntime.Subscription delegate) {
            this.delegate = delegate;
        }

        public int concurrency() {
            return delegate.pool.concurrency();
        }

        public void resize(int threads) {
            if (!delegate.pool.resize(threads)) {
                throw new IllegalStateException("Subscription closed");
            }
        }

        public boolean isRunning() {
            return delegate.isRunning();
        }

        @Override
        public void close() {
            delegate.close();
        }
    }
}
