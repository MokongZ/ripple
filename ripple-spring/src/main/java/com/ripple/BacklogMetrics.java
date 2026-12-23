package com.ripple;

import com.ripple.RippleMetricsConfiguration.GroupLabel;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Database reads run on a dedicated thread, never on the metrics scrape thread. */
final class BacklogMetrics implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(BacklogMetrics.class.getName());

    private static final class Key {
        private final String topic;
        private final GroupLabel label;
        private final String state;

        Key(String topic, GroupLabel label, String state) {
            this.topic = topic;
            this.label = label;
            this.state = state;
        }

        String topic() {
            return topic;
        }

        GroupLabel label() {
            return label;
        }

        String state() {
            return state;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Key)) {
                return false;
            }
            Key that = (Key) o;
            return Objects.equals(topic, that.topic)
                    && Objects.equals(label, that.label)
                    && Objects.equals(state, that.state);
        }

        @Override
        public int hashCode() {
            return Objects.hash(topic, label, state);
        }
    }

    private static final class Sample {
        private final AtomicLong value;
        private final Gauge gauge;

        Sample(AtomicLong value, Gauge gauge) {
            this.value = value;
            this.gauge = gauge;
        }

        AtomicLong value() {
            return value;
        }

        Gauge gauge() {
            return gauge;
        }
    }

    private final Map<Key, Sample> samples = new HashMap<>();
    private final DefaultBroker broker;
    private final MeterRegistry registry;
    private final long interval;
    private final ScheduledExecutorService scheduler;
    private final AtomicLong lastSuccess = new AtomicLong();
    private final Gauge timestamp;
    private final Counter errors;
    private final TransactionMetrics transactions;
    private boolean closed;

    BacklogMetrics(DefaultBroker broker, MeterRegistry registry, long interval, int maxChecks) {
        if (interval < 1) {
            throw new RippleArgumentException(
                    RippleFailure.Code.CONFIGURATION,
                    "ripple.metrics.interval-millis must be positive");
        }
        this.broker = broker;
        this.registry = registry;
        this.interval = interval;
        transactions = new TransactionMetrics(registry, maxChecks);
        timestamp = Gauge.builder("ripple.backlog.last.success", lastSuccess, AtomicLong::get)
                .baseUnit("seconds")
                .register(registry);
        errors = registry.counter("ripple.backlog.errors");
        scheduler = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "ripple-backlog");
            thread.setDaemon(true);
            return thread;
        });
    }

    public void start() {
        scheduler.scheduleWithFixedDelay(this::refresh, interval, interval, TimeUnit.MILLISECONDS);
    }

    void refresh() {
        try {
            Map<Key, Long> next = new HashMap<>();
            for (String topic : broker.subscribedTopics()) {
                for (RippleAdmin.Group group : broker.storage().admin().groups(topic)) {
                    GroupLabel label = GroupLabel.of(group.name());
                    next.merge(
                            new Key(topic, label, "pending"),
                            group.backlog() - group.dead(),
                            Long::sum);
                    next.merge(new Key(topic, label, "dead"), group.dead(), Long::sum);
                }
            }
            transactions.sample(broker.storage());
            publish(next);
        } catch (RuntimeException failure) {
            errors.increment();
            LOG.log(Level.WARNING, "Backlog sampling failed", failure);
        }
    }

    private synchronized void publish(Map<Key, Long> next) {
        if (closed) {
            return;
        }
        next.forEach((key, value) -> {
            Sample sample = samples.computeIfAbsent(key, k -> {
                AtomicLong count = new AtomicLong(value);
                Gauge gauge = Gauge.builder("ripple.backlog", count, AtomicLong::get)
                        .tags(
                                "topic", k.topic(),
                                "group", k.label().group(),
                                "mode", k.label().mode(),
                                "state", k.state())
                        .register(registry);
                return new Sample(count, gauge);
            });
            sample.value().set(value);
        });
        samples.entrySet().removeIf(entry -> {
            if (next.containsKey(entry.getKey())) {
                return false;
            }
            registry.remove(entry.getValue().gauge());
            return true;
        });
        lastSuccess.set(System.currentTimeMillis() / 1000);
    }

    @Override
    public synchronized void close() {
        closed = true;
        scheduler.shutdownNow();
        samples.values().forEach(sample -> registry.remove(sample.gauge()));
        samples.clear();
        transactions.close();
        registry.remove(timestamp);
        registry.remove(errors);
    }
}
