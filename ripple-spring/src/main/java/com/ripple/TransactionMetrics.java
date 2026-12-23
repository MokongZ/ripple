package com.ripple;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

import java.util.Arrays;
import java.util.List;

final class TransactionMetrics implements AutoCloseable {
    private final MeterRegistry registry;
    private final List<Gauge> gauges;
    private final int maxChecks;
    private volatile MessageTransactions.Summary snapshot =
            new MessageTransactions.Summary(0, 0, 0);

    TransactionMetrics(MeterRegistry registry, int maxChecks) {
        this.registry = registry;
        this.maxChecks = maxChecks;
        gauges = Arrays.asList(
                Gauge.builder("ripple.transaction.prepared", this, m -> m.snapshot.prepared())
                        .register(registry),
                Gauge.builder("ripple.transaction.exhausted", this, m -> m.snapshot.exhausted())
                        .register(registry),
                Gauge.builder(
                                "ripple.transaction.oldest",
                                this,
                                m -> m.snapshot.oldestMillis() / 1000.0)
                        .baseUnit("seconds")
                        .register(registry));
    }

    void sample(StorageEngine storage) {
        try {
            snapshot = storage.transactions().summary(maxChecks);
        } catch (UnsupportedOperationException unsupported) {
            // Third-party engines may only implement delivery metrics.
            close();
        }
    }

    public void close() {
        gauges.forEach(registry::remove);
    }
}
