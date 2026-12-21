package com.ripple;

import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.*;
import org.springframework.context.annotation.Bean;

import java.util.List;
import java.util.concurrent.TimeUnit;

@AutoConfiguration(
        afterName =
                "org.springframework.boot.actuate.autoconfigure.metrics.CompositeMeterRegistryAutoConfiguration")
@ConditionalOnClass(MeterRegistry.class)
@ConditionalOnBean(MeterRegistry.class)
@ConditionalOnProperty(name = "ripple.enabled", matchIfMissing = true)
public class RippleMetricsConfiguration {
    record GroupLabel(String group, String mode) {
        static GroupLabel of(String name) {
            String prefix = "@broadcast:";
            if (!name.startsWith(prefix)) {
                return new GroupLabel(name, name.isEmpty() ? "none" : "cluster");
            }
            int separator = name.indexOf(':', prefix.length());
            if (separator > prefix.length()) {
                try {
                    int length = Integer.parseInt(name, prefix.length(), separator, 10);
                    int start = separator + 1;
                    if (length > 0 && length < name.length() - start
                            && name.charAt(start + length) == ':') {
                        return new GroupLabel(name.substring(start, start + length), "broadcast");
                    }
                } catch (NumberFormatException ignored) {
                    // Never expose an unrecognized instance identifier.
                }
            }
            return new GroupLabel("unknown", "broadcast");
        }
    }

    @Bean(initMethod = "start", destroyMethod = "close")
    @ConditionalOnProperty(name = "ripple.metrics.backlog-enabled", havingValue = "true")
    BacklogMetrics rippleBacklogMetrics(DefaultBroker broker, MeterRegistry registry, RippleSettings settings) {
        return new BacklogMetrics(broker, registry, settings.metricsInterval(), settings.maxChecks());
    }

    @Bean(destroyMethod = "close")
    AutoCloseable rippleFlowMetrics(DefaultBroker broker, MeterRegistry registry) {
        FlowControl flow = broker.flow();
        List<Meter> meters = List.of(
                FunctionCounter.builder("ripple.flow.rejected", flow, FlowControl::rejectedWrites).register(registry),
                FunctionCounter.builder("ripple.flow.deferred", flow, FlowControl::deferredClaims).register(registry),
                Gauge.builder("ripple.flow.async", flow, FlowControl::asyncInFlight).register(registry),
                Gauge.builder("ripple.flow.storage", flow, FlowControl::storageInFlight).register(registry),
                Gauge.builder("ripple.flow.circuit", flow, f -> f.writeCircuitOpen() ? 1 : 0)
                        .tag("operation", "write").register(registry),
                Gauge.builder("ripple.flow.circuit", flow, f -> f.readCircuitOpen() ? 1 : 0)
                        .tag("operation", "claim").register(registry));
        return () -> meters.forEach(registry::remove);
    }

    @Bean
    RippleObserver rippleMetrics(MeterRegistry registry) {
        return event -> {
            GroupLabel label = GroupLabel.of(event.group());
            String[] tags = {"action", event.action(), "topic", event.topic(),
                    "group", label.group(), "mode", label.mode()};
            registry.counter("ripple.events", tags).increment();
            if (event.action().startsWith("CHECK_")) {
                registry.timer("ripple.transaction.check", tags)
                        .record(event.elapsedNanos(), TimeUnit.NANOSECONDS);
            }
            switch (event.action()) {
                case "ACK",
                     "SKIP",
                     "SKIP_ERROR",
                     "DEAD",
                     "RETRY",
                     "LEASE_LOST",
                     "ACK_ERROR",
                     "DEAD_ERROR",
                     "RETRY_ERROR" -> registry.timer("ripple.delivery", tags)
                        .record(event.elapsedNanos(), TimeUnit.NANOSECONDS);
            }
        };
    }
}
