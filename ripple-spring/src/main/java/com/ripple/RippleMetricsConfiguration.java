package com.ripple;

import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

@AutoConfiguration(
        afterName =
                "org.springframework.boot.actuate.autoconfigure.metrics.CompositeMeterRegistryAutoConfiguration")
@ConditionalOnClass(MeterRegistry.class)
@ConditionalOnBean(MeterRegistry.class)
@ConditionalOnProperty(name = "ripple.enabled", matchIfMissing = true)
public class RippleMetricsConfiguration {
    static final class GroupLabel {
        private final String group;
        private final String mode;

        GroupLabel(String group, String mode) {
            this.group = group;
            this.mode = mode;
        }

        String group() {
            return group;
        }

        String mode() {
            return mode;
        }

        static GroupLabel of(String name) {
            String prefix = "@broadcast:";
            if (!name.startsWith(prefix)) {
                return new GroupLabel(name, name.isEmpty() ? "none" : "cluster");
            }
            int separator = name.indexOf(':', prefix.length());
            if (separator > prefix.length()) {
                try {
                    int length = Integer.parseInt(name.substring(prefix.length(), separator), 10);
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

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof GroupLabel)) {
                return false;
            }
            GroupLabel that = (GroupLabel) o;
            return Objects.equals(group, that.group) && Objects.equals(mode, that.mode);
        }

        @Override
        public int hashCode() {
            return Objects.hash(group, mode);
        }
    }

    @Bean(initMethod = "start", destroyMethod = "close")
    @ConditionalOnProperty(name = "ripple.metrics.backlog-enabled", havingValue = "true")
    BacklogMetrics rippleBacklogMetrics(
            DefaultBroker broker, MeterRegistry registry, RippleSettings settings) {
        return new BacklogMetrics(broker, registry, settings.metricsInterval(), settings.maxChecks());
    }

    @Bean(destroyMethod = "close")
    AutoCloseable rippleFlowMetrics(DefaultBroker broker, MeterRegistry registry) {
        FlowControl flow = broker.flow();
        List<Meter> meters = Arrays.asList(
                FunctionCounter.builder("ripple.flow.rejected", flow, FlowControl::rejectedWrites)
                        .register(registry),
                FunctionCounter.builder("ripple.flow.deferred", flow, FlowControl::deferredClaims)
                        .register(registry),
                Gauge.builder("ripple.flow.async", flow, FlowControl::asyncInFlight)
                        .register(registry),
                Gauge.builder("ripple.flow.storage", flow, FlowControl::storageInFlight)
                        .register(registry),
                Gauge.builder("ripple.flow.circuit", flow, f -> f.writeCircuitOpen() ? 1 : 0)
                        .tag("operation", "write")
                        .register(registry),
                Gauge.builder("ripple.flow.circuit", flow, f -> f.readCircuitOpen() ? 1 : 0)
                        .tag("operation", "claim")
                        .register(registry));
        return () -> meters.forEach(registry::remove);
    }

    @Bean
    RippleObserver rippleMetrics(MeterRegistry registry) {
        return event -> {
            GroupLabel label = GroupLabel.of(event.group());
            String[] tags = {
                    "action", event.action(),
                    "topic", event.topic(),
                    "group", label.group(),
                    "mode", label.mode()
            };
            registry.counter("ripple.events", tags).increment();
            if (event.action().startsWith("CHECK_")) {
                registry.timer("ripple.transaction.check", tags)
                        .record(event.elapsedNanos(), TimeUnit.NANOSECONDS);
            }
            switch (event.action()) {
                case "ACK":
                case "SKIP":
                case "SKIP_ERROR":
                case "DEAD":
                case "RETRY":
                case "LEASE_LOST":
                case "ACK_ERROR":
                case "DEAD_ERROR":
                case "RETRY_ERROR":
                    registry.timer("ripple.delivery", tags)
                            .record(event.elapsedNanos(), TimeUnit.NANOSECONDS);
                    break;
                default:
                    break;
            }
        };
    }
}
