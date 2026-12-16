package com.ripple;

import io.micrometer.core.instrument.MeterRegistry;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.*;
import org.springframework.context.annotation.Bean;

import java.util.concurrent.TimeUnit;

@AutoConfiguration(
        afterName =
                "org.springframework.boot.actuate.autoconfigure.metrics.CompositeMeterRegistryAutoConfiguration")
@ConditionalOnClass(MeterRegistry.class)
@ConditionalOnBean(MeterRegistry.class)
@ConditionalOnProperty(name = "ripple.enabled", matchIfMissing = true)
public class RippleMetricsConfiguration {
    @Bean
    RippleObserver rippleMetrics(MeterRegistry registry) {
        return event -> {
            String group = event.group();
            if (group.startsWith("@broadcast:")) {
                group = "broadcast";
            }
            String[] tags = {"action", event.action(), "topic", event.topic(), "group", group};
            registry.counter("ripple.events", tags).increment();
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
