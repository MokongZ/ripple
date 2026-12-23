package com.ripple;

import static org.junit.jupiter.api.Assertions.*;

import com.ripple.api.GroupType;

import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

class ObservabilityTest {
    private ApplicationContextRunner context(Path dir) {
        return new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        RippleAutoConfiguration.class, RippleMetricsConfiguration.class))
                .withBean(PrometheusMeterRegistry.class,
                        () -> new PrometheusMeterRegistry(PrometheusConfig.DEFAULT))
                .withPropertyValues("ripple.storage.type=file",
                        "ripple.storage.path=" + dir.resolve("metrics.db"));
    }

    @Test
    void scrapeBacklogWithoutExposingIdentifiers(@TempDir Path dir) {
        context(dir).withPropertyValues("ripple.metrics.backlog-enabled=true",
                "ripple.metrics.interval-millis=50").run(ctx -> {
            DefaultBroker broker = ctx.getBean(DefaultBroker.class);
            PrometheusMeterRegistry registry = ctx.getBean(PrometheusMeterRegistry.class);
            DefaultBroker.Subscription subscription = broker.subscribe("orders", "billing",
                    GroupType.CLUSTER, 1, Duration.ofSeconds(5), Duration.ZERO, 0,
                    delivery -> {
                        throw new IllegalStateException("reject");
                    });
            broker.storage().transactions().prepare(new Message("pending", "hidden"),
                    Duration.ofSeconds(30));
            UUID id = broker.send(new Message("orders", "private-body").header("traceId", "secret-id"));
            broker.send(new Message("orders", "later").at(Instant.now().plusSeconds(600)));
            Awaitility.await().untilAsserted(() -> {
                for (String state : Arrays.asList("dead", "pending")) {
                    assertEquals(1.0, registry.get("ripple.backlog")
                            .tags("topic", "orders", "group", "billing", "state", state).gauge().value());
                }
                String scrape = registry.scrape();
                assertEquals(1, registry.get("ripple.transaction.prepared").gauge().value());
                assertTrue(scrape.contains("ripple_transaction_oldest_seconds"));
                assertTrue(scrape.contains("ripple_transaction_exhausted"));
                assertTrue(scrape.contains("ripple_backlog_last_success_seconds"));
                assertTrue(scrape.contains("ripple_events_total"));
                assertTrue(scrape.contains("ripple_flow_rejected_total"));
                assertTrue(scrape.contains("ripple_flow_deferred_total"));
                assertTrue(scrape.contains("ripple_flow_circuit"));
                assertTrue(scrape.contains("ripple_delivery_seconds_count"));
                assertFalse(scrape.contains(id.toString()));
                assertFalse(scrape.contains("private-body"));
                assertFalse(scrape.contains("secret-id"));
            });
            subscription.close();
            Awaitility.await().until(() -> registry.find("ripple.backlog").gauges().isEmpty());
        });
    }

    @Test
    void separateBroadcastFromClusterWithSameLabel(@TempDir Path dir) {
        context(dir).withPropertyValues("ripple.metrics.backlog-enabled=true",
                "ripple.metrics.interval-millis=50").run(ctx -> {
            DefaultBroker broker = ctx.getBean(DefaultBroker.class);
            PrometheusMeterRegistry registry = ctx.getBean(PrometheusMeterRegistry.class);
            RippleObserver observer = ctx.getBean("rippleMetrics", RippleObserver.class);
            String instance = RippleAdmin.broadcast("broadcast", "private-node-a");
            for (String group : Arrays.asList("broadcast", instance)) {
                observer.onEvent(new RippleObserver.Event("ACK", "orders", group,
                        UUID.randomUUID(), "private-trace", 1, 100, null));
            }
            for (String mode : Arrays.asList("cluster", "broadcast")) {
                assertEquals(1.0, registry.get("ripple.events").tags("group", "broadcast",
                        "action", "ACK", "mode", mode).counter().count());
                assertEquals(1, registry.get("ripple.delivery").tags("group", "broadcast",
                        "action", "ACK", "mode", mode).timer().count());
            }
            broker.storage().subscribe("orders", RippleAdmin.broadcast("search:v2", "private-node-c"));
            broker.storage().subscribe("orders", instance);
            broker.storage().subscribe("orders", RippleAdmin.broadcast("broadcast", "private-node-b"));
            try (DefaultBroker.Subscription subscription = broker.subscribe("orders", "broadcast",
                    GroupType.CLUSTER, 1, Duration.ofSeconds(5), Duration.ZERO, 0,
                    delivery -> fail("Delayed message delivered early"))) {
                broker.send(new Message("orders", "later").at(Instant.now().plusSeconds(600)));
                Awaitility.await().untilAsserted(() -> {
                    assertEquals(1.0, registry.get("ripple.backlog").tags("group", "broadcast",
                            "state", "pending", "mode", "cluster").gauge().value());
                    assertEquals(2.0, registry.get("ripple.backlog").tags("group", "broadcast",
                            "state", "pending", "mode", "broadcast").gauge().value());
                    assertEquals(1.0, registry.get("ripple.backlog").tags("group", "search:v2",
                            "state", "pending", "mode", "broadcast").gauge().value());
                    assertFalse(registry.scrape().contains("private-node"));
                });
            }
        });
    }

    @Test
    void transactionCheckerOutcome(@TempDir Path dir) {
        context(dir).run(ctx -> {
            assertTrue(ctx.getBeansOfType(BacklogMetrics.class).isEmpty());
            RippleTemplate template = ctx.getBean(RippleTemplate.class);
            template.prepare(new Message("payments", "check"), Duration.ofMillis(1));
            TransactionChecker checker = new TransactionChecker() {
                public String topic() {
                    return "payments";
                }

                public Decision check(MessageTransactions.Check check) {
                    return Decision.UNKNOWN;
                }
            };
            Awaitility.await().until(() -> template.checkTransaction(checker, Duration.ofSeconds(30)));
            PrometheusMeterRegistry registry = ctx.getBean(PrometheusMeterRegistry.class);
            assertEquals(1, registry.get("ripple.transaction.check")
                    .tag("action", "CHECK_UNKNOWN").timer().count());
            assertTrue(registry.scrape().contains("ripple_transaction_check_seconds_count"));
        });
    }

    @Test
    void traceFollowsDownstreamMessagesAndClearsOnFailure(@TempDir Path dir) {
        FileStorage store = new FileStorage(dir.resolve("trace.db"));
        RippleTemplate template = new RippleTemplate(store);
        store.subscribe("input", "g");
        store.subscribe("output", "g");
        UUID root = template.send(new Message("input", "root"));
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            RippleWorker worker = new RippleWorker(store, "input", "g", Duration.ofSeconds(10),
                    Duration.ZERO, delivery -> {
                        assertEquals(root.toString(), RippleTrace.currentId().orElseThrow(NoSuchElementException::new));
                        Message child = new Message("output", "child");
                        template.send(child);
                        template.sendAsync(child, executor).join();
                        template.sendBatchAsync(Arrays.asList(child, child.header("traceId", "override")), executor).join();
                        template.commit(template.prepare(child, Duration.ofMinutes(1)));
                        throw new IllegalStateException("trigger cleanup");
                    }, 0, null);
            assertTrue(worker.poll());
            assertFalse(RippleTrace.currentId().isPresent());
            assertEquals(Arrays.asList(root.toString(), root.toString(), root.toString(), "override", root.toString()),
                    store.admin().messages("output", 0, 10).stream()
                            .map(entry -> entry.message().headers().get("traceId")).collect(Collectors.toList()));
        } finally {
            executor.shutdownNow();
        }
    }
}
