package com.ripple;

import static org.junit.jupiter.api.Assertions.*;

import com.ripple.api.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

class SimpleClientTest {
    static void check(DefaultBroker broker) throws Exception {
        RippleClient client = new RippleClient(broker);
        RippleClient strict = new RippleClient(broker, false, 3);
        SimpleConsumer missing = strict.create("missing", "orders-stream", 1, GroupType.CLUSTER);
        missing.register(list -> ConsumerResult.success());
        assertThrows(IllegalStateException.class, missing::start);
        StreamAdmin admin = new StreamAdminImpl(broker, true);
        assertTrue(admin.createTopic("control"));
        assertFalse(admin.createTopic("control"));
        assertTrue(admin.createGroup("ops", "control", GroupType.CLUSTER));
        assertTrue(admin.reviewSubRelation("control", "ops"));
        assertTrue(admin.setTopicRule("control", 3));
        assertEquals(3, admin.getTopicRule("control"));
        assertFalse(admin.setTopicRule("control", 9));
        assertTrue(admin.deleteGroup("ops"));
        assertTrue(admin.deleteTopic("control"));
        SimpleConsumer consumer = client.create("orders", "orders-stream", 2, GroupType.CLUSTER);
        assertThrows(IllegalStateException.class, consumer::start);
        LinkedBlockingQueue<Msg> received = new LinkedBlockingQueue<Msg>();
        consumer.register(list -> {
            Msg msg = list.get(0);
            received.add(msg);
            return msg.getConsumerTimes() == 1 ? ConsumerResult.fail() : ConsumerResult.success();
        });
        consumer.start();
        consumer.start();
        assertEquals(Collections.singleton("orders"), broker.getSubGroups());
        SimpleProducer producer = client.create();
        Properties properties = new Properties();
        properties.setProperty("key", "value");
        assertThrows(
                IllegalArgumentException.class,
                () -> producer.send(Msg.builder().topic("orders-stream").body("三个字").build()));
        SendResult sent =
                producer.send(
                        Msg.builder()
                                .topic("orders-stream")
                                .body("订单")
                                .tags("tag")
                                .properties(properties)
                                .build());
        assertTrue(sent.isSuccess());
        for (int i = 1; i <= 2; i++) {
            Msg msg = received.poll(5, TimeUnit.SECONDS);
            assertNotNull(msg);
            assertEquals(sent.getMsgId(), msg.getMsgId());
            assertEquals(i, msg.getConsumerTimes());
            assertEquals("value", msg.getProperties().getProperty("key"));
            assertEquals("tag", msg.getTags());
            assertTrue(msg.getOffset() > 0);
        }
        assertTrue(
                admin.monitorAll().stream()
                        .anyMatch(topic ->
                                topic.getTopicName().equals("orders-stream")
                                && !topic.getGroups().get(0).getClients().isEmpty()));
        consumer.stop();
        consumer.stop();
        assertEquals(0, broker.storage().pending("orders-stream", "orders", false));
        assertTrue(broker.getSubGroups().isEmpty());
        consumer.start();
        broker.stop();
        consumer.start();
        assertTrue(broker.getSubGroups().contains("orders"));
        consumer.stop();
        assertTrue(broker.getSubGroups().isEmpty());
    }

    @Test
    void fileClient(@TempDir Path dir) throws Exception {
        try (DefaultBroker broker =
                     new DefaultBroker(new FileStorage(dir.resolve("client.db")), "file", 8, false, 0)) {
            check(broker);
        }
    }

    @Test
    void bothApiDirections(@TempDir Path dir) throws Exception {
        FileStorage store = new FileStorage(dir.resolve("bridge.db"));
        DefaultBroker broker = new DefaultBroker(store, "node", 4096, false, 0);
        try (DefaultBroker resource = broker) {
            RippleClient client = new RippleClient(resource);
            LinkedBlockingQueue<String> seen = new LinkedBlockingQueue<String>();
            DefaultBroker.Subscription subscription =
                    resource.subscribe(
                            "bridge",
                            "native",
                            GroupType.CLUSTER,
                            1,
                            Duration.ofSeconds(10),
                            Duration.ZERO,
                            0,
                            d -> seen.add(d.message().payload()));
            client.create().send(Msg.builder().topic("bridge").body("legacy").build());
            assertEquals("legacy", seen.poll(3, TimeUnit.SECONDS));
            subscription.close();
            SimpleConsumer broadcast =
                    client.create("updates", "bridge", 1, GroupType.BROADCASTING);
            broadcast.register(messages -> {
                seen.add(messages.get(0).getBody());
                return ConsumerResult.success();
            });
            broadcast.start();
            new RippleTemplate(resource).sendOrderly("bridge", "key", "native");
            assertEquals("native", seen.poll(3, TimeUnit.SECONDS));
            assertTrue(new StreamAdminImpl(resource, true).isBroadcast("updates"));
        }
        assertThrows(
                IllegalStateException.class, () -> broker.send(new Message("bridge", "closed")));
        try (DefaultBroker readOnly =
                     new DefaultBroker(store, "limited", 4096, false, 0, RippleAdmin.Rule.READ)) {
            assertEquals(3, new StreamAdminImpl(readOnly, true).getEmsRule());
            assertThrows(
                    IllegalStateException.class, () -> readOnly.send(new Message("bridge", "no")));
        }
    }
}
