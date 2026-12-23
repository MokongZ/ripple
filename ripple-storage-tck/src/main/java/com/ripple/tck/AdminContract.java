package com.ripple.tck;

import static org.junit.jupiter.api.Assertions.*;

import com.ripple.*;

import java.time.*;
import java.util.*;
import java.util.stream.Collectors;

public final class AdminContract {
    public static void check(StorageEngine s) {
        RippleAdmin admin = s.admin();
        String topic = "news";
        String a = RippleAdmin.broadcast("all", "A"), b = RippleAdmin.broadcast("all", "B");
        admin.createTopic(topic);
        s.subscribe(topic, a);
        s.subscribe(topic, b);
        admin.heartbeat(topic, a, "node");
        assertTrue(
                admin.clients(Instant.EPOCH).stream().anyMatch(n -> n.instance().equals("node")));
        admin.rule(topic, RippleAdmin.Rule.READ);
        RippleException denied = assertThrows(RippleException.class,
                () -> s.append(new Message(topic, "no")));
        assertEquals(RippleFailure.Code.ACCESS_DENIED, denied.code());
        admin.rule(topic, RippleAdmin.Rule.WRITE);
        UUID id = s.append(new Message(topic, "one").header("tag", "订单&=+").ordered("key"));
        String trace = "a&b=c +%";
        UUID tail = s.append(new Message(topic, "two").header("traceId", trace)
                .header("private", "x&traceId=wrong"));
        Duration lease = Duration.ofSeconds(5);
        assertFalse(s.claim(topic, a, lease).isPresent());
        admin.rule(topic, RippleAdmin.Rule.FULL);
        RippleAdmin.Entry entry = admin.find(id).orElseThrow(NoSuchElementException::new);
        assertEquals(Thread.currentThread().getName(), entry.sender());
        assertEquals("订单&=+", entry.message().headers().get("tag"));
        assertEquals(2, admin.messages(topic, entry.offset(), 10).size());
        RippleAdmin.Metadata metadata = admin.metadata(id).orElseThrow(NoSuchElementException::new);
        assertEquals(new RippleAdmin.Metadata(entry.offset(), id, topic, entry.created(), id.toString()),
                metadata);
        assertEquals(Collections.singletonList(metadata), admin.metadata(topic, entry.offset(), 1));
        assertEquals(Collections.singletonList(metadata), admin.byTraceId(topic, id.toString(), 0, 1));
        assertTrue(admin.byTraceId(topic, tail.toString(), 0, 1).isEmpty());
        assertEquals(tail, admin.metadata(topic, entry.offset() + 1, 1).get(0).id());
        assertEquals(trace, admin.metadata(tail).orElseThrow(NoSuchElementException::new).traceId());
        assertFalse(admin.metadata(UUID.randomUUID()).isPresent());
        assertThrows(IllegalArgumentException.class, () -> admin.metadata(topic, 0, 1001));
        assertEquals(2, admin.groups(topic).size());
        assertTrue(
                admin.groups(topic).stream()
                        .allMatch(g -> g.backlog() == 2 && g.nextOffset() == entry.offset()));
        assertFalse(admin.deleteGroup(topic, a));
        StorageEngine.Delivery d = s.claim(topic, b, lease).orElseThrow(NoSuchElementException::new);
        assertEquals(entry.offset(), d.offset());
        assertEquals("订单&=+", d.message().headers().get("tag"));
        assertThrows(IllegalStateException.class, () -> admin.resetTopic(topic, 0));
        assertThrows(IllegalStateException.class, () -> admin.reset(topic, b, 0));
        assertTrue(s.ack(d));
        ArrayList<UUID> seen = new ArrayList<UUID>();
        RippleWorker worker =
                new RippleWorker(
                        s,
                        topic,
                        a,
                        lease,
                        Duration.ZERO,
                        m -> {
                            if (m.id().equals(id)) {
                                assertEquals(entry.offset(), m.offset());
                            }
                            seen.add(m.id());
                        });
        assertTrue(worker.poll());
        assertTrue(worker.poll());
        assertEquals(Arrays.asList(id, tail), seen);
        assertEquals(
                Arrays.asList("START", "ACK"),
                admin.trace(id).stream().map(RippleAdmin.Trace::action).collect(Collectors.toList()));
        assertEquals(2, admin.reset(topic, a, entry.offset()));
        assertEquals(1, s.pending(topic, b, false));
        assertTrue(worker.poll());
        assertEquals(id, seen.get(2));
        assertEquals(1, admin.reset(topic, a, admin.find(tail).orElseThrow(NoSuchElementException::new).offset()));
        assertTrue(worker.poll());
        assertTrue(s.ack(s.claim(topic, b, lease).orElseThrow(NoSuchElementException::new)));
        assertEquals(4, admin.resetTopic(topic, 0));
        assertEquals(0, admin.resetTopic(topic, Long.MAX_VALUE));
        assertTrue(admin.deleteGroup(topic, a));
        assertTrue(admin.deleteGroup(topic, b));
        assertFalse(admin.deleteTopic(topic));
        assertTrue(admin.topics().stream().anyMatch(t -> t.name().equals(topic) && t.count() == 2));
        s.purge(Instant.now().plusSeconds(2));
        assertTrue(admin.deleteTopic(topic));
    }
}
