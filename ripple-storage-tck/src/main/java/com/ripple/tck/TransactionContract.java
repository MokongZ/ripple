package com.ripple.tck;

import static org.junit.jupiter.api.Assertions.*;

import com.ripple.Message;
import com.ripple.MessageTransactions;
import com.ripple.RippleTemplate;
import com.ripple.StorageEngine;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public final class TransactionContract {
    private TransactionContract() {
    }

    public static void verify(StorageEngine store, StorageEngine peer) throws Exception {
        RippleTemplate producer = new RippleTemplate(store);
        RippleTemplate other = new RippleTemplate(peer);
        String topic = "half-contract";
        Duration wait = Duration.ofSeconds(30);
        MessageTransactions tx = store.transactions();
        Duration immediate = Duration.ofMillis(1);
        UUID stalled = producer.prepare(new Message("stalled", "private"), immediate);
        Thread.sleep(20);
        MessageTransactions.Check stale = tx.claimCheck("stalled", immediate, 1)
                .orElseThrow(NoSuchElementException::new);
        Thread.sleep(20);
        assertTrue(tx.summary(1).exhausted() >= 1);
        MessageTransactions.Pending item = tx.pending(100).stream()
                .filter(row -> row.id().equals(stalled)).findFirst().orElseThrow(NoSuchElementException::new);
        assertEquals(1, item.checks());
        assertTrue(tx.resume(stalled, item.generation()));
        assertFalse(tx.resume(stalled, item.generation()));
        assertTrue(tx.claimCheck("stalled", wait, 1).isPresent());
        assertEquals(MessageTransactions.State.PREPARED,
                tx.resolve(stalled, MessageTransactions.State.ROLLED_BACK, stale).state());
        producer.rollback(stalled);
        assertFalse(tx.resume(stalled, item.generation()));
        String guarded = "prepared-delete";
        store.subscribe(guarded, "g");
        UUID pending = producer.prepare(new Message(guarded, "held"), wait);
        assertTrue(peer.admin().deleteGroup(guarded, "g"));
        assertFalse(peer.admin().deleteTopic(guarded));
        producer.rollback(pending);
        assertTrue(peer.admin().deleteTopic(guarded));
        store.subscribe(topic, "g");
        Message message = new Message(topic, "payload").ordered("k").header("source", "订单");
        UUID id = producer.prepare(message, wait);
        assertFalse(peer.transactions().claimCheck(topic, wait).isPresent());
        assertEquals(0, peer.pending(topic, "g", false));
        assertTrue(peer.admin().messages(topic, 0, 10).isEmpty());
        assertFalse(peer.claim(topic, "g", wait).isPresent());
        ExecutorService pool = Executors.newFixedThreadPool(2);
        UUID published;
        try {
            CyclicBarrier start = new CyclicBarrier(2);
            Future<UUID> first = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return producer.commit(id);
            });
            Future<UUID> second = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return other.commit(id);
            });
            published = first.get(10, TimeUnit.SECONDS);
            assertEquals(published, second.get(10, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }
        assertThrows(IllegalStateException.class, () -> other.rollback(id));
        StorageEngine.Delivery delivery = store.claim(topic, "g", wait).orElseThrow(NoSuchElementException::new);
        assertEquals(published, delivery.id());
        assertEquals(message, delivery.message());
        assertTrue(store.ack(delivery));
        assertEquals(published, other.commit(id));
        UUID cancelled = producer.prepare(message, wait);
        other.rollback(cancelled);
        producer.rollback(cancelled);
        assertThrows(IllegalStateException.class, () -> producer.commit(cancelled));
        assertEquals(0, peer.pending(topic, "g", false));
        assertEquals(1, peer.admin().messages(topic, 0, 10).size());

        Duration soon = Duration.ofMillis(5);
        UUID retry = producer.prepare(message.businessKey("unique"), soon);
        Thread.sleep(20);
        MessageTransactions.Check old = peer.transactions().claimCheck(topic, soon)
                .orElseThrow(NoSuchElementException::new);
        Thread.sleep(20);
        assertFalse(store.transactions().claimCheck(topic, wait, 1).isPresent());
        MessageTransactions.Check next = store.transactions().claimCheck(topic, wait)
                .orElseThrow(NoSuchElementException::new);
        assertEquals(2, next.attempt());
        assertEquals(MessageTransactions.State.PREPARED, peer.transactions().resolve(
                retry, MessageTransactions.State.ROLLED_BACK, old).state());
        UUID resolved = store.transactions().resolve(
                retry, MessageTransactions.State.COMMITTED, next).messageId();
        assertEquals(resolved, other.send(message.businessKey("unique")));
        assertEquals(1, peer.pending(topic, "g", false));

        Message delayed = new Message("half-late", "later").at(Instant.now().plusSeconds(600));
        UUID late = producer.prepare(delayed, wait);
        assertThrows(RuntimeException.class, () -> other.commit(late));
        assertEquals(MessageTransactions.State.PREPARED, producer.transactionStatus(late).state());
        peer.subscribe(delayed.topic(), "g");
        UUID delivered = producer.commit(late);
        assertFalse(peer.claim(delayed.topic(), "g", wait).isPresent());
        assertEquals(Collections.singletonList(delivered), peer.admin().messages(delayed.topic(), 0, 5)
                .stream().map(entry -> entry.id()).collect(Collectors.toList()));
    }
}
