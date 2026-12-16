package com.ripple;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.*;

public record RippleTemplate(DefaultBroker broker) {
    public RippleTemplate(StorageEngine storage) {
        this(new DefaultBroker(storage));
    }

    public StorageEngine storage() {
        return broker.storage();
    }

    public UUID send(Message message) {
        return broker.send(message);
    }

    public CompletableFuture<UUID> sendAsync(Message message, Executor executor) {
        return CompletableFuture.supplyAsync(() -> send(message), executor);
    }

    public List<UUID> sendBatch(List<Message> messages) {
        return broker.sendBatch(messages);
    }

    public CompletableFuture<List<UUID>> sendBatchAsync(List<Message> messages, Executor executor) {
        List<Message> snapshot = List.copyOf(messages);
        return CompletableFuture.supplyAsync(() -> sendBatch(snapshot), executor);
    }

    public boolean cancel(UUID id, String group) {
        broker.checkWrite();
        return storage().cancel(id, group);
    }

    public boolean reschedule(UUID id, String group, Instant due) {
        broker.checkWrite();
        return storage().reschedule(id, group, Objects.requireNonNull(due));
    }

    public UUID sendAt(String topic, String body, Instant due) {
        return send(new Message(topic, body).at(due));
    }

    public UUID send(String topic, String body) {
        return send(new Message(topic, body));
    }

    public UUID sendOrderly(String topic, String key, String body) {
        return send(new Message(topic, body).ordered(key));
    }

    public UUID sendDelayed(String topic, String body, Duration delay) {
        if (delay.isNegative()) {
            throw new IllegalArgumentException("Negative delay");
        }
        return send(new Message(topic, body).at(Instant.now().plus(delay)));
    }
}
