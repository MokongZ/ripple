package com.ripple;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.stream.Collectors;

public final class RippleTemplate {
    private final DefaultBroker broker;

    public RippleTemplate(DefaultBroker broker) {
        this.broker = broker;
    }

    public RippleTemplate(StorageEngine storage) {
        this(new DefaultBroker(storage));
    }

    public DefaultBroker broker() {
        return broker;
    }

    public StorageEngine storage() {
        return broker.storage();
    }

    public RippleConsumer consumer(String topic, String group) {
        return new RippleConsumer(broker, topic, group);
    }

    public String request(Message message, Duration timeout) {
        broker.checkRead();
        broker.validateWrite(message);
        if (storage().inTransaction() || timeout.toMillis() < 1 || message.businessKey() != null) {
            throw new RippleArgumentException(
                    RippleFailure.Code.INVALID_ARGUMENT,
                    "Request requires a positive timeout, no business key and no outer transaction");
        }
        UUID id = UUID.randomUUID();
        long deadline = Math.addExact(System.currentTimeMillis(), timeout.toMillis());
        ReplyStore replies = storage().admin().replies();
        replies.reserve(id, deadline);
        try {
            send(message.header("ripple.replyId", id.toString()));
            long waitMillis = 1L;
            while (System.currentTimeMillis() < deadline) {
                Optional<String> answer = replies.read(id);
                if (answer.isPresent()) {
                    return answer.get();
                }
                long remaining = deadline - System.currentTimeMillis();
                if (remaining <= 0L) {
                    break;
                }
                Thread.sleep(Math.max(1L, Math.min(waitMillis, remaining)));
                waitMillis = Math.min(25L, waitMillis * 2L);
            }
            throw new RippleException(RippleFailure.Code.TIMEOUT, "Reply timed out");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new RippleException(RippleFailure.Code.DELIVERY, "Request interrupted", interrupted);
        } finally {
            replies.release(id);
        }
    }

    public CompletableFuture<String> requestAsync(Message message, Duration timeout, Executor executor) {
        Message snapshot = RippleTrace.inherit(message);
        return broker.flow().submit(executor, 1, () -> request(snapshot, timeout));
    }

    public boolean reply(StorageEngine.Delivery request, String body) {
        String id = request.message().headers().get("ripple.replyId");
        if (id == null) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Missing reply ID");
        }
        broker.validateWrite(new Message(request.message().topic(), body));
        return storage().admin().replies().respond(UUID.fromString(id), body);
    }

    public UUID prepare(Message message, Duration checkAfter) {
        broker.validateWrite(message);
        Message snapshot = RippleTrace.inherit(message);
        return broker.flow().write(
                broker.flow().admit(Collections.singletonList(snapshot)),
                () -> storage().transactions().prepare(snapshot, checkAfter));
    }

    public UUID commit(UUID transactionId) {
        broker.checkWrite();
        return storage().transactions()
                .resolve(transactionId, MessageTransactions.State.COMMITTED, null)
                .messageId();
    }

    public void rollback(UUID transactionId) {
        broker.checkWrite();
        storage().transactions().resolve(transactionId, MessageTransactions.State.ROLLED_BACK, null);
    }

    public MessageTransactions.Status transactionStatus(UUID transactionId) {
        return storage().transactions().status(transactionId);
    }

    /** Claim one due record, then query the business system outside the claim transaction. */
    public boolean checkTransaction(TransactionChecker checker, Duration retryAfter) {
        return checkTransaction(checker, retryAfter, 0);
    }

    public boolean checkTransaction(TransactionChecker checker, Duration retryAfter, int maxChecks) {
        broker.checkWrite();
        MessageTransactions transactions = storage().transactions();
        Optional<MessageTransactions.Check> next =
                transactions.claimCheck(checker.topic(), retryAfter, maxChecks);
        if (!next.isPresent()) {
            return false;
        }
        MessageTransactions.Check check = next.get();
        long start = System.nanoTime();
        try {
            TransactionChecker.Decision decision = Objects.requireNonNull(checker.check(check));
            String outcome = decision.name();
            if (decision != TransactionChecker.Decision.UNKNOWN) {
                broker.checkWrite();
                MessageTransactions.State expected = decision == TransactionChecker.Decision.COMMIT
                        ? MessageTransactions.State.COMMITTED
                        : MessageTransactions.State.ROLLED_BACK;
                MessageTransactions.Status status =
                        transactions.resolve(check.transactionId(), expected, check);
                if (status.checks() != check.attempt() || status.state() != expected) {
                    outcome = "STALE";
                }
            }
            broker.reportCheck(check, outcome, start, null);
            return true;
        } catch (RuntimeException error) {
            broker.reportCheck(check, "ERROR", start, error);
            throw error;
        }
    }

    public UUID send(Message message) {
        return broker.send(message);
    }

    public CompletableFuture<UUID> sendAsync(Message message, Executor executor) {
        Message snapshot = RippleTrace.inherit(message);
        return broker.flow().submit(executor, 1, () -> send(snapshot));
    }

    public List<UUID> sendBatch(List<Message> messages) {
        return broker.sendBatch(messages);
    }

    public CompletableFuture<List<UUID>> sendBatchAsync(List<Message> messages, Executor executor) {
        List<Message> snapshot = messages.stream()
                .map(RippleTrace::inherit)
                .collect(Collectors.toList());
        return broker.flow().submit(executor, snapshot.size(), () -> sendBatch(snapshot));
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
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Negative delay");
        }
        return send(new Message(topic, body).at(Instant.now().plus(delay)));
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof RippleTemplate)) {
            return false;
        }
        RippleTemplate that = (RippleTemplate) o;
        return Objects.equals(broker, that.broker);
    }

    @Override
    public int hashCode() {
        return Objects.hash(broker);
    }

    @Override
    public String toString() {
        return "RippleTemplate[broker=" + broker + "]";
    }
}
