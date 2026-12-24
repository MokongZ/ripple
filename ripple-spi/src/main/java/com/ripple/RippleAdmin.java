package com.ripple;

import com.ripple.api.util.StringPool;

import java.time.Instant;
import java.util.*;

public interface RippleAdmin {
    static String broadcast(String group, String instance) {
        if (instance.isBlank() || group.isBlank()) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Missing broadcast identity");
        }
        return StringPool.BROADCAST_PREFIX + group.length() + StringPool.COLON + group
                + StringPool.COLON + instance;
    }

    void createTopic(String topic);

    void rule(String topic, Rule rule);

    List<Topic> topics();

    List<Group> groups(String topic);

    boolean deleteGroup(String topic, String group);

    boolean deleteTopic(String topic);

    List<Entry> messages(String topic, long from, int limit);

    Optional<Entry> find(UUID id);

    record Metadata(long offset, UUID id, String topic, Instant created, String traceId) {
        private static Metadata from(Entry entry) {
            return new Metadata(entry.offset(), entry.id(), entry.message().topic(), entry.created(),
                    entry.message().headers().getOrDefault(
                            StringPool.HEADER_TRACE_ID, entry.id().toString()));
        }
    }

    default List<Metadata> metadata(String topic, long from, int limit) {
        return messages(topic, from, limit).stream().map(Metadata::from).toList();
    }

    default Optional<Metadata> metadata(UUID id) {
        return find(id).map(Metadata::from);
    }

    default ReplyStore replies() {
        throw new UnsupportedOperationException("Request/reply unavailable");
    }

    default List<Metadata> byBusinessKey(String topic, String key, long from, int limit) {
        throw new UnsupportedOperationException("Business key lookup unavailable");
    }

    default List<Metadata> byTraceId(String topic, String traceId, long from, int limit) {
        throw new UnsupportedOperationException("Trace lookup unavailable");
    }

    default int resetAt(String topic, String group, Instant time) {
        throw new UnsupportedOperationException("Time reset unavailable");
    }

    int resetTopic(String topic, long from);

    int reset(String topic, String group, long from);

    List<Trace> trace(UUID id);

    void record(StorageEngine.Delivery d, String action);

    void heartbeat(String topic, String group, String instance);

    List<Client> clients(Instant since);

    enum Rule {
        FULL,
        WRITE,
        READ,
        DENY
    }

    record Topic(String name, long count, long min, long max, Rule rule) {
    }

    record Group(String name, long backlog, long nextOffset, long dead) {
    }

    record Entry(long offset, UUID id, Message message, String sender, Instant created) {
    }

    record Trace(String group, String action, String thread, Instant time) {
    }

    record Client(String topic, String group, String instance, Instant heartbeat) {
    }
}
