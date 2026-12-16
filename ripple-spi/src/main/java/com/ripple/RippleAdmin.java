package com.ripple;

import java.time.Instant;
import java.util.*;

public interface RippleAdmin {
    static String broadcast(String group, String instance) {
        if (instance.isBlank() || group.isBlank()) {
            throw new IllegalArgumentException("Missing broadcast identity");
        }
        return "@broadcast:" + group.length() + ":" + group + ":" + instance;
    }

    void createTopic(String topic);

    void rule(String topic, Rule rule);

    List<Topic> topics();

    List<Group> groups(String topic);

    boolean deleteGroup(String topic, String group);

    boolean deleteTopic(String topic);

    List<Entry> messages(String topic, long from, int limit);

    Optional<Entry> find(UUID id);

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
