package com.ripple;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;

public interface RippleAdmin {
    static String broadcast(String group, String instance) {
        if (instance == null || RippleStrings.isBlank(instance)
                || group == null || RippleStrings.isBlank(group)) {
            throw new RippleArgumentException(
                    RippleFailure.Code.INVALID_ARGUMENT, "Missing broadcast identity");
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

    final class Metadata {
        private final long offset;
        private final UUID id;
        private final String topic;
        private final Instant created;
        private final String traceId;

        public Metadata(long offset, UUID id, String topic, Instant created, String traceId) {
            this.offset = offset;
            this.id = id;
            this.topic = topic;
            this.created = created;
            this.traceId = traceId;
        }

        public long offset() {
            return offset;
        }

        public UUID id() {
            return id;
        }

        public String topic() {
            return topic;
        }

        public Instant created() {
            return created;
        }

        public String traceId() {
            return traceId;
        }

        static Metadata from(Entry entry) {
            return new Metadata(
                    entry.offset(),
                    entry.id(),
                    entry.message().topic(),
                    entry.created(),
                    entry.message().headers().getOrDefault("traceId", entry.id().toString()));
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Metadata)) {
                return false;
            }
            Metadata that = (Metadata) o;
            return offset == that.offset
                    && Objects.equals(id, that.id)
                    && Objects.equals(topic, that.topic)
                    && Objects.equals(created, that.created)
                    && Objects.equals(traceId, that.traceId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(offset, id, topic, created, traceId);
        }

        @Override
        public String toString() {
            return "Metadata[offset=" + offset + ", id=" + id + ", topic=" + topic
                    + ", created=" + created + ", traceId=" + traceId + "]";
        }
    }

    default List<Metadata> metadata(String topic, long from, int limit) {
        return messages(topic, from, limit).stream()
                .map(Metadata::from)
                .collect(Collectors.toList());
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

    final class Topic {
        private final String name;
        private final long count;
        private final long min;
        private final long max;
        private final Rule rule;

        public Topic(String name, long count, long min, long max, Rule rule) {
            this.name = name;
            this.count = count;
            this.min = min;
            this.max = max;
            this.rule = rule;
        }

        public String name() {
            return name;
        }

        public long count() {
            return count;
        }

        public long min() {
            return min;
        }

        public long max() {
            return max;
        }

        public Rule rule() {
            return rule;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Topic)) {
                return false;
            }
            Topic that = (Topic) o;
            return count == that.count
                    && min == that.min
                    && max == that.max
                    && Objects.equals(name, that.name)
                    && rule == that.rule;
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, count, min, max, rule);
        }

        @Override
        public String toString() {
            return "Topic[name=" + name + ", count=" + count + ", min=" + min
                    + ", max=" + max + ", rule=" + rule + "]";
        }
    }

    final class Group {
        private final String name;
        private final long backlog;
        private final long nextOffset;
        private final long dead;

        public Group(String name, long backlog, long nextOffset, long dead) {
            this.name = name;
            this.backlog = backlog;
            this.nextOffset = nextOffset;
            this.dead = dead;
        }

        public String name() {
            return name;
        }

        public long backlog() {
            return backlog;
        }

        public long nextOffset() {
            return nextOffset;
        }

        public long dead() {
            return dead;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Group)) {
                return false;
            }
            Group that = (Group) o;
            return backlog == that.backlog
                    && nextOffset == that.nextOffset
                    && dead == that.dead
                    && Objects.equals(name, that.name);
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, backlog, nextOffset, dead);
        }

        @Override
        public String toString() {
            return "Group[name=" + name + ", backlog=" + backlog + ", nextOffset=" + nextOffset
                    + ", dead=" + dead + "]";
        }
    }

    final class Entry {
        private final long offset;
        private final UUID id;
        private final Message message;
        private final String sender;
        private final Instant created;

        public Entry(long offset, UUID id, Message message, String sender, Instant created) {
            this.offset = offset;
            this.id = id;
            this.message = message;
            this.sender = sender;
            this.created = created;
        }

        public long offset() {
            return offset;
        }

        public UUID id() {
            return id;
        }

        public Message message() {
            return message;
        }

        public String sender() {
            return sender;
        }

        public Instant created() {
            return created;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Entry)) {
                return false;
            }
            Entry that = (Entry) o;
            return offset == that.offset
                    && Objects.equals(id, that.id)
                    && Objects.equals(message, that.message)
                    && Objects.equals(sender, that.sender)
                    && Objects.equals(created, that.created);
        }

        @Override
        public int hashCode() {
            return Objects.hash(offset, id, message, sender, created);
        }

        @Override
        public String toString() {
            return "Entry[offset=" + offset + ", id=" + id + ", message=" + message
                    + ", sender=" + sender + ", created=" + created + "]";
        }
    }

    final class Trace {
        private final String group;
        private final String action;
        private final String thread;
        private final Instant time;

        public Trace(String group, String action, String thread, Instant time) {
            this.group = group;
            this.action = action;
            this.thread = thread;
            this.time = time;
        }

        public String group() {
            return group;
        }

        public String action() {
            return action;
        }

        public String thread() {
            return thread;
        }

        public Instant time() {
            return time;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Trace)) {
                return false;
            }
            Trace that = (Trace) o;
            return Objects.equals(group, that.group)
                    && Objects.equals(action, that.action)
                    && Objects.equals(thread, that.thread)
                    && Objects.equals(time, that.time);
        }

        @Override
        public int hashCode() {
            return Objects.hash(group, action, thread, time);
        }

        @Override
        public String toString() {
            return "Trace[group=" + group + ", action=" + action + ", thread=" + thread
                    + ", time=" + time + "]";
        }
    }

    final class Client {
        private final String topic;
        private final String group;
        private final String instance;
        private final Instant heartbeat;

        public Client(String topic, String group, String instance, Instant heartbeat) {
            this.topic = topic;
            this.group = group;
            this.instance = instance;
            this.heartbeat = heartbeat;
        }

        public String topic() {
            return topic;
        }

        public String group() {
            return group;
        }

        public String instance() {
            return instance;
        }

        public Instant heartbeat() {
            return heartbeat;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Client)) {
                return false;
            }
            Client that = (Client) o;
            return Objects.equals(topic, that.topic)
                    && Objects.equals(group, that.group)
                    && Objects.equals(instance, that.instance)
                    && Objects.equals(heartbeat, that.heartbeat);
        }

        @Override
        public int hashCode() {
            return Objects.hash(topic, group, instance, heartbeat);
        }

        @Override
        public String toString() {
            return "Client[topic=" + topic + ", group=" + group + ", instance=" + instance
                    + ", heartbeat=" + heartbeat + "]";
        }
    }
}
