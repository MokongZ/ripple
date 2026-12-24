package com.ripple;

import com.ripple.api.*;
import com.ripple.api.monitor.*;
import com.ripple.api.simple.util.TopicConstant;
import com.ripple.api.util.StringPool;

import java.time.Instant;
import java.util.*;

/** StreamAdmin implementation over Ripple's storage SPI. */
public final class StreamAdminImpl implements StreamAdmin {
    private final DefaultBroker broker;
    private final RippleAdmin admin;
    private final boolean autoCreate;

    public StreamAdminImpl(DefaultBroker broker, boolean autoCreate) {
        this.broker = broker;
        this.admin = broker.storage().admin();
        this.autoCreate = autoCreate;
    }

    static void validate(String name) {
        if (name.isBlank()
            || name.contains("%RETRY%")
            || name.startsWith(StringPool.BROADCAST_PREFIX)
            || name.chars().anyMatch(Character::isWhitespace)) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Invalid stream name");
        }
    }

    private Optional<RippleAdmin.Topic> topic(String name) {
        return admin.topics().stream().filter(t -> t.name().equals(name)).findFirst();
    }

    @Override
    public boolean isAutoCreateTopicOrGroup() {
        return autoCreate;
    }

    @Override
    public boolean existTopic(String name) {
        return topic(name).isPresent();
    }

    @Override
    public boolean createTopic(String name) {
        return createTopic(name, TopicConstant.TYPE_NORMAL);
    }

    @Override
    public boolean createTopic(String name, int type) {
        if (type != TopicConstant.TYPE_NORMAL) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Retry and dead letter are delivery states");
        }
        validate(name);
        if (existTopic(name)) {
            return false;
        }
        admin.createTopic(name);
        return true;
    }

    @Override
    public boolean deleteTopic(String name) {
        return admin.deleteTopic(name);
    }

    @Override
    public int getTopicRule(String name) {
        return topic(name).map(t -> t.rule().ordinal() + 1).orElse(-1);
    }

    @Override
    public int getEmsRule() {
        return broker.rule().ordinal() + 1;
    }

    @Override
    public boolean setTopicRule(String name, int rule) {
        if (rule < TopicConstant.RULE_FULL || rule > TopicConstant.RULE_DENY || !existTopic(name)) {
            return false;
        }
        admin.rule(name, RippleAdmin.Rule.values()[rule - 1]);
        return true;
    }

    @Override
    public boolean resetTopicOffset(String name, long offset) {
        if (!existTopic(name)) {
            return false;
        }
        admin.resetTopic(name, offset);
        return true;
    }

    private List<Binding> bindings(String name) {
        String prefix = StringPool.BROADCAST_PREFIX + name.length() + StringPool.COLON + name
                + StringPool.COLON;
        return admin.topics().stream()
                .flatMap(t ->
                        admin.groups(t.name()).stream()
                                .filter(g -> g.name().equals(name) || g.name().startsWith(prefix))
                                .map(g -> new Binding(t.name(), g.name())))
                .toList();
    }

    @Override
    public boolean existGroup(String name) {
        return !bindings(name).isEmpty();
    }

    @Override
    public boolean isBroadcast(String name) {
        return bindings(name).stream()
                .anyMatch(b -> b.group.startsWith(StringPool.BROADCAST_PREFIX));
    }

    @Override
    public boolean reviewSubRelation(String topic, String name) {
        return bindings(name).stream().anyMatch(b -> b.topic.equals(topic));
    }

    @Override
    public boolean createGroup(String name, String topic, GroupType mode) {
        validate(name);
        validate(topic);
        if (!autoCreate && !existTopic(topic)) {
            return false;
        }
        String key = broker.groupKey(name, mode);
        if (admin.groups(topic).stream().anyMatch(g -> g.name().equals(key))) {
            return false;
        }
        broker.storage().provision(topic, key);
        return true;
    }

    @Override
    public boolean deleteGroup(String name) {
        List<StreamAdminImpl.Binding> matches = bindings(name);
        if (matches.size() != 1) {
            return false;
        }
        StreamAdminImpl.Binding only = matches.get(0);
        return admin.deleteGroup(only.topic, only.group);
    }

    private List<MonitorGroup> groups(RippleAdmin.Topic topic, List<RippleAdmin.Client> clients) {
        return admin.groups(topic.name()).stream()
                .map(g ->
                        MonitorGroup.builder()
                                .topicName(topic.name())
                                .groupName(g.name())
                                .stock(g.backlog())
                                .minOffset(g.nextOffset())
                                .maxOffset(topic.max())
                                .clients(
                                        clients.stream()
                                                .filter(c ->
                                                        c.topic().equals(topic.name())
                                                        && c.group().equals(g.name()))
                                                .map(c ->
                                                        MonitorClient.builder()
                                                                .clientId(c.instance())
                                                                .groupName(c.group())
                                                                .renewTime(c.heartbeat().toString())
                                                                .build())
                                                .toList())
                                .build())
                .toList();
    }

    private record Binding(String topic, String group) {
    }

    @Override
    public List<MonitorGroup> getGroupForTopic(String name) {
        return topic(name)
                .map(t -> groups(t, admin.clients(Instant.now().minusSeconds(30))))
                .orElse(List.of());
    }

    @Override
    public List<MonitorTopic> monitorAll() {
        List<RippleAdmin.Client> clients = admin.clients(Instant.now().minusSeconds(30));
        return admin.topics().stream()
                .map(t ->
                        MonitorTopic.builder()
                                .topicName(t.name())
                                .minOffset(t.min())
                                .maxOffset(t.max())
                                .groups(groups(t, clients))
                                .build())
                .toList();
    }
}
