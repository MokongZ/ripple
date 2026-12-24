package com.ripple.client.impl;

import com.ripple.*;
import com.ripple.api.*;
import com.ripple.api.util.StringPool;
import com.ripple.client.support.ConsumerClient;

import java.time.Duration;
import java.util.*;

/** Consumer registration lifecycle; both delivery modes use fenced leases. */
public final class ConsumerClientImpl implements ConsumerClient {
    private final DefaultBroker broker;
    private final boolean autoCreate;
    private final int retries;
    private String groupName, topicName;
    private SimpleListener bizListener;
    private GroupType groupType;
    private int threadNum = 1;
    private DefaultBroker.Subscription subscription;

    public ConsumerClientImpl(DefaultBroker broker, boolean autoCreate, int retries) {
        this.broker = broker;
        this.autoCreate = autoCreate;
        this.retries = retries;
    }

    @Override
    public synchronized void setListener(
            SimpleListener listener, String group, String topic, GroupType mode) {
        if (subscription != null) {
            throw new RippleException(RippleFailure.Code.CONFIGURATION, "Consumer already running");
        }
        bizListener = Objects.requireNonNull(listener);
        groupName = group;
        topicName = topic;
        groupType = mode;
    }

    @Override
    public synchronized void setThreadNum(int num) {
        if (num <= 0) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Invalid thread count " + num);
        }
        if (subscription != null) {
            throw new RippleException(RippleFailure.Code.CONFIGURATION, "Consumer already running");
        }
        threadNum = num;
    }

    @Override
    public synchronized void start() {
        if (subscription != null && subscription.isRunning()) {
            return;
        }
        if (bizListener == null) {
            throw new RippleException(RippleFailure.Code.CONFIGURATION, "Register a listener before start");
        }
        if (!autoCreate
            && broker.storage().admin().groups(topicName).stream()
                    .noneMatch(g -> g.name().equals(broker.groupKey(groupName, groupType)))) {
            throw new RippleException(RippleFailure.Code.CONFIGURATION, "Subscription not configured");
        }
        subscription =
                broker.subscribe(
                        topicName,
                        groupName,
                        groupType,
                        threadNum,
                        Duration.ofSeconds(30),
                        Duration.ofSeconds(1),
                        retries,
                        this::consume);
    }

    private void consume(StorageEngine.Delivery delivery) {
        Message record = delivery.message();
        Properties properties = new Properties();
        properties.putAll(record.headers());
        Msg msg =
                Msg.builder()
                        .topic(record.topic())
                        .realTopic(record.topic())
                        .msgId(delivery.id().toString())
                        .offset(delivery.offset())
                        .body(record.payload())
                        .properties(properties)
                        .tags(properties.getProperty(StringPool.HEADER_TAG))
                        .consumerTimes(delivery.attempt())
                        .receiveLater(true)
                        .build();
        ConsumerResult result = bizListener.consumer(List.of(msg));
        if (result == null || result.isReceiveLater()) {
            throw new RippleException(RippleFailure.Code.DELIVERY, "Listener requested redelivery");
        }
    }

    @Override
    public synchronized void stop() {
        if (subscription == null) {
            return;
        }
        subscription.close();
        subscription = null;
    }
}
