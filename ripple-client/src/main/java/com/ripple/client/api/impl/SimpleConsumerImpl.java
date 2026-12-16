package com.ripple.client.api.impl;

import com.ripple.api.GroupType;
import com.ripple.api.SimpleConsumer;
import com.ripple.api.SimpleListener;
import com.ripple.client.support.ConsumerClient;

/**
 * @version 1.0 @Author cxs @Description
 * @date 2023/8/31
 */
public class SimpleConsumerImpl implements SimpleConsumer {

    private final ConsumerClient consumerClient;

    String groupName;

    String topicName;

    int threads;

    GroupType groupType;

    public SimpleConsumerImpl(
            ConsumerClient client,
            String groupName,
            String topicName,
            int threads,
            GroupType groupType) {
        this.consumerClient = client;
        this.groupName = groupName;
        this.topicName = topicName;
        this.threads = threads;
        this.groupType = groupType;
    }

    @Override
    public void register(SimpleListener simpleListener) {
        consumerClient.setListener(simpleListener, groupName, topicName, groupType);
        consumerClient.setThreadNum(threads);
    }

    @Override
    public void start() {
        consumerClient.start();
    }

    @Override
    public void stop() {
        consumerClient.stop();
    }
}
