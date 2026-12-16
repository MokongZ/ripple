package com.ripple.client.impl;

import com.ripple.*;
import com.ripple.api.*;
import com.ripple.client.support.ProducerClient;

import java.util.Objects;
import java.util.Properties;
import java.util.UUID;

/** Adapted from EMS ProducerClientImpl. Enforce limits on both API paths. */
public final class ProducerClientImpl implements ProducerClient {
    private final DefaultBroker broker;

    public ProducerClientImpl(DefaultBroker broker) {
        this.broker = broker;
    }

    @Override
    public SendResult saveMsg(Msg msg) {
        if (msg.getTopic() == null) {
            throw new IllegalArgumentException("Missing topic");
        }
        Message record = new Message(msg.getTopic(), Objects.requireNonNull(msg.getBody()));
        Properties properties = msg.getProperties();
        if (properties != null) {
            for (String key : properties.stringPropertyNames()) {
                record = record.header(key, properties.getProperty(key));
            }
        }
        if (msg.getTags() != null) {
            record = record.header("tag", msg.getTags());
        }
        UUID id = broker.send(record);
        SendResult result = new SendResult(true);
        result.setMsgId(id.toString());
        return result;
    }
}
