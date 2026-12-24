package com.ripple.client.impl;

import com.ripple.*;
import com.ripple.api.*;
import com.ripple.client.support.ProducerClient;

import com.ripple.api.util.StringPool;

import java.util.Objects;
import java.util.Properties;
import java.util.UUID;

/** Producer client implementation enforcing broker admission limits on both API paths. */
public final class ProducerClientImpl implements ProducerClient {
    private final DefaultBroker broker;

    public ProducerClientImpl(DefaultBroker broker) {
        this.broker = broker;
    }

    @Override
    public SendResult saveMsg(Msg msg) {
        if (msg.getTopic() == null) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Missing topic");
        }
        Message record = new Message(msg.getTopic(), Objects.requireNonNull(msg.getBody()));
        Properties properties = msg.getProperties();
        if (properties != null) {
            for (String key : properties.stringPropertyNames()) {
                record = record.header(key, properties.getProperty(key));
            }
        }
        if (msg.getTags() != null) {
            record = record.header(StringPool.HEADER_TAG, msg.getTags());
        }
        UUID id = broker.send(record);
        return new SendResult(true, id.toString());
    }
}
