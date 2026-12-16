package com.ripple;

import com.ripple.api.*;
import com.ripple.client.api.impl.*;
import com.ripple.client.impl.*;

public record RippleClient(DefaultBroker broker, boolean autoCreate, int retries)
        implements SimpleProducerFactory, SimpleConsumerFactory {
    public RippleClient(DefaultBroker broker) {
        this(broker, true, 3);
    }

    @Override
    public SimpleProducer create() {
        return new SimpleProducerImpl(new ProducerClientImpl(broker));
    }

    @Override
    public SimpleConsumer create(String group, String topic, int threads, GroupType type) {
        return new SimpleConsumerImpl(
                new ConsumerClientImpl(broker, autoCreate, retries), group, topic, threads, type);
    }
}
