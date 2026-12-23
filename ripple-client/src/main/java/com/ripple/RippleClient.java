package com.ripple;

import com.ripple.api.GroupType;
import com.ripple.api.SimpleConsumer;
import com.ripple.api.SimpleConsumerFactory;
import com.ripple.api.SimpleProducer;
import com.ripple.api.SimpleProducerFactory;
import com.ripple.client.api.impl.SimpleConsumerImpl;
import com.ripple.client.api.impl.SimpleProducerImpl;
import com.ripple.client.impl.ConsumerClientImpl;
import com.ripple.client.impl.ProducerClientImpl;

import java.util.Objects;

public final class RippleClient implements SimpleProducerFactory, SimpleConsumerFactory {
    private final DefaultBroker broker;
    private final boolean autoCreate;
    private final int retries;

    public RippleClient(DefaultBroker broker, boolean autoCreate, int retries) {
        this.broker = broker;
        this.autoCreate = autoCreate;
        this.retries = retries;
    }

    public RippleClient(DefaultBroker broker) {
        this(broker, true, 3);
    }

    public DefaultBroker broker() {
        return broker;
    }

    public boolean autoCreate() {
        return autoCreate;
    }

    public int retries() {
        return retries;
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

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof RippleClient)) {
            return false;
        }
        RippleClient that = (RippleClient) o;
        return autoCreate == that.autoCreate
                && retries == that.retries
                && Objects.equals(broker, that.broker);
    }

    @Override
    public int hashCode() {
        return Objects.hash(broker, autoCreate, retries);
    }

    @Override
    public String toString() {
        return "RippleClient[broker=" + broker + ", autoCreate=" + autoCreate
                + ", retries=" + retries + "]";
    }
}
