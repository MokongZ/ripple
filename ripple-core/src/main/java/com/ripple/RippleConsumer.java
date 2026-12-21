package com.ripple;

import com.ripple.StorageEngine.Delivery;

import java.time.Duration;
import java.util.List;

/** Non-blocking receive. The duration is the lease, not a long-poll timeout. */
public final class RippleConsumer {
    private final DefaultBroker broker;
    private final String topic;
    private final String group;

    RippleConsumer(DefaultBroker broker, String topic, String group) {
        this.broker = broker;
        this.topic = topic;
        this.group = group;
        broker.checkRead();
        broker.storage().subscribe(topic, group, "");
    }

    public List<Delivery> receive(int limit, Duration lease) {
        broker.checkRead();
        return broker.flow().batch(topic, group, lease, limit);
    }

    private StorageEngine owner(Delivery delivery) {
        broker.checkRead();
        if (!topic.equals(delivery.message().topic()) || !group.equals(delivery.group())) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Wrong subscription");
        }
        return broker.storage();
    }

    public boolean ack(Delivery delivery) {
        return owner(delivery).ack(delivery);
    }

    public boolean renew(Delivery delivery, Duration lease) {
        return owner(delivery).renew(delivery, lease);
    }

    public boolean retry(Delivery delivery) {
        return retry(delivery, Duration.ZERO);
    }

    public boolean retry(Delivery delivery, Duration delay) {
        return owner(delivery).retry(delivery, delay);
    }

    public boolean deadLetter(Delivery delivery) {
        return owner(delivery).deadLetter(delivery);
    }
}
