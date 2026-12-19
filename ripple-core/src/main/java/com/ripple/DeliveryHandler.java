package com.ripple;

import java.util.function.Consumer;

/** Optional listener policy. Transactional handlers must commit ACK with the business write. */
public interface DeliveryHandler extends Consumer<StorageEngine.Delivery> {
    default String subscriptionContract() {
        return "";
    }

    default boolean acknowledges() {
        return false;
    }

    default boolean skipOnFailure() {
        return false;
    }
}
