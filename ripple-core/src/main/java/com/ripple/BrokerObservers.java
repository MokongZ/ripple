package com.ripple;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

final class BrokerObservers implements RippleObserver {
    private static final System.Logger LOG = System.getLogger(BrokerObservers.class.getName());
    private final List<RippleObserver> observers = new CopyOnWriteArrayList<>();

    AutoCloseable register(RippleObserver observer) {
        observers.add(Objects.requireNonNull(observer));
        return () -> observers.remove(observer);
    }

    @Override
    public void onEvent(Event event) {
        for (RippleObserver observer : observers) {
            try {
                observer.onEvent(event);
            } catch (RuntimeException failure) {
                LOG.log(System.Logger.Level.WARNING, "Observer failed: " + failure.getClass().getName());
            }
        }
    }
}
