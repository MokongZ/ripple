package com.ripple;

import org.springframework.context.ApplicationContext;
import org.springframework.context.SmartLifecycle;

import java.util.List;

public final class RippleListeners implements SmartLifecycle {
    private final ListenerScanner scanner;
    private final DefaultBroker broker;
    private volatile boolean running;

    RippleListeners(ApplicationContext context, DefaultBroker broker, RippleJson json) {
        this.scanner = new ListenerScanner(context, broker, json);
        this.broker = broker;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        List<ListenerRegistration> registrations = scanner.scan();
        broker.start();
        try {
            registrations.forEach(registration -> registration.subscribe(broker));
            running = true;
        } catch (RuntimeException | Error e) {
            broker.stop();
            throw e;
        }
    }

    @Override
    public synchronized void stop() {
        running = false;
        broker.stop();
    }
}
