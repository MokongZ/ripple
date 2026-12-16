package com.ripple;

import org.springframework.context.event.EventListener;

public record RippleEventBridge(RippleTemplate template) {
    public record Outbox(Message message) {}

    @EventListener
    public void onOutbox(Outbox event) {
        template.send(event.message());
    }
}
