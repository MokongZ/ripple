package com.ripple;

import org.springframework.context.event.EventListener;

public record RippleEventBridge(RippleTemplate template) {
    @EventListener
    public void onOutbox(Outbox event) {
        template.send(event.message());
    }

    public record Outbox(Message message) {
    }
}
