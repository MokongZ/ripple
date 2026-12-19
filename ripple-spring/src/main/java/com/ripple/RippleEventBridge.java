package com.ripple;

public record RippleEventBridge(RippleTemplate template) {
    public void onOutbox(Outbox event) {
        template.send(event.message());
    }

    public record Outbox(Message message) {
    }
}
