package com.ripple;

import java.util.Objects;

public final class RippleEventBridge {
    private final RippleTemplate template;

    public RippleEventBridge(RippleTemplate template) {
        this.template = template;
    }

    public RippleTemplate template() {
        return template;
    }

    public void onOutbox(Outbox event) {
        template.send(event.message());
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof RippleEventBridge)) {
            return false;
        }
        RippleEventBridge that = (RippleEventBridge) o;
        return Objects.equals(template, that.template);
    }

    @Override
    public int hashCode() {
        return Objects.hash(template);
    }

    @Override
    public String toString() {
        return "RippleEventBridge[template=" + template + "]";
    }

    public static final class Outbox {
        private final Message message;

        public Outbox(Message message) {
            this.message = message;
        }

        public Message message() {
            return message;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Outbox)) {
                return false;
            }
            Outbox that = (Outbox) o;
            return Objects.equals(message, that.message);
        }

        @Override
        public int hashCode() {
            return Objects.hash(message);
        }

        @Override
        public String toString() {
            return "Outbox[message=" + message + "]";
        }
    }
}
