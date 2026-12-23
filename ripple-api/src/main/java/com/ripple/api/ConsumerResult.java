package com.ripple.api;

import java.util.Objects;

/**
 * @version 1.0 @Author cxs @Description
 * @date 2023/8/31
 */
public final class ConsumerResult {
    private final boolean receiveLater;

    public ConsumerResult(boolean receiveLater) {
        this.receiveLater = receiveLater;
    }

    public static ConsumerResult fail() {
        return new ConsumerResult(true);
    }

    public static ConsumerResult success() {
        return new ConsumerResult(false);
    }

    public boolean receiveLater() {
        return receiveLater;
    }

    public boolean isReceiveLater() {
        return receiveLater;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ConsumerResult)) {
            return false;
        }
        ConsumerResult that = (ConsumerResult) o;
        return receiveLater == that.receiveLater;
    }

    @Override
    public int hashCode() {
        return Objects.hash(receiveLater);
    }

    @Override
    public String toString() {
        return "ConsumerResult[receiveLater=" + receiveLater + "]";
    }
}
