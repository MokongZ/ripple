package com.ripple.api;

/**
 * @version 1.0 @Author cxs @Description
 * @date 2023/8/31
 */
public record ConsumerResult(boolean receiveLater) {
    public static ConsumerResult fail() {
        return new ConsumerResult(true);
    }

    public static ConsumerResult success() {
        return new ConsumerResult(false);
    }

    public boolean isReceiveLater() {
        return receiveLater;
    }
}
