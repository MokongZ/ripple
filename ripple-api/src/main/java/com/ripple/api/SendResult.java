package com.ripple.api;

/**
 * @version 1.0 @Author cxs @Description
 * @date 2023/8/31
 */
public record SendResult(boolean success, String msgId) {
    public SendResult(boolean success) {
        this(success, null);
    }

    public boolean isSuccess() {
        return success;
    }

    public String getMsgId() {
        return msgId;
    }
}
