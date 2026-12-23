package com.ripple.api;

import java.util.Objects;

/**
 * @version 1.0 @Author cxs @Description
 * @date 2023/8/31
 */
public final class SendResult {
    private final boolean success;
    private final String msgId;

    public SendResult(boolean success, String msgId) {
        this.success = success;
        this.msgId = msgId;
    }

    public SendResult(boolean success) {
        this(success, null);
    }

    public boolean success() {
        return success;
    }

    public String msgId() {
        return msgId;
    }

    public boolean isSuccess() {
        return success;
    }

    public String getMsgId() {
        return msgId;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof SendResult)) {
            return false;
        }
        SendResult that = (SendResult) o;
        return success == that.success && Objects.equals(msgId, that.msgId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(success, msgId);
    }

    @Override
    public String toString() {
        return "SendResult[success=" + success + ", msgId=" + msgId + "]";
    }
}
