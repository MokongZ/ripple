package com.ripple.api;

import java.util.Properties;

/**
 * @version 1.0 @Author cxs @Description
 * @date 2023/8/31
 */
public record Msg(
        String realTopic,
        String topic,
        String msgId,
        String body,
        int consumerTimes,
        String tags,
        Properties properties,
        long offset,
        boolean receiveLater,
        Long dbId) {
    public String getRealTopic() {
        return realTopic;
    }

    public String getTopic() {
        return topic;
    }

    public String getMsgId() {
        return msgId;
    }

    public String getBody() {
        return body;
    }

    public int getConsumerTimes() {
        return consumerTimes;
    }

    public String getTags() {
        return tags;
    }

    public Properties getProperties() {
        return properties;
    }

    public long getOffset() {
        return offset;
    }

    public boolean isReceiveLater() {
        return receiveLater;
    }

    public Long getDbId() {
        return dbId;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private String realTopic;
        private String topic;
        private String msgId;
        private String body;
        private int consumerTimes;
        private String tags;
        private Properties properties;
        private long offset;
        private boolean receiveLater;
        private Long dbId;

        public Builder realTopic(String value) {
            this.realTopic = value;
            return this;
        }

        public Builder topic(String value) {
            this.topic = value;
            return this;
        }

        public Builder msgId(String value) {
            this.msgId = value;
            return this;
        }

        public Builder body(String value) {
            this.body = value;
            return this;
        }

        public Builder consumerTimes(int value) {
            this.consumerTimes = value;
            return this;
        }

        public Builder tags(String value) {
            this.tags = value;
            return this;
        }

        public Builder properties(Properties value) {
            this.properties = value;
            return this;
        }

        public Builder offset(long value) {
            this.offset = value;
            return this;
        }

        public Builder receiveLater(boolean value) {
            this.receiveLater = value;
            return this;
        }

        public Builder dbId(Long value) {
            this.dbId = value;
            return this;
        }

        public Msg build() {
            return new Msg(
                    realTopic,
                    topic,
                    msgId,
                    body,
                    consumerTimes,
                    tags,
                    properties,
                    offset,
                    receiveLater,
                    dbId);
        }
    }
}
