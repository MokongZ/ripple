package com.ripple.api;

import java.util.Objects;
import java.util.Properties;

/**
 * @version 1.0 @Author cxs @Description
 * @date 2023/8/31
 */
public final class Msg {
    private final String realTopic;
    private final String topic;
    private final String msgId;
    private final String body;
    private final int consumerTimes;
    private final String tags;
    private final Properties properties;
    private final long offset;
    private final boolean receiveLater;
    private final Long dbId;

    public Msg(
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
        this.realTopic = realTopic;
        this.topic = topic;
        this.msgId = msgId;
        this.body = body;
        this.consumerTimes = consumerTimes;
        this.tags = tags;
        this.properties = properties;
        this.offset = offset;
        this.receiveLater = receiveLater;
        this.dbId = dbId;
    }

    public String realTopic() {
        return realTopic;
    }

    public String topic() {
        return topic;
    }

    public String msgId() {
        return msgId;
    }

    public String body() {
        return body;
    }

    public int consumerTimes() {
        return consumerTimes;
    }

    public String tags() {
        return tags;
    }

    public Properties properties() {
        return properties;
    }

    public long offset() {
        return offset;
    }

    public boolean receiveLater() {
        return receiveLater;
    }

    public Long dbId() {
        return dbId;
    }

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

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Msg)) {
            return false;
        }
        Msg that = (Msg) o;
        return consumerTimes == that.consumerTimes
                && offset == that.offset
                && receiveLater == that.receiveLater
                && Objects.equals(realTopic, that.realTopic)
                && Objects.equals(topic, that.topic)
                && Objects.equals(msgId, that.msgId)
                && Objects.equals(body, that.body)
                && Objects.equals(tags, that.tags)
                && Objects.equals(properties, that.properties)
                && Objects.equals(dbId, that.dbId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(realTopic, topic, msgId, body, consumerTimes, tags,
                properties, offset, receiveLater, dbId);
    }

    @Override
    public String toString() {
        return "Msg[realTopic=" + realTopic + ", topic=" + topic + ", msgId=" + msgId
                + ", body=" + body + ", consumerTimes=" + consumerTimes + ", tags=" + tags
                + ", properties=" + properties + ", offset=" + offset
                + ", receiveLater=" + receiveLater + ", dbId=" + dbId + "]";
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
