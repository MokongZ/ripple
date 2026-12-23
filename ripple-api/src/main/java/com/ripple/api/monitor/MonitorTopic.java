package com.ripple.api.monitor;

import java.util.List;
import java.util.Objects;

/**
 * @version 1.0 @Author cxs @Description
 * @date 2023/9/2
 */
public final class MonitorTopic {
    private final String topicName;
    private final Long maxOffset;
    private final Long minOffset;
    private final List<MonitorGroup> groups;

    public MonitorTopic(
            String topicName, Long maxOffset, Long minOffset, List<MonitorGroup> groups) {
        this.topicName = topicName;
        this.maxOffset = maxOffset;
        this.minOffset = minOffset;
        this.groups = groups;
    }

    public String topicName() {
        return topicName;
    }

    public Long maxOffset() {
        return maxOffset;
    }

    public Long minOffset() {
        return minOffset;
    }

    public List<MonitorGroup> groups() {
        return groups;
    }

    public String getTopicName() {
        return topicName;
    }

    public Long getMaxOffset() {
        return maxOffset;
    }

    public Long getMinOffset() {
        return minOffset;
    }

    public List<MonitorGroup> getGroups() {
        return groups;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof MonitorTopic)) {
            return false;
        }
        MonitorTopic that = (MonitorTopic) o;
        return Objects.equals(topicName, that.topicName)
                && Objects.equals(maxOffset, that.maxOffset)
                && Objects.equals(minOffset, that.minOffset)
                && Objects.equals(groups, that.groups);
    }

    @Override
    public int hashCode() {
        return Objects.hash(topicName, maxOffset, minOffset, groups);
    }

    @Override
    public String toString() {
        return "MonitorTopic[topicName=" + topicName + ", maxOffset=" + maxOffset
                + ", minOffset=" + minOffset + ", groups=" + groups + "]";
    }

    public static final class Builder {
        private String topicName;
        private Long maxOffset;
        private Long minOffset;
        private List<MonitorGroup> groups;

        public Builder topicName(String value) {
            this.topicName = value;
            return this;
        }

        public Builder maxOffset(Long value) {
            this.maxOffset = value;
            return this;
        }

        public Builder minOffset(Long value) {
            this.minOffset = value;
            return this;
        }

        public Builder groups(List<MonitorGroup> value) {
            this.groups = value;
            return this;
        }

        public MonitorTopic build() {
            return new MonitorTopic(topicName, maxOffset, minOffset, groups);
        }
    }
}
