package com.ripple.api.monitor;

import java.util.List;

/**
 * @version 1.0 @Author cxs @Description
 * @date 2023/9/2
 */
public record MonitorTopic(
        String topicName, Long maxOffset, Long minOffset, List<MonitorGroup> groups) {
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
