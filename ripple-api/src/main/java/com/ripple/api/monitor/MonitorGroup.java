package com.ripple.api.monitor;

import java.util.List;

/**
 * @version 1.0 @Author cxs @Description
 * @date 2023/9/2
 */
public record MonitorGroup(
        String topicName,
        String groupName,
        Long maxOffset,
        Long minOffset,
        Long stock,
        List<MonitorClient> clients) {
    public String getTopicName() {
        return topicName;
    }

    public String getGroupName() {
        return groupName;
    }

    public Long getMaxOffset() {
        return maxOffset;
    }

    public Long getMinOffset() {
        return minOffset;
    }

    public Long getStock() {
        return stock;
    }

    public List<MonitorClient> getClients() {
        return clients;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private String topicName;
        private String groupName;
        private Long maxOffset;
        private Long minOffset;
        private Long stock;
        private List<MonitorClient> clients;

        public Builder topicName(String value) {
            this.topicName = value;
            return this;
        }

        public Builder groupName(String value) {
            this.groupName = value;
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

        public Builder stock(Long value) {
            this.stock = value;
            return this;
        }

        public Builder clients(List<MonitorClient> value) {
            this.clients = value;
            return this;
        }

        public MonitorGroup build() {
            return new MonitorGroup(topicName, groupName, maxOffset, minOffset, stock, clients);
        }
    }
}
