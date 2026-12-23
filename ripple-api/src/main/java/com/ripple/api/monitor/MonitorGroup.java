package com.ripple.api.monitor;

import java.util.List;
import java.util.Objects;

/**
 * @version 1.0 @Author cxs @Description
 * @date 2023/9/2
 */
public final class MonitorGroup {
    private final String topicName;
    private final String groupName;
    private final Long maxOffset;
    private final Long minOffset;
    private final Long stock;
    private final List<MonitorClient> clients;

    public MonitorGroup(
            String topicName,
            String groupName,
            Long maxOffset,
            Long minOffset,
            Long stock,
            List<MonitorClient> clients) {
        this.topicName = topicName;
        this.groupName = groupName;
        this.maxOffset = maxOffset;
        this.minOffset = minOffset;
        this.stock = stock;
        this.clients = clients;
    }

    public String topicName() {
        return topicName;
    }

    public String groupName() {
        return groupName;
    }

    public Long maxOffset() {
        return maxOffset;
    }

    public Long minOffset() {
        return minOffset;
    }

    public Long stock() {
        return stock;
    }

    public List<MonitorClient> clients() {
        return clients;
    }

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

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof MonitorGroup)) {
            return false;
        }
        MonitorGroup that = (MonitorGroup) o;
        return Objects.equals(topicName, that.topicName)
                && Objects.equals(groupName, that.groupName)
                && Objects.equals(maxOffset, that.maxOffset)
                && Objects.equals(minOffset, that.minOffset)
                && Objects.equals(stock, that.stock)
                && Objects.equals(clients, that.clients);
    }

    @Override
    public int hashCode() {
        return Objects.hash(topicName, groupName, maxOffset, minOffset, stock, clients);
    }

    @Override
    public String toString() {
        return "MonitorGroup[topicName=" + topicName + ", groupName=" + groupName
                + ", maxOffset=" + maxOffset + ", minOffset=" + minOffset
                + ", stock=" + stock + ", clients=" + clients + "]";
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
