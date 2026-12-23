package com.ripple.api.monitor;

import java.util.Objects;

/**
 * @version 1.0 @Author cxs @Description
 * @date 2023/9/2
 */
public final class MonitorClient {
    private final String groupName;
    private final String clientId;
    private final String renewTime;

    public MonitorClient(String groupName, String clientId, String renewTime) {
        this.groupName = groupName;
        this.clientId = clientId;
        this.renewTime = renewTime;
    }

    public String groupName() {
        return groupName;
    }

    public String clientId() {
        return clientId;
    }

    public String renewTime() {
        return renewTime;
    }

    public String getGroupName() {
        return groupName;
    }

    public String getClientId() {
        return clientId;
    }

    public String getRenewTime() {
        return renewTime;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof MonitorClient)) {
            return false;
        }
        MonitorClient that = (MonitorClient) o;
        return Objects.equals(groupName, that.groupName)
                && Objects.equals(clientId, that.clientId)
                && Objects.equals(renewTime, that.renewTime);
    }

    @Override
    public int hashCode() {
        return Objects.hash(groupName, clientId, renewTime);
    }

    @Override
    public String toString() {
        return "MonitorClient[groupName=" + groupName + ", clientId=" + clientId
                + ", renewTime=" + renewTime + "]";
    }

    public static final class Builder {
        private String groupName;
        private String clientId;
        private String renewTime;

        public Builder groupName(String value) {
            this.groupName = value;
            return this;
        }

        public Builder clientId(String value) {
            this.clientId = value;
            return this;
        }

        public Builder renewTime(String value) {
            this.renewTime = value;
            return this;
        }

        public MonitorClient build() {
            return new MonitorClient(groupName, clientId, renewTime);
        }
    }
}
