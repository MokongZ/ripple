package com.ripple.api.monitor;

/**
 * @version 1.0 @Author cxs @Description
 * @date 2023/9/2
 */
public record MonitorClient(String groupName, String clientId, String renewTime) {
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
