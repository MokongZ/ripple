package com.ripple.client.support;

import com.ripple.api.GroupType;
import com.ripple.api.LifeCycle;
import com.ripple.api.SimpleListener;

/**
 * @version 1.0 @Author cxs @Description
 * @date 2023/8/31
 */
public interface ConsumerClient extends LifeCycle {

    void setListener(
            SimpleListener simpleListener, String groupName, String topicName, GroupType groupType);

    void setThreadNum(int num);
}
