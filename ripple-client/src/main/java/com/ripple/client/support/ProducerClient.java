package com.ripple.client.support;

import com.ripple.api.LifeCycle;
import com.ripple.api.Msg;
import com.ripple.api.SendResult;

public interface ProducerClient extends LifeCycle {

    SendResult saveMsg(Msg msg);
}
