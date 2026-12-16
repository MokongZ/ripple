package com.ripple.client.api.impl;

import com.ripple.api.Msg;
import com.ripple.api.SendResult;
import com.ripple.api.SimpleProducer;

import com.ripple.client.support.ProducerClient;

/**
 * @version 1.0
 * @Author cxs
 * @Description
 * @date 2023/8/31
 **/
public class SimpleProducerImpl implements SimpleProducer {

    private final ProducerClient producerClient;

    public SimpleProducerImpl(ProducerClient client) {
        this.producerClient = client;
    }

    @Override
    public SendResult send(Msg msg) {
        return producerClient.saveMsg(msg);
    }

}
