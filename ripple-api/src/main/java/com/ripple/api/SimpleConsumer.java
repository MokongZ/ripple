package com.ripple.api;

/**
 * @version 1.0
 * @Author cxs
 * @Description
 * @date 2023/8/31
 **/
public interface SimpleConsumer extends LifeCycle {


    void register(SimpleListener simpleListener);

}
