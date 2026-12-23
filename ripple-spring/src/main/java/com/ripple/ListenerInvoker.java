package com.ripple;

import com.fasterxml.jackson.databind.JavaType;
import org.springframework.aop.support.AopUtils;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

final class ListenerInvoker {
    private final Object bean;
    private final Method target;
    private final Method method;
    private final RippleJson json;
    private final JavaType type;

    ListenerInvoker(Object bean, Method target, RippleJson json) {
        this.bean = bean;
        this.target = target;
        this.json = json;
        method = AopUtils.selectInvocableMethod(target, bean.getClass());
        ReflectionUtils.makeAccessible(method);
        type = json.mapper().constructType(target.getGenericParameterTypes()[0]);
    }

    void invoke(StorageEngine.Delivery delivery) {
        try {
            Object argument;
            if (type.hasRawClass(StorageEngine.Delivery.class)) {
                argument = delivery;
            } else if (type.hasRawClass(String.class)) {
                argument = delivery.message().payload();
            } else {
                argument = json.mapper().readValue(delivery.message().payload(), type);
            }
            method.invoke(bean, argument);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof RuntimeException) {
                throw (RuntimeException) e.getCause();
            }
            throw new RippleException(
                    RippleFailure.Code.DELIVERY, "Listener failed " + target, e.getCause());
        } catch (Exception e) {
            throw new RippleException(RippleFailure.Code.DELIVERY, "Listener failed " + target, e);
        }
    }
}
