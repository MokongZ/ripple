package com.ripple;

import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.context.ApplicationContext;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.scheduling.annotation.Async;

import java.lang.reflect.Method;
import java.util.*;

record ListenerScanner(ApplicationContext context, DefaultBroker broker, RippleJson json) {
    List<ListenerRegistration> scan() {
        DeliveryChecks checks = new DeliveryChecks(json, broker);
        List<ListenerRegistration> registrations = new ArrayList<>();
        HashSet<List<String>> registered = new HashSet<List<String>>();
        AutowireCapableBeanFactory factory = context.getAutowireCapableBeanFactory();
        if (!(factory
                instanceof
                ConfigurableListableBeanFactory beans)) {
            throw new RippleException(RippleFailure.Code.CONFIGURATION, "Expected configurable bean factory");
        }
        // Resolve only lazy singleton candidates, leaving unrelated lazy beans untouched.
        for (String name : beans.getBeanDefinitionNames()) {
            if (beans.containsSingleton(name) || !beans.getBeanDefinition(name).isSingleton()) {
                continue;
            }
            Class<?> type = beans.getType(name, false);
            if (type != null && Arrays.stream(type.getMethods())
                    .anyMatch(method -> method.isAnnotationPresent(RippleListener.class))) {
                beans.getBean(name);
            }
        }
        for (String name : beans.getSingletonNames()) {
            Object bean = beans.getSingleton(name);
            if (bean == null) {
                continue;
            }
            for (Method target : AopUtils.getTargetClass(bean).getMethods()) {
                RippleListener a = target.getAnnotation(RippleListener.class);
                if (a == null || target.isBridge()) {
                    continue;
                }
                if (target.getParameterCount() != 1
                    || target.getReturnType() != void.class
                    || a.concurrency() < 1
                    || a.topic().isBlank() || a.group().isBlank() || a.leaseMillis() < 3
                    || (a.retryIntervalsMillis().length == 0 && a.maxRetries() < 0)
                    || !registered.add(List.of(a.topic(), a.group()))) {
                    throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION,
                            "Invalid or duplicate @RippleListener " + target);
                }
                validate(a, target, bean);
                ListenerInvoker invoker = new ListenerInvoker(bean, target, json);
                DeliveryHandler handler = ListenerHandler.create(a, broker, checks, invoker, context);
                registrations.add(ListenerRegistration.of(a, handler));
            }
        }
        return List.copyOf(registrations);
    }

    private void validate(RippleListener a, Method target, Object bean) {
        if (a.strictSequence()
            && (!a.transactional()
                || !a.tag().isEmpty() || a.tags().length > 0 || !a.selector().isBlank()
                || a.failurePolicy() != RippleListener.FailurePolicy.BLOCK)) {
            throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION,
                    "Strict sequence requires transactional BLOCK without tag filtering");
        }
        if (!a.idempotentKey().isEmpty() && (!a.idempotent()
                || !a.idempotentKey().matches("#\\w+(\\.\\w+)+"))) {
            throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "Expected idempotent=true and #payload.field");
        }
        if (a.idempotent() && a.strictSequence()) {
            throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "Strict sequence already deduplicates deliveries");
        }
        if (AnnotatedElementUtils.findMergedAnnotation(target, Async.class) != null
                || AnnotatedElementUtils.findMergedAnnotation(
                        AopUtils.getTargetClass(bean), Async.class) != null) {
            throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "@RippleListener cannot be @Async: " + target);
        }
    }
}
