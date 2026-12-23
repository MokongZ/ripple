package com.ripple;

import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.context.ApplicationContext;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.scheduling.annotation.Async;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;

final class ListenerScanner {
    private final ApplicationContext context;
    private final DefaultBroker broker;
    private final RippleJson json;

    ListenerScanner(ApplicationContext context, DefaultBroker broker, RippleJson json) {
        this.context = context;
        this.broker = broker;
        this.json = json;
    }

    List<ListenerRegistration> scan() {
        DeliveryChecks checks = new DeliveryChecks(json, broker);
        List<ListenerRegistration> registrations = new ArrayList<>();
        HashSet<List<String>> registered = new HashSet<List<String>>();
        AutowireCapableBeanFactory factory = context.getAutowireCapableBeanFactory();
        if (!(factory instanceof ConfigurableListableBeanFactory)) {
            throw new RippleException(
                    RippleFailure.Code.CONFIGURATION, "Expected configurable bean factory");
        }
        ConfigurableListableBeanFactory beans = (ConfigurableListableBeanFactory) factory;
        // Resolve only lazy singleton candidates, leaving unrelated lazy beans untouched.
        for (String name : beans.getBeanDefinitionNames()) {
            if (beans.containsSingleton(name) || !beans.getBeanDefinition(name).isSingleton()) {
                continue;
            }
            Class<?> type = beans.getType(name, false);
            if (type != null
                    && Arrays.stream(type.getMethods())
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
                        || RippleStrings.isBlank(a.topic())
                        || RippleStrings.isBlank(a.group())
                        || a.leaseMillis() < 3
                        || (a.retryIntervalsMillis().length == 0 && a.maxRetries() < 0)
                        || !registered.add(Arrays.asList(a.topic(), a.group()))) {
                    throw new RippleArgumentException(
                            RippleFailure.Code.CONFIGURATION,
                            "Invalid or duplicate @RippleListener " + target);
                }
                validate(a, target, bean);
                ListenerInvoker invoker = new ListenerInvoker(bean, target, json);
                DeliveryHandler handler = ListenerHandler.create(a, broker, checks, invoker, context);
                registrations.add(ListenerRegistration.of(a, handler));
            }
        }
        return Collections.unmodifiableList(registrations);
    }

    private void validate(RippleListener a, Method target, Object bean) {
        if (a.strictSequence()
                && (!a.transactional()
                        || !a.tag().isEmpty()
                        || a.tags().length > 0
                        || !RippleStrings.isBlank(a.selector())
                        || a.failurePolicy() != RippleListener.FailurePolicy.BLOCK)) {
            throw new RippleArgumentException(
                    RippleFailure.Code.CONFIGURATION,
                    "Strict sequence requires transactional BLOCK without tag filtering");
        }
        if (!a.idempotentKey().isEmpty()
                && (!a.idempotent() || !a.idempotentKey().matches("#\\w+(\\.\\w+)+"))) {
            throw new RippleArgumentException(
                    RippleFailure.Code.CONFIGURATION,
                    "Expected idempotent=true and #payload.field");
        }
        if (a.idempotent() && a.strictSequence()) {
            throw new RippleArgumentException(
                    RippleFailure.Code.CONFIGURATION,
                    "Strict sequence already deduplicates deliveries");
        }
        if (AnnotatedElementUtils.findMergedAnnotation(target, Async.class) != null
                || AnnotatedElementUtils.findMergedAnnotation(
                        AopUtils.getTargetClass(bean), Async.class) != null) {
            throw new RippleArgumentException(
                    RippleFailure.Code.CONFIGURATION,
                    "@RippleListener cannot be @Async: " + target);
        }
    }
}
