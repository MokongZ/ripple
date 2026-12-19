package com.ripple;

import com.fasterxml.jackson.databind.JavaType;
import com.ripple.api.GroupType;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.context.*;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.scheduling.annotation.Async;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.*;
import java.time.Duration;
import java.util.*;
import javax.sql.DataSource;

public final class RippleListeners implements SmartLifecycle {
    private final ApplicationContext context;
    private final DefaultBroker broker;
    private final RippleJson json;
    private volatile boolean running;

    RippleListeners(ApplicationContext context, DefaultBroker broker, RippleJson json) {
        this.context = context;
        this.broker = broker;
        this.json = json;
    }

    public boolean isRunning() {
        return running;
    }

    public synchronized void start() {
        if (running) {
            return;
        }
        DeliveryChecks checks = new DeliveryChecks(json, broker);
        ArrayList<Runnable> registrations = new ArrayList<Runnable>();
        HashSet<List<String>> registered = new HashSet<List<String>>();
        AutowireCapableBeanFactory factory = context.getAutowireCapableBeanFactory();
        if (!(factory
                instanceof
                ConfigurableListableBeanFactory beans)) {
            throw new IllegalStateException("Expected configurable bean factory");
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
                    || !registered.add(List.of(a.topic(), a.group()))) {
                    throw new IllegalArgumentException(
                            "Invalid or duplicate @RippleListener " + target);
                }
                Method method = AopUtils.selectInvocableMethod(target, bean.getClass());
                ReflectionUtils.makeAccessible(method);
                JavaType type = json.mapper().constructType(target.getGenericParameterTypes()[0]);
                GroupType mode = a.broadcast() ? GroupType.BROADCASTING : GroupType.CLUSTER;
                long[] steps = a.retryIntervalsMillis();
                RetryPolicy policy =
                        steps.length == 0
                                ? new RetryPolicy(
                                Duration.ofMillis(a.retryMillis()),
                                a.retryMultiplier(),
                                Duration.ofMillis(a.maxRetryMillis()),
                                a.retryMode())
                                : RetryPolicy.ladder(steps);
                int retries = steps.length == 0 ? a.maxRetries() : steps.length;
                if (a.strictSequence()
                    && (!a.transactional()
                        || !a.tag().isEmpty()
                        || a.failurePolicy() != RippleListener.FailurePolicy.BLOCK)) {
                    throw new IllegalArgumentException(
                            "Strict sequence requires transactional BLOCK without tag filtering");
                }
                if (!a.idempotentKey().isEmpty() && (!a.idempotent()
                        || !a.idempotentKey().matches("#\\w+(\\.\\w+)+"))) {
                    throw new IllegalArgumentException("Expected idempotent=true and #payload.field");
                }
                if (a.idempotent() && a.strictSequence()) {
                    throw new IllegalArgumentException("Strict sequence already deduplicates deliveries");
                }
                TransactionTemplate tx = (a.transactional() || a.idempotent()) ? transaction() : null;
                if (AnnotatedElementUtils.findMergedAnnotation(target, Async.class) != null
                        || AnnotatedElementUtils.findMergedAnnotation(
                                AopUtils.getTargetClass(bean), Async.class) != null) {
                    throw new IllegalArgumentException("@RippleListener cannot be @Async: " + target);
                }
                DeliveryHandler handler =
                        new DeliveryHandler() {
                            public boolean acknowledges() {
                                return tx != null;
                            }

                            public boolean skipOnFailure() {
                                return a.failurePolicy() == RippleListener.FailurePolicy.SKIP;
                            }

                            public void accept(StorageEngine.Delivery d) {
                                if (tx == null) {
                                    invoke(d);
                                    return;
                                }
                                tx.executeWithoutResult(status -> {
                                    if (!a.strictSequence() || checks.advance(d)) {
                                        invoke(d);
                                    }
                                    if (status.isRollbackOnly() || !broker.storage().ack(d)) {
                                        throw new IllegalStateException(
                                                "Rollback or stale delivery");
                                    }
                                });
                            }

                            private void invoke(StorageEngine.Delivery d) {
                                if (!a.tag().isEmpty()
                                    && !a.tag().equals(d.message().headers().get("tag"))) {
                                    return;
                                }
                                if (a.idempotent() && !broker.storage().beginConsumption(
                                        d, checks.consumerKey(d, a.idempotentKey()))) {
                                    return;
                                }
                                try {
                                    Object value =
                                            type.hasRawClass(StorageEngine.Delivery.class)
                                                    ? d
                                                    : type.hasRawClass(String.class)
                                                    ? d.message().payload()
                                                    : json.mapper()
                                                    .readValue(
                                                            d.message().payload(),
                                                            type);
                                    method.invoke(bean, value);
                                } catch (InvocationTargetException e) {
                                    if (e.getCause() instanceof RuntimeException cause) {
                                        throw cause;
                                    }
                                    throw new IllegalStateException(
                                            "Listener failed " + target, e.getCause());
                                } catch (Exception e) {
                                    throw new IllegalStateException("Listener failed " + target, e);
                                }
                            }
                        };
                registrations.add(() ->
                        broker.subscribe(
                                a.topic(),
                                a.group(),
                                mode,
                                a.concurrency(),
                                Duration.ofMillis(a.leaseMillis()),
                                policy,
                                retries,
                                handler));
            }
        }
        broker.start();
        try {
            registrations.forEach(Runnable::run);
            running = true;
        } catch (RuntimeException | Error e) {
            broker.stop();
            throw e;
        }
    }

    private TransactionTemplate transaction() {
        DataSource source = context.getBean(RippleAutoConfiguration.class).transactionSource();
        if (!(source
                instanceof
                TransactionAwareDataSourceProxy proxy)
                || !broker.storage().usesResource(source)) {
            throw new IllegalStateException(
                    "Transactional delivery requires the auto-configured JDBC storage");
        }
        PlatformTransactionManager manager =
                context.getBean(PlatformTransactionManager.class);
        if (!(manager
                instanceof
                DataSourceTransactionManager jdbc)
            || jdbc.getDataSource() != proxy.getTargetDataSource()) {
            throw new IllegalStateException("Use the same JDBC transaction manager as RippleMQ");
        }
        return new TransactionTemplate(manager);
    }

    public synchronized void stop() {
        running = false;
        broker.stop();
    }
}
