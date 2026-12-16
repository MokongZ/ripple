package com.ripple;

import com.fasterxml.jackson.databind.JavaType;
import com.ripple.api.GroupType;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.context.*;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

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
        ArrayList<Runnable> registrations = new ArrayList<Runnable>();
        HashSet<List<String>> registered = new HashSet<List<String>>();
        AutowireCapableBeanFactory factory = context.getAutowireCapableBeanFactory();
        if (!(factory
                instanceof
                org.springframework.beans.factory.config.ConfigurableListableBeanFactory beans)) {
            throw new IllegalStateException("Expected configurable bean factory");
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
                org.springframework.util.ReflectionUtils.makeAccessible(method);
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
                TransactionTemplate tx = a.transactional() ? transaction() : null;
                if (tx != null
                    && (target.isAnnotationPresent(
                        org.springframework.scheduling.annotation.Async.class)
                        || target.getDeclaringClass()
                                .isAnnotationPresent(
                                        org.springframework.scheduling.annotation.Async
                                                .class))) {
                    throw new IllegalArgumentException("Transactional listener cannot be async");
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
                                    if (!a.strictSequence() || advance(d)) {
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

    private boolean advance(StorageEngine.Delivery d) {
        Map<String, String> headers = d.message().headers();
        String stream = headers.get("ripple.stream");
        long number;
        try {
            number = Long.parseLong(headers.get("ripple.sequence"));
        } catch (NumberFormatException e) {
            throw new UnprocessableMessageException("Missing sequence");
        }
        if (stream == null || stream.isBlank() || number < 1 || d.message().orderKey() != null) {
            throw new UnprocessableMessageException(
                    "Invalid stream identity or conflicting order key");
        }
        return broker.storage().advanceSequence(d, stream, number);
    }

    private org.springframework.transaction.support.TransactionTemplate transaction() {
        DataSource source = context.getBean(RippleAutoConfiguration.class).transactionSource();
        if (!(source
                instanceof
                org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy proxy)
                || !broker.storage().usesResource(source)) {
            throw new IllegalStateException(
                    "Transactional delivery requires the auto-configured JDBC storage");
        }
        PlatformTransactionManager manager =
                context.getBean(org.springframework.transaction.PlatformTransactionManager.class);
        if (!(manager
                instanceof
                org.springframework.jdbc.datasource.DataSourceTransactionManager jdbc)
            || jdbc.getDataSource() != proxy.getTargetDataSource()) {
            throw new IllegalStateException("Use the same JDBC transaction manager as RippleMQ");
        }
        return new org.springframework.transaction.support.TransactionTemplate(manager);
    }

    public synchronized void stop() {
        running = false;
        broker.stop();
    }
}
