package com.ripple;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ripple.api.StreamAdmin;

import org.aopalliance.intercept.MethodInterceptor;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.context.event.ApplicationEventMulticaster;
import org.springframework.context.support.AbstractApplicationContext;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.*;
import org.springframework.boot.jdbc.metadata.DataSourcePoolMetadata;
import org.springframework.boot.jdbc.metadata.DataSourcePoolMetadataProvider;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationListener;
import org.springframework.context.PayloadApplicationEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.lang.reflect.Modifier;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.stream.Collectors;
import javax.sql.DataSource;

@AutoConfiguration(
        afterName = {
                "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration",
                "org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration"
        })
@ConditionalOnProperty(name = "ripple.enabled", matchIfMissing = true)
public class RippleAutoConfiguration {
    private DataSource transactionSource;

    DataSource transactionSource() {
        return transactionSource;
    }

    @Bean
    RippleSettings rippleSettings(Environment env) {
        return RippleSettings.read(env);
    }

    @Bean
    @ConditionalOnMissingBean
    StorageEngine rippleStorage(ApplicationContext application, Environment env, RippleSettings settings) {
        StorageProvider provider = StorageProvider.select(settings.storageType(), application.getClassLoader());
        return provider.open(
                new StorageContext(
                        key ->
                                env.getProperty(
                                        "ripple.storage." + provider.name() + "." + key,
                                        env.getProperty("ripple.storage." + key)),
                        type ->
                                type == DataSource.class
                                        ? (transactionSource =
                                        new TransactionAwareDataSourceProxy(
                                                application.getBean(DataSource.class)))
                                        : application.getBean(type)));
    }

    @Bean
    DefaultBroker rippleBroker(
            StorageEngine storage, RippleSettings settings, ObjectProvider<RippleObserver> observers,
            ObjectProvider<DataSourcePoolMetadataProvider> pools) {
        FlowPolicy limits = settings.flow();
        int reserve = settings.reserveConnections();
        DataSourcePoolMetadata pool = reserve == 0 ? null : monitoredPool(pools, reserve);
        if (pool != null) {
            // Concurrent entrants may all sample the same active count before borrowing.
            int ceiling = pool.getMax() - reserve;
            if (limits.maxStorageInFlight() == 0 || limits.maxStorageInFlight() > ceiling) {
                limits = new FlowPolicy(limits.producerQps(), limits.consumerQps(), limits.maxAsync(), ceiling,
                        limits.maxBacklog(), limits.failureThreshold(), limits.cooldownMillis(),
                        limits.topicProducerQps(), limits.topicConsumerQps(), limits.groupConsumerQps());
            }
        }
        DefaultBroker broker = new DefaultBroker(storage, settings.instance(), settings.maxBytes(),
                settings.notifications(), settings.retention(), settings.rule(), settings.timing(),
                settings.maxInFlight(), settings.sendPolicy(), limits);
        if (pool != null && transactionSource instanceof TransactionAwareDataSourceProxy) {
            TransactionAwareDataSourceProxy proxy = (TransactionAwareDataSourceProxy) transactionSource;
            broker.flow().storageAvailable(() -> {
                if (TransactionSynchronizationManager.hasResource(proxy.getTargetDataSource())) {
                    return true;
                }
                Integer active = pool.getActive();
                Integer maximum = pool.getMax();
                return active != null && maximum != null && active < maximum - reserve;
            });
        }
        observers.orderedStream().forEach(broker::observe);
        return broker;
    }

    private DataSourcePoolMetadata monitoredPool(ObjectProvider<DataSourcePoolMetadataProvider> pools,
                                                 int reserve) {
        if (transactionSource instanceof TransactionAwareDataSourceProxy) {
            TransactionAwareDataSourceProxy proxy = (TransactionAwareDataSourceProxy) transactionSource;
            DataSource source = proxy.getTargetDataSource();
            // Lazy pools expose neither live usage nor their effective defaults until first use.
            try (Connection connection = source.getConnection()) {
                if (connection.isClosed()) {
                    throw new SQLException("Pool returned a closed connection");
                }
            } catch (SQLException failure) {
                throw new RippleException(RippleFailure.Code.STORAGE, "Cannot initialize monitored pool", failure);
            }
            for (DataSourcePoolMetadataProvider provider : pools) {
                DataSourcePoolMetadata pool = provider.getDataSourcePoolMetadata(source);
                if (pool != null && pool.getMax() != null && pool.getMax() > reserve
                        && pool.getActive() != null) {
                    return pool;
                }
            }
        }
        throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION,
                "ripple.flow.reserve-connections requires a monitored JDBC pool with a larger maximum");
    }

    @Bean
    RippleClient rippleClient(DefaultBroker broker, RippleSettings settings) {
        return new RippleClient(broker, settings.autoCreate(), settings.retries());
    }

    @Bean
    @Lazy
    StreamAdmin streamAdmin(RippleClient client) {
        return new StreamAdminImpl(client.broker(), client.autoCreate());
    }

    @Bean
    RippleTemplate rippleTemplate(DefaultBroker broker) {
        return new RippleTemplate(broker);
    }

    @Bean
    TransactionRecovery rippleTransactionRecovery(RippleTemplate template,
            ObjectProvider<TransactionChecker> checkers, RippleSettings settings) {
        return new TransactionRecovery(template,
                checkers.orderedStream().collect(Collectors.toList()),
                settings.pollMillis(), settings.retryMillis(), settings.maxChecks());
    }

    @Bean
    RippleJson rippleJson(ObjectProvider<ObjectMapper> mapper) {
        return new RippleJson(
                mapper.getIfAvailable(() -> new ObjectMapper().findAndRegisterModules()));
    }

    @Bean
    RippleListeners rippleListeners(
            ApplicationContext context, DefaultBroker broker, RippleJson json) {
        return new RippleListeners(context, broker, json);
    }

    // Spring 5.3 cannot opt a listener out of an async executor. Intercept publication
    // before the custom multicaster queues its listeners, leaving their dispatch intact.
    @Bean
    static BeanPostProcessor rippleOutboxMulticaster(ObjectProvider<RippleEventBridge> bridge) {
        return new BeanPostProcessor() {
            @Override
            public Object postProcessAfterInitialization(Object bean, String name) {
                if (!AbstractApplicationContext.APPLICATION_EVENT_MULTICASTER_BEAN_NAME.equals(name)
                        || !(bean instanceof ApplicationEventMulticaster)) {
                    return bean;
                }
                ProxyFactory proxy = new ProxyFactory(bean);
                proxy.setProxyTargetClass(!Modifier.isFinal(bean.getClass().getModifiers()));
                proxy.addAdvice((MethodInterceptor) invocation -> {
                    if ("multicastEvent".equals(invocation.getMethod().getName())
                            && invocation.getArguments()[0] instanceof PayloadApplicationEvent) {
                        Object payload = ((PayloadApplicationEvent<?>) invocation.getArguments()[0]).getPayload();
                        if (payload instanceof RippleEventBridge.Outbox) {
                            bridge.getObject().onOutbox((RippleEventBridge.Outbox) payload);
                        }
                    }
                    return invocation.proceed();
                });
                return proxy.getProxy();
            }
        };
    }

    // The default multicaster is created directly by the context and runs synchronously.
    @ConditionalOnMissingBean(name = AbstractApplicationContext.APPLICATION_EVENT_MULTICASTER_BEAN_NAME,
            search = SearchStrategy.CURRENT)
    @Bean
    ApplicationListener<PayloadApplicationEvent<RippleEventBridge.Outbox>> rippleOutboxListener(
            RippleEventBridge bridge) {
        return new ApplicationListener<PayloadApplicationEvent<RippleEventBridge.Outbox>>() {
            @Override
            public void onApplicationEvent(PayloadApplicationEvent<RippleEventBridge.Outbox> event) {
                bridge.onOutbox(event.getPayload());
            }
        };
    }

    @Bean
    RippleEventBridge rippleEventBridge(RippleTemplate template) {
        return new RippleEventBridge(template);
    }
}
