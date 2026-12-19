package com.ripple;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ripple.api.StreamAdmin;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.*;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationListener;
import org.springframework.context.PayloadApplicationEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;

import java.time.Duration;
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
    @ConditionalOnMissingBean
    StorageEngine rippleStorage(ApplicationContext application, Environment env) {
        StorageProvider provider =
                StorageProvider.select(env.getProperty("ripple.storage.type", ""));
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
            StorageEngine storage, Environment env, ObjectProvider<RippleObserver> observers) {
        DefaultBroker broker =
                new DefaultBroker(
                        storage,
                        env.getProperty("ripple.instance-id", ""),
                        env.getProperty("ripple.max-message-bytes", Integer.class, 4194304),
                        env.getProperty("ripple.notifications", Boolean.class, false),
                        env.getProperty("ripple.retention-seconds", Long.class, 0L),
                        env.getProperty(
                                "ripple.rule", RippleAdmin.Rule.class, RippleAdmin.Rule.FULL),
                        timing(env),
                        env.getProperty("ripple.max-in-flight", Integer.class, 0));
        observers.orderedStream().forEach(broker::observe);
        return broker;
    }

    private static BrokerTiming timing(Environment env) {
        return new BrokerTiming(
                Duration.ofMillis(env.getProperty("ripple.idle-poll-millis", Long.class, 200L)),
                Duration.ofSeconds(env.getProperty("ripple.heartbeat-seconds", Long.class, 10L)),
                Duration.ofSeconds(
                        env.getProperty("ripple.purge-interval-seconds", Long.class, 60L)),
                Duration.ofSeconds(
                        env.getProperty("ripple.shutdown-timeout-seconds", Long.class, 5L)));
    }

    @Bean
    RippleClient rippleClient(DefaultBroker broker, Environment env) {
        return new RippleClient(
                broker,
                env.getProperty("ripple.client.auto-create", Boolean.class, true),
                env.getProperty("ripple.client.max-retries", Integer.class, 3));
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
            ObjectProvider<TransactionChecker> checkers, Environment env) {
        return new TransactionRecovery(template, checkers.orderedStream().toList(),
                env.getProperty("ripple.transaction.poll-millis", Long.class, 1000L),
                env.getProperty("ripple.transaction.retry-millis", Long.class, 30000L),
                env.getProperty("ripple.transaction.max-checks", Integer.class, 0));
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

    // Outbox writes must stay on the transaction thread even with an async multicaster.
    @Bean
    ApplicationListener<PayloadApplicationEvent<RippleEventBridge.Outbox>> rippleOutboxListener(
            RippleEventBridge bridge) {
        return new ApplicationListener<PayloadApplicationEvent<RippleEventBridge.Outbox>>() {
            @Override
            public boolean supportsAsyncExecution() {
                return false;
            }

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
