package com.ripple;

import com.ripple.redis.*;

import org.redisson.Redisson;
import org.redisson.api.RTopic;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.redisson.config.Config;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.env.Environment;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.function.IntSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;

@AutoConfiguration
@ConditionalOnProperty(name = "ripple.storage.mysql.redis-url")
public class MysqlRedisConfiguration {

    @Bean(destroyMethod = "shutdown")
    @Lazy
    RedissonClient rippleRedisson(Environment env) {
        Config config = new Config();
        config.useSingleServer()
                .setAddress(env.getRequiredProperty("ripple.storage.mysql.redis-url"))
                .setUsername(env.getProperty("ripple.storage.mysql.redis-username"))
                .setPassword(env.getProperty("ripple.storage.mysql.redis-password"));
        return Redisson.create(config);
    }

    @Bean
    @Lazy
    RedisSupport rippleRedisSupport(
            @Qualifier("rippleRedisson") RedissonClient client,
            Environment env) {
        return new RedisSupport(client, namespace(env));
    }

    private String namespace(Environment env) {
        return env.getProperty("ripple.storage.mysql.redis-namespace", "ripple");
    }

    @Bean
    @Lazy
    MysqlCoordination mysqlCoordination(
            RedisSupport redis,
            RippleSettings settings,
            Environment env,
            @Qualifier("rippleRedisson") RedissonClient client) {
        RTopic topic = client.getTopic(namespace(env) + ":wake", StringCodec.INSTANCE);
        boolean notifications = settings.notifications();
        return new MysqlCoordination() {
            private void publish() {
                // Polling remains authoritative if a notification is lost.
                try {
                    topic.publishAsync("ready");
                } catch (RuntimeException e) {
                    Logger.getLogger("com.ripple")
                            .log(Level.WARNING, "Redis notification unavailable", e);
                }
            }

            @Override
            public void signal() {
                if (!notifications) {
                    return;
                }
                if (TransactionSynchronizationManager.isSynchronizationActive()) {
                    TransactionSynchronizationManager.registerSynchronization(
                            new TransactionSynchronization() {
                                @Override
                                public void afterCommit() {
                                    publish();
                                }
                            });
                } else {
                    publish();
                }
            }

            @Override
            public AutoCloseable listen(Runnable wake) {
                int id = topic.addListener(String.class, (channel, value) -> wake.run());
                return () -> topic.removeListener(id);
            }

            @Override
            public int purge(IntSupplier cleanup) {
                try {
                    return redis.lockAndExecute(cleanup::getAsInt, "purge", 0);
                } catch (LockFailException busy) {
                    return 0;
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Cleanup interrupted", interrupted);
                }
            }
        };
    }
}
