package com.ripple;

import org.springframework.context.ApplicationContext;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;

record ListenerHandler(RippleListener annotation, DefaultBroker broker, DeliveryChecks checks,
                       ListenerInvoker invoker, TransactionTemplate tx, MessageFilter filter) implements DeliveryHandler {
    static ListenerHandler create(RippleListener annotation, DefaultBroker broker, DeliveryChecks checks,
                                  ListenerInvoker invoker, ApplicationContext context) {
        TransactionTemplate tx = annotation.transactional() || annotation.idempotent()
                ? transaction(context, broker) : null;
        return new ListenerHandler(annotation, broker, checks, invoker, tx, MessageFilter.compile(annotation));
    }

    @Override
    public String subscriptionContract() {
        return filter.contract();
    }

    @Override
    public boolean acknowledges() {
        return tx != null;
    }

    @Override
    public boolean skipOnFailure() {
        return annotation.failurePolicy() == RippleListener.FailurePolicy.SKIP;
    }

    @Override
    public void accept(StorageEngine.Delivery d) {
        if (tx == null) {
            invoke(d);
            return;
        }
        tx.executeWithoutResult(status -> {
            if (!annotation.strictSequence() || checks.advance(d)) {
                invoke(d);
            }
            if (status.isRollbackOnly() || !broker.storage().ack(d)) {
                throw new RippleException(RippleFailure.Code.DELIVERY,
                        "Rollback or stale delivery");
            }
        });
    }

    private void invoke(StorageEngine.Delivery d) {
        if (!filter.matches(d.message())) {
            return;
        }
        if (annotation.idempotent() && !broker.storage().beginConsumption(
                d, checks.consumerKey(d, annotation.idempotentKey()))) {
            return;
        }
        invoker.invoke(d);
    }

    private static TransactionTemplate transaction(ApplicationContext context, DefaultBroker broker) {
        DataSource source = context.getBean(RippleAutoConfiguration.class).transactionSource();
        if (!(source
                instanceof
                TransactionAwareDataSourceProxy proxy)
                || !broker.storage().usesResource(source)) {
            throw new RippleException(RippleFailure.Code.TRANSACTION_REQUIRED,
                    "Transactional delivery requires the auto-configured JDBC storage");
        }
        PlatformTransactionManager manager =
                context.getBean(PlatformTransactionManager.class);
        if (!(manager
                instanceof
                DataSourceTransactionManager jdbc)
            || jdbc.getDataSource() != proxy.getTargetDataSource()) {
            throw new RippleException(RippleFailure.Code.TRANSACTION_REQUIRED, "Use the same JDBC transaction manager as RippleMQ");
        }
        return new TransactionTemplate(manager);
    }
}
