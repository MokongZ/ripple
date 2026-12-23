package com.ripple;

import org.springframework.context.ApplicationContext;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;

final class ListenerHandler implements DeliveryHandler {
    private final RippleListener annotation;
    private final DefaultBroker broker;
    private final DeliveryChecks checks;
    private final ListenerInvoker invoker;
    private final TransactionTemplate tx;
    private final MessageFilter filter;

    ListenerHandler(
            RippleListener annotation,
            DefaultBroker broker,
            DeliveryChecks checks,
            ListenerInvoker invoker,
            TransactionTemplate tx,
            MessageFilter filter) {
        this.annotation = annotation;
        this.broker = broker;
        this.checks = checks;
        this.invoker = invoker;
        this.tx = tx;
        this.filter = filter;
    }

    static ListenerHandler create(
            RippleListener annotation,
            DefaultBroker broker,
            DeliveryChecks checks,
            ListenerInvoker invoker,
            ApplicationContext context) {
        TransactionTemplate tx = annotation.transactional() || annotation.idempotent()
                ? transaction(context, broker)
                : null;
        return new ListenerHandler(
                annotation, broker, checks, invoker, tx, MessageFilter.compile(annotation));
    }

    @Override
    public String subscriptionContract() {
        return filter.contract();
    }

    public boolean acknowledges() {
        return tx != null;
    }

    public boolean skipOnFailure() {
        return annotation.failurePolicy() == RippleListener.FailurePolicy.SKIP;
    }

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
                throw new RippleException(
                        RippleFailure.Code.DELIVERY, "Rollback or stale delivery");
            }
        });
    }

    private void invoke(StorageEngine.Delivery d) {
        if (!filter.matches(d.message())) {
            return;
        }
        if (annotation.idempotent()
                && !broker.storage().beginConsumption(
                        d, checks.consumerKey(d, annotation.idempotentKey()))) {
            return;
        }
        invoker.invoke(d);
    }

    private static TransactionTemplate transaction(ApplicationContext context, DefaultBroker broker) {
        DataSource source = context.getBean(RippleAutoConfiguration.class).transactionSource();
        if (!(source instanceof TransactionAwareDataSourceProxy)
                || !broker.storage().usesResource(source)) {
            throw new RippleException(
                    RippleFailure.Code.TRANSACTION_REQUIRED,
                    "Transactional delivery requires the auto-configured JDBC storage");
        }
        TransactionAwareDataSourceProxy proxy = (TransactionAwareDataSourceProxy) source;
        PlatformTransactionManager manager = context.getBean(PlatformTransactionManager.class);
        if (!(manager instanceof DataSourceTransactionManager)
                || ((DataSourceTransactionManager) manager).getDataSource()
                        != proxy.getTargetDataSource()) {
            throw new RippleException(
                    RippleFailure.Code.TRANSACTION_REQUIRED,
                    "Use the same JDBC transaction manager as RippleMQ");
        }
        return new TransactionTemplate(manager);
    }
}
