package com.ripple;

/** Read the authoritative business outcome. A check can run more than once. */
public interface TransactionChecker {
    enum Decision { COMMIT, ROLLBACK, UNKNOWN }

    String topic();

    Decision check(MessageTransactions.Check check);
}
