package com.ripple;

import org.springframework.context.SmartLifecycle;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Only explicitly registered producer topics are eligible for automatic resolution. */
final class TransactionRecovery implements SmartLifecycle {
    private static final Logger LOG = Logger.getLogger(TransactionRecovery.class.getName());
    private final RippleTemplate template;
    private final List<TransactionChecker> checkers;
    private final long pollMillis;
    private final Duration retry;
    private final int maxChecks;
    private volatile ScheduledExecutorService executor;

    TransactionRecovery(RippleTemplate template, List<TransactionChecker> checkers,
                        long pollMillis, long retryMillis, int maxChecks) {
        if (maxChecks < 0) {
            throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "Negative maxChecks");
        }
        this.maxChecks = maxChecks;
        this.template = template;
        this.checkers = Collections.unmodifiableList(new ArrayList<>(checkers));
        if (pollMillis < 1 || retryMillis < 1) {
            throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "Transaction intervals must be positive");
        }
        this.pollMillis = pollMillis;
        this.retry = Duration.ofMillis(retryMillis);
        Set<String> topics = new HashSet<>();
        for (TransactionChecker checker : checkers) {
            if (checker.topic() == null || RippleStrings.isBlank(checker.topic()) || !topics.add(checker.topic())) {
                throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "Invalid or duplicate checker: " + checker.topic());
            }
        }
    }

    public synchronized void start() {
        if (executor != null || checkers.isEmpty()) {
            return;
        }
        template.broker().checkWrite();
        template.storage().transactions();
        executor = Executors.newScheduledThreadPool(checkers.size(), task -> {
            Thread thread = new Thread(task, "ripple-transaction-check");
            thread.setDaemon(true);
            return thread;
        });
        for (TransactionChecker checker : checkers) {
            executor.scheduleWithFixedDelay(() -> scan(checker), pollMillis, pollMillis,
                    TimeUnit.MILLISECONDS);
        }
    }

    private void scan(TransactionChecker checker) {
        for (int i = 0; i < 32 && !Thread.currentThread().isInterrupted(); i++) {
            try {
                if (!template.checkTransaction(checker, retry, maxChecks)) {
                    return;
                }
            } catch (RuntimeException failure) {
                LOG.log(Level.WARNING,
                        "Transaction check failed for " + checker.topic(), failure);
                return;
            }
        }
    }

    public synchronized void stop() {
        if (executor != null) {
            executor.shutdownNow();
            executor = null;
        }
    }

    public boolean isRunning() {
        return executor != null;
    }
}
