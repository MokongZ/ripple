package com.ripple;

import java.util.function.Supplier;

/** A single half-open probe. Old in-flight completions cannot close a newer circuit. */
final class StorageCircuit {
    private final int threshold;
    private final long cooldown;
    private int failures;
    private long opened;
    private long generation;
    private boolean probing;

    StorageCircuit(FlowPolicy policy) {
        threshold = policy.failureThreshold();
        cooldown = policy.cooldownMillis() * 1000000L;
    }

    synchronized boolean open() {
        return threshold > 0 && failures >= threshold;
    }

    private synchronized long enter() {
        if (open()) {
            if (probing || System.nanoTime() - opened < cooldown) {
                throw new RippleException(RippleFailure.Code.CIRCUIT_OPEN, "Storage circuit open");
            }
            probing = true;
        }
        return generation;
    }

    private synchronized void complete(long ticket, boolean failed, boolean succeeded) {
        if (ticket != generation) {
            return;
        }
        probing = false;
        if (succeeded) {
            failures = 0;
        } else if (failed && failures < threshold - 1) {
            failures++;
        } else if (failed) {
            failures = threshold;
            opened = System.nanoTime();
            generation++;
        }
    }

    <T> T call(Supplier<T> operation) {
        if (threshold == 0) {
            return operation.get();
        }
        long ticket = enter();
        boolean failed = false;
        boolean succeeded = false;
        try {
            T result = operation.get();
            succeeded = true;
            return result;
        } catch (RippleException failure) {
            failed = failure.code() == RippleFailure.Code.STORAGE;
            throw failure;
        } finally {
            complete(ticket, failed, succeeded);
        }
    }
}
