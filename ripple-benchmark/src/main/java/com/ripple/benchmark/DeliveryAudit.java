package com.ripple.benchmark;

import java.util.BitSet;

/** Bounded exact tracking. Fail closed when the oldest gap exceeds the reorder window. */
final class DeliveryAudit {
    private static final int WINDOW = 65536;
    private final BitSet seen = new BitSet(WINDOW);
    private final long[] next;
    private long firstMissing;
    private long unique;
    private long duplicates;
    private String failure;

    DeliveryAudit(int keys) {
        next = new long[keys];
        for (int i = 0; i < keys; i++) {
            next[i] = i;
        }
    }

    synchronized void accept(long sequence, String key) {
        if (sequence < 0 || sequence - firstMissing >= WINDOW) {
            failure = "Sequence outside audit window: " + sequence;
            return;
        }
        int slot = (int) (sequence % WINDOW);
        if (sequence < firstMissing || seen.get(slot)) {
            duplicates++;
            return;
        }
        if (next.length > 0) {
            int index = (int) (sequence % next.length);
            if (!("k" + index).equals(key) || next[index] != sequence) {
                failure = "Out of order: " + key + " sequence=" + sequence;
            }
            next[index] += next.length;
        }
        unique++;
        seen.set(slot);
        while (seen.get((int) (firstMissing % WINDOW))) {
            seen.clear((int) (firstMissing % WINDOW));
            firstMissing++;
        }
    }

    synchronized void verify(long expected) {
        if (failure != null || firstMissing != expected || unique != expected || duplicates != 0) {
            throw new IllegalStateException("Delivery audit failed: expected=" + expected + " unique=" + unique
                    + " firstMissing=" + firstMissing + " duplicates=" + duplicates + " error=" + failure);
        }
    }
}
