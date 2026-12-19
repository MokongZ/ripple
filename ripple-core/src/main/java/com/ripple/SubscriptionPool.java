package com.ripple;

import com.ripple.api.util.NamedThreadFactory;

import java.util.List;
import java.util.concurrent.*;
import java.util.stream.IntStream;

final class SubscriptionPool {
    private final RippleWorker worker;
    private final BrokerTiming timing;
    private final Semaphore capacity;
    private final ExecutorService pool;
    private final List<Semaphore> signals;
    private volatile boolean running = true;

    SubscriptionPool(RippleWorker worker, int threads, BrokerTiming timing, Semaphore capacity) {
        this.worker = worker;
        this.timing = timing;
        this.capacity = capacity;
        pool =
                Executors.newFixedThreadPool(
                        threads, new NamedThreadFactory(worker.topic() + "-" + worker.group()));
        signals =
                IntStream.range(0, threads)
                        .mapToObj(i -> new Semaphore(0))
                        .toList();
    }

    boolean isRunning() {
        return running;
    }

    void launch() {
        for (Semaphore signal : signals) {
            pool.execute(() -> worker.run(signal, () -> running, timing.idlePoll(), capacity));
        }
    }

    void wake() {
        signals.forEach(s -> {
            if (s.availablePermits() == 0) {
                s.release();
            }
        });
    }

    void quiesce() {
        running = false;
        wake();
        pool.shutdown();
    }

    void drain(long deadline) {
        try {
            if (!pool.awaitTermination(
                    Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)) {
                pool.shutdownNow();
            }
        } catch (InterruptedException e) {
            pool.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
