package com.ripple;

import com.ripple.api.util.NamedThreadFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;

final class SubscriptionPool {
    private final RippleWorker worker;
    private final BrokerTiming timing;
    private final Semaphore capacity;
    private final FlowControl flow;
    private final ThreadPoolExecutor pool;
    private final List<Slot> slots = new ArrayList<>();
    private final int initial;
    private volatile boolean running = true;

    private final class Slot implements Runnable {
        private final Semaphore signal = new Semaphore(0);
        private volatile boolean active = true;

        @Override
        public void run() {
            worker.run(signal, () -> running && active, timing.idlePoll(), capacity, flow);
        }
    }

    SubscriptionPool(RippleWorker worker, int threads, BrokerTiming timing, Semaphore capacity,
                     FlowControl flow) {
        this.worker = worker;
        this.timing = timing;
        this.capacity = capacity;
        this.flow = flow;
        initial = threads;
        pool = new ThreadPoolExecutor(threads, Integer.MAX_VALUE, 0, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(), new NamedThreadFactory(worker.topic() + "-" + worker.group()));
    }

    boolean isRunning() {
        return running;
    }

    void launch() {
        resize(initial);
    }

    static void validate(int threads) {
        if (threads < 0) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Negative concurrency");
        }
    }

    synchronized int concurrency() {
        return slots.size();
    }

    synchronized boolean resize(int threads) {
        validate(threads);
        if (!running) {
            return false;
        }
        while (slots.size() > threads) {
            Slot retired = slots.remove(slots.size() - 1);
            retired.active = false;
            pool.remove(retired);
            retired.signal.release();
        }
        pool.setCorePoolSize(threads);
        while (slots.size() < threads) {
            Slot slot = new Slot();
            pool.execute(slot);
            slots.add(slot);
        }
        return true;
    }

    synchronized void wake() {
        for (Slot slot : slots) {
            if (slot.signal.availablePermits() == 0) {
                slot.signal.release();
            }
        }
    }

    synchronized void quiesce() {
        running = false;
        wake();
        slots.clear();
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
