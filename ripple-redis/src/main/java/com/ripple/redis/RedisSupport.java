package com.ripple.redis;

import org.redisson.api.RAtomicLong;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

public final class RedisSupport implements RedisClient, StreamLock {
    private final RedissonClient client;
    private final String prefix;

    public RedisSupport(RedissonClient client, String namespace) {
        this.client = client;
        this.prefix = namespace + ":";
    }

    @Override
    public AtomicLong getAtomicLong(String key) {
        RAtomicLong counter = client.getAtomicLong(prefix + "counter:" + key);
        return new AtomicLong() {
            @Override
            public long incrementAndGet() {
                return counter.incrementAndGet();
            }

            @Override
            public long incrementAndGet(long n) {
                return counter.addAndGet(n);
            }

            @Override
            public long get() {
                return counter.get();
            }
        };
    }

    @Override
    public String get(String key) {
        return client.<String>getBucket(prefix + "cache:" + key, StringCodec.INSTANCE).get();
    }

    @Override
    public void delete(String key) {
        client.getBucket(prefix + "cache:" + key, StringCodec.INSTANCE).delete();
    }

    @Override
    public void set(String key, String value) {
        set(key, value, 60, TimeUnit.SECONDS);
    }

    @Override
    public void set(String key, String value, int n, TimeUnit unit) {
        if (unit.toMillis(n) < 1) {
            throw new IllegalArgumentException("Invalid TTL");
        }
        client.getBucket(prefix + "cache:" + key, StringCodec.INSTANCE)
                .set(value, Duration.ofMillis(unit.toMillis(n)));
    }

    @Override
    public <T> T lockAndExecute(Callback<T> callback, String key, int timeout)
            throws InterruptedException {
        return lockAndExecute(callback, key, timeout, -1);
    }

    @Override
    public <T> T lockAndExecute(Callback<T> callback, String key, int timeout, long lease)
            throws InterruptedException {
        RLock lock = client.getLock(prefix + "lock:" + key);
        if (!lock.tryLock(timeout, lease, TimeUnit.SECONDS)) {
            throw new LockFailException("Lock unavailable: " + key);
        }
        try {
            return callback.execute();
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }
}
