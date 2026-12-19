package com.ripple;

import java.lang.annotation.*;

@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface RippleListener {
    FailurePolicy failurePolicy() default FailurePolicy.BLOCK;

    boolean strictSequence() default false;

    boolean idempotent() default false;

    /** Empty uses the message ID. Otherwise use a JSON field path, e.g. #order.orderId. */
    String idempotentKey() default "";

    boolean transactional() default false;

    long[] retryIntervalsMillis() default {};

    boolean broadcast() default false;

    String tag() default "";

    String[] tags() default {};

    String selector() default "";

    String topic();

    String group();

    int concurrency() default 1;

    RetryPolicy.Mode retryMode() default RetryPolicy.Mode.BACKOFF;

    int maxRetries() default 3;

    long retryMillis() default 1000;

    int retryMultiplier() default 1;

    long maxRetryMillis() default Long.MAX_VALUE;

    long leaseMillis() default 30000;

    enum FailurePolicy {
        BLOCK,
        SKIP
    }
}
