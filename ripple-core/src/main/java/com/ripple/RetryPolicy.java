package com.ripple;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

public final class RetryPolicy {
    // Apache RocketMQ PushConsumer: unordered retry intervals, in seconds.
    private static final int[] LEVELS = {
            10, 30, 60, 120, 180, 240, 300, 360, 420, 480, 540, 600, 1200, 1800, 3600, 7200
    };

    private final Duration initial;
    private final int multiplier;
    private final Duration maximum;
    private final Mode mode;
    private final List<Duration> ladder;

    public RetryPolicy(Duration initial, int multiplier, Duration maximum, Mode mode) {
        this(initial, multiplier, maximum, mode, Collections.emptyList());
    }

    public RetryPolicy(Duration initial, int multiplier, Duration maximum) {
        this(initial, multiplier, maximum, Mode.BACKOFF);
    }

    public RetryPolicy(
            Duration initial,
            int multiplier,
            Duration maximum,
            Mode mode,
            List<Duration> ladder) {
        if (initial.isNegative() || multiplier < 1 || maximum.compareTo(initial) < 0) {
            throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "Invalid retry policy");
        }
        Objects.requireNonNull(mode);
        if (mode == Mode.ROCKETMQ && multiplier != 1) {
            throw new RippleArgumentException(
                    RippleFailure.Code.CONFIGURATION,
                    "ROCKETMQ cannot be combined with a retry multiplier");
        }
        Objects.requireNonNull(ladder);
        List<Duration> copy = Collections.unmodifiableList(new ArrayList<>(ladder));
        for (Duration step : copy) {
            Objects.requireNonNull(step);
            if (step.isNegative()) {
                throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "Negative retry step");
            }
        }
        maximum.toMillis();
        this.initial = initial;
        this.multiplier = multiplier;
        this.maximum = maximum;
        this.mode = mode;
        this.ladder = copy;
    }

    public Duration initial() {
        return initial;
    }

    public int multiplier() {
        return multiplier;
    }

    public Duration maximum() {
        return maximum;
    }

    public Mode mode() {
        return mode;
    }

    public List<Duration> ladder() {
        return ladder;
    }

    public static RetryPolicy ladder(long... millis) {
        if (millis.length == 0) {
            throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "No retry steps");
        }
        return new RetryPolicy(
                Duration.ofMillis(millis[0]),
                1,
                Duration.ofMillis(Long.MAX_VALUE),
                Mode.BACKOFF,
                Arrays.stream(millis).mapToObj(Duration::ofMillis).collect(Collectors.toList()));
    }

    public static RetryPolicy rocketMq(Duration orderedInterval) {
        return new RetryPolicy(
                orderedInterval, 1, Duration.ofMillis(Long.MAX_VALUE), Mode.ROCKETMQ);
    }

    public static RetryPolicy fixed(Duration delay) {
        return new RetryPolicy(delay, 1, delay);
    }

    public Duration delay(int attempt) {
        return delay(attempt, false);
    }

    public Duration delay(int attempt, boolean ordered) {
        if (attempt < 1) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Invalid attempt");
        }
        if (!ladder.isEmpty()) {
            return ladder.get(Math.min(attempt, ladder.size()) - 1);
        }
        if (mode == Mode.ROCKETMQ) {
            if (ordered) {
                return initial;
            }
            Duration level = Duration.ofSeconds(LEVELS[Math.min(attempt, LEVELS.length) - 1]);
            return level.compareTo(maximum) > 0 ? maximum : level;
        }
        long value = initial.toMillis();
        long cap = maximum.toMillis();
        if (value == 0 || multiplier == 1) {
            return initial;
        }
        for (int i = 1; i < attempt && value < cap; i++) {
            value = value > cap / multiplier ? cap : value * multiplier;
        }
        return Duration.ofMillis(value);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof RetryPolicy)) {
            return false;
        }
        RetryPolicy that = (RetryPolicy) o;
        return multiplier == that.multiplier
                && Objects.equals(initial, that.initial)
                && Objects.equals(maximum, that.maximum)
                && mode == that.mode
                && Objects.equals(ladder, that.ladder);
    }

    @Override
    public int hashCode() {
        return Objects.hash(initial, multiplier, maximum, mode, ladder);
    }

    @Override
    public String toString() {
        return "RetryPolicy[initial=" + initial + ", multiplier=" + multiplier
                + ", maximum=" + maximum + ", mode=" + mode + ", ladder=" + ladder + "]";
    }

    public enum Mode {
        BACKOFF,
        ROCKETMQ
    }
}
