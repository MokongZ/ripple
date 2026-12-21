package com.ripple;

/** Stable, machine-readable categories for failures raised at RippleMQ boundaries. */
public interface RippleFailure {
    enum Code {
        CONFIGURATION, INVALID_ARGUMENT, PLUGIN, STORAGE, BROKER_CLOSED, ACCESS_DENIED,
        DELIVERY, TRANSACTION_REQUIRED, TRANSACTION_CONFLICT, SEQUENCE_GAP, SUBSCRIPTION_CONFLICT, TIMEOUT,
        RATE_LIMITED, BACKPRESSURE, BACKLOG_FULL, CIRCUIT_OPEN
    }

    Code code();
}
