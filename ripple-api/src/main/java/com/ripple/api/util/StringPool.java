package com.ripple.api.util;

/**
 * Shared string constants for common protocol delimiters, RippleMQ message headers,
 * storage engine identifiers, and delivery trace actions.
 */
public final class StringPool {
    // Common delimiters used across protocols and serialization
    public static final String COLON = ":";
    public static final String EQUALS = "=";
    public static final String AMPERSAND = "&";
    public static final String NUL = "\0";

    // RippleMQ message header keys
    public static final String HEADER_BUSINESS_KEY = "ripple.businessKey";
    public static final String HEADER_TRACE_ID = "traceId";
    public static final String HEADER_TAG = "tag";
    public static final String HEADER_STREAM = "ripple.stream";
    public static final String HEADER_SEQUENCE = "ripple.sequence";

    // Group & routing prefixes
    public static final String BROADCAST_PREFIX = "@broadcast:";

    // Built-in storage engine names
    public static final String STORAGE_POSTGRESQL = "postgresql";
    public static final String STORAGE_MYSQL = "mysql";
    public static final String STORAGE_FILE = "file";

    // Delivery & audit trace actions
    public static final String ACTION_START = "START";
    public static final String ACTION_ACK = "ACK";
    public static final String ACTION_RETRY = "RETRY";
    public static final String ACTION_DEAD = "DEAD";
    public static final String ACTION_SKIP = "SKIP";
    public static final String ACTION_TIMEOUT = "TIMEOUT";
    public static final String ACTION_LEASE_LOST = "LEASE_LOST";
    public static final String ACTION_ACK_ERROR = "ACK_ERROR";
    public static final String ACTION_RETRY_ERROR = "RETRY_ERROR";
    public static final String ACTION_DEAD_ERROR = "DEAD_ERROR";
    public static final String ACTION_SKIP_ERROR = "SKIP_ERROR";

    private StringPool() {
    }
}
