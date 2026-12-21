package com.ripple;

import java.util.Optional;
import java.util.UUID;

/** Short-lived reply slots. First response wins. */
public interface ReplyStore {
    void reserve(UUID id, long expires);
    boolean respond(UUID id, String body);
    Optional<String> read(UUID id);
    void release(UUID id);
}
