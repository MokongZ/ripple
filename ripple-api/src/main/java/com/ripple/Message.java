package com.ripple;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.ripple.api.util.StringPool;

import java.net.*;
import java.time.Instant;
import java.util.*;

public record Message(
        String topic,
        String payload,
        String orderKey,
        Instant deliverAt,
        Map<String, String> headers) {
    public Message(String topic, String payload, String orderKey, Instant deliverAt) {
        this(topic, payload, orderKey, deliverAt, Map.of());
    }

    public Message {
        if (topic.isBlank() || (orderKey != null && orderKey.isBlank())) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Blank topic or order key");
        }
        Objects.requireNonNull(payload);
        headers = Map.copyOf(headers);
        String key = headers.get(StringPool.HEADER_BUSINESS_KEY);
        if (key != null && (key.isBlank() || key.length() > 255)) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Invalid business key");
        }
    }

    public Message(String topic, String payload) {
        this(topic, payload, null, null);
    }

    public static Map<String, String> decode(String text) {
        if (text == null || text.isEmpty()) {
            return Map.of();
        }
        HashMap<String, String> result = new HashMap<String, String>();
        for (String item : text.split(StringPool.AMPERSAND)) {
            String[] parts = item.split(StringPool.EQUALS, 2);
            result.put(URLDecoder.decode(parts[0], UTF_8), URLDecoder.decode(parts[1], UTF_8));
        }
        return result;
    }

    /** One-based business sequence, independent of the storage offset. */
    public Message sequenced(String stream, long number) {
        if (stream.isBlank() || number < 1 || orderKey != null) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Invalid stream sequence");
        }
        return header(StringPool.HEADER_STREAM, stream)
                .header(StringPool.HEADER_SEQUENCE, Long.toString(number));
    }

    public Message header(String name, String value) {
        HashMap<String, String> copy = new HashMap<>(headers);
        copy.put(name, value);
        return new Message(topic, payload, orderKey, deliverAt, copy);
    }

    public String encodedHeaders() {
        StringJoiner result = new StringJoiner(StringPool.AMPERSAND);
        headers.forEach((k, v) ->
                result.add(URLEncoder.encode(k, UTF_8)
                        + StringPool.EQUALS
                        + URLEncoder.encode(v, UTF_8)));
        return result.toString();
    }

    public Message businessKey(String key) {
        return header(StringPool.HEADER_BUSINESS_KEY, Objects.requireNonNull(key));
    }

    public String businessKey() {
        return headers.get(StringPool.HEADER_BUSINESS_KEY);
    }

    public Message ordered(String key) {
        return new Message(topic, payload, Objects.requireNonNull(key), deliverAt, headers);
    }

    public Message at(Instant time) {
        return new Message(topic, payload, orderKey, Objects.requireNonNull(time), headers);
    }
}
