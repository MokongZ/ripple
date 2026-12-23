package com.ripple;

import java.io.UnsupportedEncodingException;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.StringJoiner;

public final class Message {
    private final String topic;
    private final String payload;
    private final String orderKey;
    private final Instant deliverAt;
    private final Map<String, String> headers;

    public Message(String topic, String payload, String orderKey, Instant deliverAt) {
        this(topic, payload, orderKey, deliverAt, Collections.emptyMap());
    }

    public Message(
            String topic,
            String payload,
            String orderKey,
            Instant deliverAt,
            Map<String, String> headers) {
        if (topic == null || RippleStrings.isBlank(topic)
                || (orderKey != null && RippleStrings.isBlank(orderKey))) {
            throw new RippleArgumentException(
                    RippleFailure.Code.INVALID_ARGUMENT, "Blank topic or order key");
        }
        Objects.requireNonNull(payload);
        Objects.requireNonNull(headers);
        this.topic = topic;
        this.payload = payload;
        this.orderKey = orderKey;
        this.deliverAt = deliverAt;
        if (headers.isEmpty()) {
            this.headers = Collections.emptyMap();
        } else {
            Map<String, String> copy = new HashMap<>(headers);
            copy.forEach((name, value) -> {
                Objects.requireNonNull(name, "header name");
                Objects.requireNonNull(value, "header value");
            });
            this.headers = Collections.unmodifiableMap(copy);
        }
        String key = this.headers.get("ripple.businessKey");
        if (key != null && (RippleStrings.isBlank(key) || key.length() > 255)) {
            throw new RippleArgumentException(
                    RippleFailure.Code.INVALID_ARGUMENT, "Invalid business key");
        }
    }

    public Message(String topic, String payload) {
        this(topic, payload, null, null);
    }

    public String topic() {
        return topic;
    }

    public String payload() {
        return payload;
    }

    public String orderKey() {
        return orderKey;
    }

    public Instant deliverAt() {
        return deliverAt;
    }

    public Map<String, String> headers() {
        return headers;
    }

    private static String encodeUtf8(String value) {
        try {
            return URLEncoder.encode(value, "UTF-8");
        } catch (UnsupportedEncodingException impossible) {
            throw new AssertionError(impossible);
        }
    }

    private static String decodeUtf8(String value) {
        try {
            return URLDecoder.decode(value, "UTF-8");
        } catch (UnsupportedEncodingException impossible) {
            throw new AssertionError(impossible);
        }
    }

    public static Map<String, String> decode(String text) {
        if (text == null || text.isEmpty()) {
            return Collections.emptyMap();
        }
        HashMap<String, String> result = new HashMap<String, String>();
        for (String item : text.split("&")) {
            String[] parts = item.split("=", 2);
            result.put(decodeUtf8(parts[0]), decodeUtf8(parts[1]));
        }
        return result;
    }

    /** One-based business sequence, independent of the storage offset. */
    public Message sequenced(String stream, long number) {
        if (stream == null || RippleStrings.isBlank(stream) || number < 1 || orderKey != null) {
            throw new RippleArgumentException(
                    RippleFailure.Code.INVALID_ARGUMENT, "Invalid stream sequence");
        }
        return header("ripple.stream", stream).header("ripple.sequence", Long.toString(number));
    }

    public Message header(String name, String value) {
        HashMap<String, String> copy = new HashMap<>(headers);
        copy.put(name, value);
        return new Message(topic, payload, orderKey, deliverAt, copy);
    }

    public String encodedHeaders() {
        StringJoiner result = new StringJoiner("&");
        headers.forEach((k, v) -> result.add(encodeUtf8(k) + "=" + encodeUtf8(v)));
        return result.toString();
    }

    public Message businessKey(String key) {
        return header("ripple.businessKey", Objects.requireNonNull(key));
    }

    public String businessKey() {
        return headers.get("ripple.businessKey");
    }

    public Message ordered(String key) {
        return new Message(topic, payload, Objects.requireNonNull(key), deliverAt, headers);
    }

    public Message at(Instant time) {
        return new Message(topic, payload, orderKey, Objects.requireNonNull(time), headers);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Message)) {
            return false;
        }
        Message that = (Message) o;
        return Objects.equals(topic, that.topic)
                && Objects.equals(payload, that.payload)
                && Objects.equals(orderKey, that.orderKey)
                && Objects.equals(deliverAt, that.deliverAt)
                && Objects.equals(headers, that.headers);
    }

    @Override
    public int hashCode() {
        return Objects.hash(topic, payload, orderKey, deliverAt, headers);
    }

    @Override
    public String toString() {
        return "Message[topic=" + topic + ", payload=" + payload + ", orderKey=" + orderKey
                + ", deliverAt=" + deliverAt + ", headers=" + headers + "]";
    }
}
