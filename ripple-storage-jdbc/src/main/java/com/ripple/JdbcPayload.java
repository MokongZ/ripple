package com.ripple;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/** The literal '!' cannot occur in a URL-encoded header name. */
record JdbcPayload(String body, String headers) {
    private static final String MARKER = "!gzip=1&";
    private static final int MAX_BYTES = 64 * 1024 * 1024;

    static int threshold(StorageContext context) {
        try {
            int value = Integer.parseInt(context.option("compression-threshold-bytes", "0"));
            if (value >= 0) {
                return value;
            }
        } catch (NumberFormatException failure) {
            throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION,
                    "Invalid compression-threshold-bytes", failure);
        }
        throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "Negative compression threshold");
    }

    static JdbcPayload encode(Message message, int threshold) {
        JdbcPayload plain = new JdbcPayload(message.payload(), message.encodedHeaders());
        if (threshold == 0) {
            return plain;
        }
        byte[] raw = plain.body().getBytes(StandardCharsets.UTF_8);
        if (raw.length < threshold || raw.length > MAX_BYTES) {
            return plain;
        }
        ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(compressed)) {
            gzip.write(raw);
        } catch (IOException e) {
            throw new RippleException(RippleFailure.Code.STORAGE, "GZIP encoding failed", e);
        }
        String encoded = Base64.getEncoder().encodeToString(compressed.toByteArray());
        return encoded.length() + MARKER.length() < raw.length
                ? new JdbcPayload(encoded, MARKER + plain.headers()) : plain;
    }

    static Message decode(String topic, String body, String order, Instant due, String headers) {
        if (headers != null && headers.startsWith(MARKER)) {
            try (GZIPInputStream gzip = new GZIPInputStream(
                    new ByteArrayInputStream(Base64.getDecoder().decode(body)))) {
                byte[] raw = gzip.readNBytes(MAX_BYTES + 1);
                if (raw.length > MAX_BYTES) {
                    throw new IOException("Oversized compressed payload");
                }
                body = new String(raw, StandardCharsets.UTF_8);
                headers = headers.substring(MARKER.length());
            } catch (IOException | IllegalArgumentException e) {
                throw new RippleException(RippleFailure.Code.STORAGE, "Invalid GZIP payload", e);
            }
        }
        return new Message(topic, body, order, due, Message.decode(headers));
    }
}
