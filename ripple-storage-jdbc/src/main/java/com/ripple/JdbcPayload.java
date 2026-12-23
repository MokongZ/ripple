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
final class JdbcPayload {
    private static final String MARKER = "!gzip=1&";
    private static final int MAX_BYTES = 64 * 1024 * 1024;

    private final String body;
    private final String headers;

    JdbcPayload(String body, String headers) {
        this.body = body;
        this.headers = headers;
    }

    String body() {
        return body;
    }

    String headers() {
        return headers;
    }

    static int threshold(StorageContext context) {
        try {
            int value = Integer.parseInt(context.option("compression-threshold-bytes", "0"));
            if (value >= 0) {
                return value;
            }
        } catch (NumberFormatException failure) {
            throw new RippleArgumentException(
                    RippleFailure.Code.CONFIGURATION,
                    "Invalid compression-threshold-bytes",
                    failure);
        }
        throw new RippleArgumentException(
                RippleFailure.Code.CONFIGURATION, "Negative compression threshold");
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
                ? new JdbcPayload(encoded, MARKER + plain.headers())
                : plain;
    }

    private static byte[] readBounded(GZIPInputStream gzip, int maxBytes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[8192];
        int total = 0;
        int read;
        while ((read = gzip.read(buffer)) != -1) {
            total += read;
            if (total > maxBytes) {
                throw new IOException("Oversized compressed payload");
            }
            out.write(buffer, 0, read);
        }
        return out.toByteArray();
    }

    static Message decode(String topic, String body, String order, Instant due, String headers) {
        if (headers != null && headers.startsWith(MARKER)) {
            try (GZIPInputStream gzip = new GZIPInputStream(
                    new ByteArrayInputStream(Base64.getDecoder().decode(body)))) {
                byte[] raw = readBounded(gzip, MAX_BYTES);
                body = new String(raw, StandardCharsets.UTF_8);
                headers = headers.substring(MARKER.length());
            } catch (IOException | IllegalArgumentException e) {
                throw new RippleException(RippleFailure.Code.STORAGE, "Invalid GZIP payload", e);
            }
        }
        return new Message(topic, body, order, due, Message.decode(headers));
    }
}
