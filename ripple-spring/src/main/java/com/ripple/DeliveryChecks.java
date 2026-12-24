package com.ripple;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.ripple.api.util.StringPool;

import java.util.Map;

record DeliveryChecks(RippleJson json, DefaultBroker broker) {
    String consumerKey(StorageEngine.Delivery delivery, String path) {
        if (path.isEmpty()) {
            return delivery.id().toString();
        }
        try {
            JsonNode node = json.mapper().readTree(delivery.message().payload());
            for (String field : path.substring(path.indexOf('.') + 1).split("\\.")) {
                node = node.path(field);
            }
            if ((!node.isTextual() && !node.isIntegralNumber())
                    || node.asText().isBlank() || node.asText().length() > 255) {
                throw new UnprocessableMessageException("Invalid idempotency field " + path);
            }
            return node.asText();
        } catch (JsonProcessingException e) {
            throw new UnprocessableMessageException("Expected JSON for " + path);
        }
    }

    boolean advance(StorageEngine.Delivery d) {
        Map<String, String> headers = d.message().headers();
        String stream = headers.get(StringPool.HEADER_STREAM);
        long number;
        try {
            number = Long.parseLong(headers.get(StringPool.HEADER_SEQUENCE));
        } catch (NumberFormatException e) {
            throw new UnprocessableMessageException("Missing sequence");
        }
        if (stream == null || stream.isBlank() || number < 1 || d.message().orderKey() != null) {
            throw new UnprocessableMessageException(
                    "Invalid stream identity or conflicting order key");
        }
        return broker.storage().advanceSequence(d, stream, number);
    }
}
