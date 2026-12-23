package com.ripple;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;

import java.util.Map;

final class DeliveryChecks {
    private final RippleJson json;
    private final DefaultBroker broker;

    DeliveryChecks(RippleJson json, DefaultBroker broker) {
        this.json = json;
        this.broker = broker;
    }

    String consumerKey(StorageEngine.Delivery delivery, String path) {
        if (path.isEmpty()) {
            return delivery.id().toString();
        }
        try {
            JsonNode node = json.mapper().readTree(delivery.message().payload());
            for (String field : path.substring(path.indexOf('.') + 1).split("\\.")) {
                node = node.path(field);
            }
            String value = node.asText();
            if ((!node.isTextual() && !node.isIntegralNumber())
                    || value == null
                    || RippleStrings.isBlank(value)
                    || value.length() > 255) {
                throw new UnprocessableMessageException("Invalid idempotency field " + path);
            }
            return value;
        } catch (JsonProcessingException e) {
            throw new UnprocessableMessageException("Expected JSON for " + path);
        }
    }

    boolean advance(StorageEngine.Delivery d) {
        Map<String, String> headers = d.message().headers();
        String stream = headers.get("ripple.stream");
        long number;
        try {
            number = Long.parseLong(headers.get("ripple.sequence"));
        } catch (NumberFormatException e) {
            throw new UnprocessableMessageException("Missing sequence");
        }
        if (stream == null
                || RippleStrings.isBlank(stream)
                || number < 1
                || d.message().orderKey() != null) {
            throw new UnprocessableMessageException(
                    "Invalid stream identity or conflicting order key");
        }
        return broker.storage().advanceSequence(d, stream, number);
    }
}
