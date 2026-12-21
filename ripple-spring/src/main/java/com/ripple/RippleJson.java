package com.ripple;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

public record RippleJson(ObjectMapper mapper) {
    public Message message(String topic, Object payload) {
        if (payload instanceof String text) {
            return new Message(topic, text);
        }
        try {
            return new Message(topic, mapper.writeValueAsString(payload));
        } catch (JsonProcessingException e) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Cannot encode " + topic, e);
        }
    }
}
