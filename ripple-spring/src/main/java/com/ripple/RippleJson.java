package com.ripple;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.core.JsonProcessingException;

public record RippleJson(ObjectMapper mapper) {
    public Message message(String topic, Object payload) {
        if (payload instanceof String text) {
            return new Message(topic,text);
        }
        try {
            return new Message(topic,mapper.writeValueAsString(payload));
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Cannot encode " + topic,e);
        }
    }
}
