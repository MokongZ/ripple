package com.ripple;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.Objects;

public final class RippleJson {
    private final ObjectMapper mapper;

    public RippleJson(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public ObjectMapper mapper() {
        return mapper;
    }

    public Message message(String topic, Object payload) {
        if (payload instanceof String) {
            return new Message(topic, (String) payload);
        }
        try {
            return new Message(topic, mapper.writeValueAsString(payload));
        } catch (JsonProcessingException e) {
            throw new RippleArgumentException(
                    RippleFailure.Code.INVALID_ARGUMENT, "Cannot encode " + topic, e);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof RippleJson)) {
            return false;
        }
        RippleJson that = (RippleJson) o;
        return Objects.equals(mapper, that.mapper);
    }

    @Override
    public int hashCode() {
        return Objects.hash(mapper);
    }

    @Override
    public String toString() {
        return "RippleJson[mapper=" + mapper + "]";
    }
}
