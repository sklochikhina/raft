package ru.nsu.klochikhina.raft.dto;

import com.fasterxml.jackson.annotation.JsonCreator;
import tools.jackson.databind.JsonNode;

public record HashtablePostInput(
        String key,
        JsonNode value
) {
    public HashtablePostInput {
        if (key == null) {
            throw new IllegalArgumentException("key must be a string");
        }
        if (value == null) {
            throw new IllegalArgumentException("value is required");
        }
        if (!(value.isString() || value.isNumber() || value.isBoolean() || value.isArray()
                || value.isObject() || value.isNull())) {
            throw new IllegalArgumentException("value must be a string, number, boolean, array, object or null");
        }
    }

    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    static HashtablePostInput fromJson(JsonNode input) {
        // get возвращает NullNode для явного JSON null и Java null для пропущенного поля.
        return new HashtablePostInput(input.path("key").stringValue(null), input.get("value"));
    }
}
