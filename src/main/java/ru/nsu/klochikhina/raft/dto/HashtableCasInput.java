package ru.nsu.klochikhina.raft.dto;

import com.fasterxml.jackson.annotation.JsonCreator;
import tools.jackson.databind.JsonNode;

public record HashtableCasInput(String key, JsonNode expected, JsonNode newValue) {
    public HashtableCasInput {
        if (key == null) {
            throw new IllegalArgumentException("key must be a string");
        }
        if (expected == null || newValue == null) {
            throw new IllegalArgumentException("expected and new are required");
        }
    }

    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    static HashtableCasInput fromJson(JsonNode input) {
        return new HashtableCasInput(input.path("key").stringValue(null), input.get("expected"), input.get("new"));
    }
}
