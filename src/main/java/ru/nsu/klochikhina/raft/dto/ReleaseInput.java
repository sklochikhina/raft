package ru.nsu.klochikhina.raft.dto;

import com.fasterxml.jackson.annotation.JsonCreator;
import tools.jackson.databind.JsonNode;

public record ReleaseInput(String key, String ownerId) {
    public ReleaseInput {
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException("key must be a non-empty string");
        }
        if (ownerId == null || ownerId.isEmpty()) {
            throw new IllegalArgumentException("owner_id must be a non-empty string");
        }
    }

    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    static ReleaseInput fromJson(JsonNode input) {
        return new ReleaseInput(input.path("key").stringValue(null), input.path("owner_id").stringValue(null));
    }
}
