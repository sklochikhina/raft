package ru.nsu.klochikhina.raft.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Objects;

public record ReleaseLease(String key, String ownerId, int expectedVersion, long elapsedNanos) implements Command {
    static final String TYPE = "release_lease";

    public ReleaseLease {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(ownerId, "ownerId");
        if (expectedVersion < 0 || elapsedNanos < 0) {
            throw new IllegalArgumentException("Invalid lease version or timing");
        }
    }

    @JsonProperty("type")
    public String type() {
        return TYPE;
    }
}
