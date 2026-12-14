package ru.nsu.klochikhina.raft.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Objects;

public record AcquireLease(String key, String ownerId, long ttlNanos, long term, long elapsedNanos) implements Command {
    static final String TYPE = "acquire_lease";

    public AcquireLease {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(ownerId, "ownerId");
        if (ttlNanos <= 0 || elapsedNanos < 0) {
            throw new IllegalArgumentException("Invalid lease timing");
        }
    }

    @JsonProperty("type")
    public String type() {
        return TYPE;
    }
}
