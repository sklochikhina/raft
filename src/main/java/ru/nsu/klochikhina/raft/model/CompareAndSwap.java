package ru.nsu.klochikhina.raft.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import tools.jackson.databind.JsonNode;

import java.util.Objects;

public record CompareAndSwap(String key, JsonNode expected, @JsonProperty("new") JsonNode newValue) implements Command {
    static final String TYPE = "cas";

    public CompareAndSwap {
        Objects.requireNonNull(key, "key");
        expected = Objects.requireNonNull(expected, "expected").deepCopy();
        newValue = Objects.requireNonNull(newValue, "new").deepCopy();
    }

    @Override
    public JsonNode expected() {
        return expected.deepCopy();
    }

    @Override
    public JsonNode newValue() {
        return newValue.deepCopy();
    }

    @JsonProperty("type")
    public String type() {
        return TYPE;
    }
}
