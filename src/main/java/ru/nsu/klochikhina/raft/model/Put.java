package ru.nsu.klochikhina.raft.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import tools.jackson.databind.JsonNode;

import java.util.Objects;

public record Put(String key, JsonNode value) implements Command {
    static final String TYPE = "put";

    public Put {
        Objects.requireNonNull(key, "key");
        value = Objects.requireNonNull(value, "value").deepCopy();
    }

    @Override
    public JsonNode value() {
        return value.deepCopy();
    }

    @JsonProperty("type")
    public String type() {
        return TYPE;
    }
}
