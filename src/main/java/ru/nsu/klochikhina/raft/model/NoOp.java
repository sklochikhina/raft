package ru.nsu.klochikhina.raft.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public record NoOp() implements Command {
    static final String TYPE = "noop";

    @JsonProperty("type")
    public String type() {
        return TYPE;
    }
}
