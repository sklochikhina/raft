package ru.nsu.klochikhina.raft.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import tools.jackson.databind.JsonNode;

public sealed interface Command permits Put, CompareAndSwap, NoOp {

    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    static Command fromJson(JsonNode command) {
        String type = command.required("type").stringValue();
        return switch (type) {
            case Put.TYPE -> new Put(command.required("key").stringValue(), command.required("value"));
            case CompareAndSwap.TYPE -> new CompareAndSwap(command.required("key").stringValue(),
                    command.required("expected"), command.required("new"));
            case NoOp.TYPE -> new NoOp();
            default -> throw new IllegalArgumentException("Unknown Raft command type: " + type);
        };
    }
}
