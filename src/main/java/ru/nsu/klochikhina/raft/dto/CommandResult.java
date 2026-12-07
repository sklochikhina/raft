package ru.nsu.klochikhina.raft.dto;

import tools.jackson.databind.JsonNode;

public record CommandResult(int index, JsonNode result) {
    public CommandResult {
        result = result.deepCopy();
    }

    @Override
    public JsonNode result() {
        return result.deepCopy();
    }
}
