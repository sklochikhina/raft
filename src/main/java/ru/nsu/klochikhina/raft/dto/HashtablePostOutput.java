package ru.nsu.klochikhina.raft.dto;

import tools.jackson.databind.JsonNode;

public record HashtablePostOutput(
        String key,
        JsonNode value
) {
}
