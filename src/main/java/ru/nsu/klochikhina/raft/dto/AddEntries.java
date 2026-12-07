package ru.nsu.klochikhina.raft.dto;

import java.util.List;
import java.util.Objects;

public record AddEntries(
        List<HashtablePostInput> entries
) {
    public AddEntries {
        if (entries == null || entries.isEmpty()) {
            throw new IllegalArgumentException("entries must be a non-empty array");
        }
        if (entries.stream().anyMatch(Objects::isNull)) {
            throw new IllegalArgumentException("each entry must contain key and value");
        }
        entries = List.copyOf(entries);
    }
}
