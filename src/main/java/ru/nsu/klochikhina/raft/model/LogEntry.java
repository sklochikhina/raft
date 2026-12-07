package ru.nsu.klochikhina.raft.model;

import java.util.Objects;

public record LogEntry(
        int index,
        long term,
        Command command
) {
    public LogEntry {
        Objects.requireNonNull(command, "command");
    }
}
