package ru.nsu.klochikhina.raft.statemachine;

import ru.nsu.klochikhina.raft.model.LogEntry;
import tools.jackson.databind.JsonNode;

public interface StateMachine {
    JsonNode apply(LogEntry entry);
}
