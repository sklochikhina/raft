package ru.nsu.klochikhina.raft.statemachine;

import ru.nsu.klochikhina.raft.model.Command;
import tools.jackson.databind.JsonNode;

public interface StateMachine {
    JsonNode apply(Command command);
}
