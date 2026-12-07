package ru.nsu.klochikhina.raft.statemachine;

import org.junit.jupiter.api.Test;
import ru.nsu.klochikhina.raft.model.NoOp;
import ru.nsu.klochikhina.raft.model.Put;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.databind.node.StringNode;

import static org.junit.jupiter.api.Assertions.assertEquals;

class KeyValueStateMachineTests {

    @Test
    void changingTheWriteResultOrReadValueCannotChangeStoredJson() {
        var machine = new KeyValueStateMachine();
        ObjectNode expected = JsonNodeFactory.instance.objectNode().put("version", 1);
        var result = machine.apply(new Put("profile", expected));

        ((ObjectNode) result.get("value")).put("version", 2);
        ((ObjectNode) machine.get("profile").orElseThrow()).put("version", 3);

        assertEquals(expected, machine.get("profile").orElseThrow());
    }

    @Test
    void noOpPreservesTheValueOfAnExistingKey() {
        var machine = new KeyValueStateMachine();
        var value = StringNode.valueOf("first");
        machine.apply(new Put("key", value));

        assertEquals(StringNode.valueOf("noop"), machine.apply(new NoOp()));
        assertEquals(value, machine.get("key").orElseThrow());
    }
}
