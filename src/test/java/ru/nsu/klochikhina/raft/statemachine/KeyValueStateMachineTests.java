package ru.nsu.klochikhina.raft.statemachine;

import org.junit.jupiter.api.Test;
import ru.nsu.klochikhina.raft.model.AcquireLease;
import ru.nsu.klochikhina.raft.model.LogEntry;
import ru.nsu.klochikhina.raft.model.NoOp;
import ru.nsu.klochikhina.raft.model.Put;
import ru.nsu.klochikhina.raft.model.ReleaseLease;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.databind.node.StringNode;

import static org.junit.jupiter.api.Assertions.assertEquals;

class KeyValueStateMachineTests {

    @Test
    void changingTheWriteResultOrReadValueCannotChangeStoredJson() {
        var machine = new KeyValueStateMachine();
        ObjectNode expected = JsonNodeFactory.instance.objectNode().put("version", 1);
        var result = machine.apply(new LogEntry(1, 1, new Put("profile", expected)));

        ((ObjectNode) result.get("value")).put("version", 2);
        ((ObjectNode) machine.get("profile").orElseThrow()).put("version", 3);

        assertEquals(expected, machine.get("profile").orElseThrow());
    }

    @Test
    void noOpPreservesTheValueOfAnExistingKey() {
        var machine = new KeyValueStateMachine();
        var value = StringNode.valueOf("first");
        machine.apply(new LogEntry(1, 1, new Put("key", value)));

        assertEquals(StringNode.valueOf("noop"), machine.apply(new LogEntry(2, 1, new NoOp())));
        assertEquals(value, machine.get("key").orElseThrow());
    }

    @Test
    void renewingAnActiveLeaseUpdatesItsDeadlineAndTheExpiredTokenCannotReturn() {
        var machine = new KeyValueStateMachine();
        assertEquals("acquired", lock(machine, 1, "alice", 10, 1, 0));
        assertEquals("acquired", lock(machine, 2, "alice", 20, 1, 8));
        assertEquals("lease_held", lock(machine, 3, "bob", 10, 1, 27));
        assertEquals("owner_retired", lock(machine, 4, "alice", 20, 1, 28));
        assertEquals("acquired", lock(machine, 5, "bob", 10, 1, 29));
        assertEquals("owner_retired", lock(machine, 6, "alice", 10, 1, 30));
    }

    @Test
    void aNewLeaderUsesItsOwnElapsedTimeAndWaitsThePreviousTtl() {
        var machine = new KeyValueStateMachine();
        assertEquals("acquired", lock(machine, 1, "alice", 15, 1, 70));
        assertEquals("lease_held", lock(machine, 2, "bob", 20, 2, 0));
        assertEquals("lease_held", lock(machine, 3, "bob", 20, 2, 14));
        assertEquals("acquired", lock(machine, 4, "bob", 20, 2, 15));
        assertEquals("owner_retired", lock(machine, 5, "alice", 15, 2, 16));
    }

    @Test
    void releasingAnExpiredLeaseRetiresItsToken() {
        var machine = new KeyValueStateMachine();
        assertEquals("acquired", lock(machine, 1, "alice", 10, 1, 0));
        var release = new ReleaseLease("worker", "alice", 1, 10);
        assertEquals("owner_retired", machine.apply(new LogEntry(2, 1, release)).stringValue());
        assertEquals("owner_retired", lock(machine, 3, "alice", 10, 1, 11));
        assertEquals("acquired", lock(machine, 4, "bob", 10, 1, 12));
    }

    private String lock(KeyValueStateMachine machine, int index, String owner, long ttl, long term, long elapsed) {
        return machine.apply(new LogEntry(index, term, new AcquireLease("worker", owner, ttl, term, elapsed)))
                .stringValue();
    }
}
