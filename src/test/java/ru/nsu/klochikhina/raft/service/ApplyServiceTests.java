package ru.nsu.klochikhina.raft.service;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import ru.nsu.klochikhina.raft.RaftNode;
import ru.nsu.klochikhina.raft.dto.CommandResult;
import ru.nsu.klochikhina.raft.model.AcquireLease;
import ru.nsu.klochikhina.raft.model.Command;
import ru.nsu.klochikhina.raft.model.LogEntry;
import ru.nsu.klochikhina.raft.model.Put;
import ru.nsu.klochikhina.raft.model.ReleaseLease;
import ru.nsu.klochikhina.raft.statemachine.KeyValueStateMachine;
import ru.nsu.klochikhina.raft.statemachine.StateMachine;
import ru.nsu.klochikhina.raft.support.LogCapture;
import tools.jackson.databind.node.StringNode;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;
import static ru.nsu.klochikhina.raft.support.RaftTestFixture.*;

class ApplyServiceTests {

    @Test
    void appliesOnlyCommittedPrefixInOrderAndDoesNotRepeatIt() {
        RaftNode node = node(3);
        node.getLogEntries().addAll(List.of(new LogEntry(1, 1, put("A")),
                new LogEntry(2, 1, put("B")), new LogEntry(3, 2, put("C"))));
        node.setCommitIndex(2);
        KeyValueStateMachine machine = new KeyValueStateMachine();
        List<Command> applied = new ArrayList<>();
        ApplyService service = new ApplyService(node, entry -> {
            applied.add(entry.command());
            return machine.apply(entry);
        });

        try (LogCapture capture = new LogCapture(ApplyService.class, Level.DEBUG)) {
            service.applyCommittedEntries();
            List<CommandResult> snapshot = service.resultsFor(1, 2);
            service.applyCommittedEntries();
            assertEquals(List.of(put("A"), put("B")), applied);
            assertEquals(2, node.getLastApplied());
            assertEquals(List.of(putResult(1, "A"), putResult(2, "B")), snapshot);
            assertEquals(2, capture.messages().size());

            node.setCommitIndex(3);
            service.applyCommittedEntries();
            assertEquals(List.of(put("A"), put("B"), put("C")), applied);
            assertEquals(3, node.getLastApplied());
            assertEquals(List.of(putResult(3, "C")), service.resultsFor(3, 3));
            assertEquals(2, snapshot.size());
            assertThrows(UnsupportedOperationException.class, snapshot::clear);
            assertEquals(3, capture.messages().size());
        }
    }

    @Test
    void appliesCommandsWithoutPerEntryMessagesAtInfoAndRestoresLoggerLevel() {
        RaftNode node = node(3);
        Put put = new Put("letter", StringNode.valueOf("A"));
        node.getLogEntries().add(new LogEntry(1, 1, put));
        node.setCommitIndex(1);
        KeyValueStateMachine machine = new KeyValueStateMachine();
        ApplyService service = new ApplyService(node, machine);
        Logger logger = (Logger) LoggerFactory.getLogger(ApplyService.class);
        Level previousLevel = logger.getLevel();

        try (LogCapture capture = new LogCapture(ApplyService.class, Level.INFO)) {
            service.applyCommittedEntries();
            assertEquals(put.value(), machine.get("letter").orElseThrow());
            assertEquals(1, node.getLastApplied());
            assertTrue(capture.messages().isEmpty());
        }

        assertEquals(previousLevel, logger.getLevel());
    }

    @Test
    void logsOnlyAppliedLeaseChangesAtInfo() {
        RaftNode node = node(3);
        String key = "my profile";
        node.getLogEntries().addAll(List.of(
                new LogEntry(1, 1, new AcquireLease(key, "alice-token", 5_000_000_000L, 1, 0)),
                new LogEntry(2, 1, new AcquireLease(key, "bob-token", 5_000_000_000L, 1, 1)),
                new LogEntry(3, 1, new AcquireLease(key, "alice-token", 7_500_000_000L, 1, 2)),
                new LogEntry(4, 1, new ReleaseLease(key, "bob-token", 3, 3)),
                new LogEntry(5, 1, new ReleaseLease(key, "alice-token", 3, 4))
        ));
        ApplyService service = application(node);
        node.setCommitIndex(4);

        try (LogCapture capture = new LogCapture(ApplyService.class, Level.INFO)) {
            service.applyCommittedEntries();
            var acquired = "[Node 1]: Lease acquired: key=\"my profile\", index=1, term=1, ttlSeconds=5.0";
            var renewed = "[Node 1]: Lease renewed: key=\"my profile\", index=3, term=1, ttlSeconds=7.5";
            assertEquals(List.of(acquired, renewed), capture.messages());

            node.setCommitIndex(5);
            service.applyCommittedEntries();
            service.applyCommittedEntries();
            var released = "[Node 1]: Lease released: key=\"my profile\", index=5, term=1";
            assertEquals(List.of(acquired, renewed, released), capture.messages());
        }
    }

    @Test
    void doesNotApplyUncommittedEntries() {
        RaftNode node = node(3);
        node.getLogEntries().add(new LogEntry(1, 1, new Put("letter", StringNode.valueOf("A"))));
        KeyValueStateMachine machine = new KeyValueStateMachine();
        ApplyService service = new ApplyService(node, machine);

        service.applyCommittedEntries();

        assertTrue(machine.get("letter").isEmpty());
        assertEquals(0, node.getLastApplied());
    }

    @Test
    void failedCommandStopsApplicationAndRetryDoesNotRepeatSuccessfulPrefix() {
        RaftNode node = node(3);
        node.getLogEntries().addAll(List.of(new LogEntry(1, 1, put("A")), new LogEntry(2, 1, put("B"))));
        node.setCommitIndex(2);
        List<Command> commands = new ArrayList<>();
        AtomicBoolean fail = new AtomicBoolean(true);
        var kv = new KeyValueStateMachine();
        StateMachine machine = entry -> {
            if (entry.command().equals(put("B")) && fail.get()) {
                throw new IllegalStateException("temporary failure");
            }
            commands.add(entry.command());
            return kv.apply(entry);
        };
        ApplyService service = new ApplyService(node, machine);

        service.applyCommittedEntries();
        assertEquals(1, node.getLastApplied());
        assertEquals(List.of(put("A")), commands);
        assertEquals(List.of(putResult(1, "A")), service.resultsFor(1, 1));

        fail.set(false);
        service.applyCommittedEntries();
        assertEquals(2, node.getLastApplied());
        assertEquals(List.of(put("A"), put("B")), commands);
        assertEquals(List.of(putResult(2, "B")), service.resultsFor(2, 2));
    }
}
