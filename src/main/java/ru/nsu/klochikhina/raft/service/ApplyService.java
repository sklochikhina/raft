package ru.nsu.klochikhina.raft.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import ru.nsu.klochikhina.raft.RaftNode;
import ru.nsu.klochikhina.raft.dto.CommandResult;
import ru.nsu.klochikhina.raft.model.AcquireLease;
import ru.nsu.klochikhina.raft.model.LogEntry;
import ru.nsu.klochikhina.raft.model.ReleaseLease;
import ru.nsu.klochikhina.raft.statemachine.StateMachine;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.StringNode;

import java.util.ArrayList;
import java.util.List;

@Service
@RequiredArgsConstructor
@Slf4j
public class ApplyService {

    private final RaftNode raftNode;
    private final StateMachine stateMachine;
    private final List<CommandResult> results = new ArrayList<>();

    public void applyCommittedEntries() {
        synchronized (raftNode) {
            while (raftNode.getLastApplied() < raftNode.getCommitIndex()) {
                int index = raftNode.getLastApplied() + 1;
                LogEntry entry = raftNode.getLogEntries().get(index - 1);
                JsonNode result;
                try {
                    result = stateMachine.apply(entry);
                } catch (RuntimeException e) {
                    log.error("[Node {}]: Failed to apply entry: index={}, term={}",
                            raftNode.getConfig().getNodeId(), index, entry.term(), e);
                    return;
                }
                results.add(new CommandResult(index, result));
                raftNode.setLastApplied(index);
                logApplication(entry, result);
            }
        }
    }

    private void logApplication(LogEntry entry, JsonNode result) {
        int nodeId = raftNode.getConfig().getNodeId();
        switch (entry.command()) {
            case AcquireLease lease -> {
                String outcome = result.stringValue();
                var key = StringNode.valueOf(lease.key());
                if ("acquired".equals(outcome) || "renewed".equals(outcome)) {
                    log.info("[Node {}]: Lease {}: key={}, index={}, term={}, ttlSeconds={}",
                            nodeId, outcome, key, entry.index(), entry.term(), lease.ttlNanos() / 1_000_000_000.0);
                } else {
                    log.debug("[Node {}]: Lock request rejected: key={}, index={}, term={}, reason={}",
                            nodeId, key, entry.index(), entry.term(), outcome);
                }
            }
            case ReleaseLease lease -> {
                String outcome = result.stringValue();
                var key = StringNode.valueOf(lease.key());
                if ("released".equals(outcome)) {
                    log.info("[Node {}]: Lease released: key={}, index={}, term={}",
                            nodeId, key, entry.index(), entry.term());
                } else {
                    log.debug("[Node {}]: Release request rejected: key={}, index={}, term={}, reason={}",
                            nodeId, key, entry.index(), entry.term(), outcome);
                }
            }
            default -> log.debug("[Node {}]: Applied entry to state machine: index={}, term={}, command={}",
                    nodeId, entry.index(), entry.term(), entry.command());
        }
    }

    public List<CommandResult> resultsFor(int firstIndex, int lastIndex) {
        synchronized (raftNode) {
            return List.copyOf(results.subList(firstIndex - 1, lastIndex));
        }
    }
}
