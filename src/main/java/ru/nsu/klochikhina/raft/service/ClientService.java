package ru.nsu.klochikhina.raft.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import ru.nsu.klochikhina.raft.dto.AddEntriesResponse;
import ru.nsu.klochikhina.raft.dto.HashtablePostInput;
import ru.nsu.klochikhina.raft.dto.HashtablePostOutput;
import ru.nsu.klochikhina.raft.model.LogEntry;
import ru.nsu.klochikhina.raft.model.Put;
import ru.nsu.klochikhina.raft.statemachine.KeyValueStateMachine;

import java.util.List;
import java.util.Optional;

@Service
@RequiredArgsConstructor
public class ClientService {

    private final RaftService raftService;
    private final KeyValueStateMachine stateMachine;

    public AddEntriesResponse addEntries(List<HashtablePostInput> entries) {
        List<Put> commands = entries.stream()
                .map(entry -> new Put(entry.key(), entry.value()))
                .toList();
        return raftService.addEntries(commands);
    }

    public Optional<HashtablePostOutput> getQuery(String key) {
        return stateMachine.get(key).map(value -> new HashtablePostOutput(key, value));
    }

    public List<HashtablePostOutput> showLog() {
        return raftService.logSnapshot().stream()
                .map(LogEntry::command)
                .filter(Put.class::isInstance)
                .map(Put.class::cast)
                .map(put -> new HashtablePostOutput(put.key(), put.value()))
                .toList();
    }
}
