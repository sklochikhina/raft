package ru.nsu.klochikhina.raft.service;

import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.web.util.UriComponentsBuilder;
import ru.nsu.klochikhina.raft.dto.AddEntriesResponse;
import ru.nsu.klochikhina.raft.dto.CommandResult;
import ru.nsu.klochikhina.raft.dto.HashtableCasInput;
import ru.nsu.klochikhina.raft.dto.HashtablePostInput;
import ru.nsu.klochikhina.raft.dto.HashtablePostOutput;
import ru.nsu.klochikhina.raft.model.CompareAndSwap;
import ru.nsu.klochikhina.raft.model.LogEntry;
import ru.nsu.klochikhina.raft.model.Put;
import ru.nsu.klochikhina.raft.statemachine.KeyValueStateMachine;

import java.net.URI;
import java.util.List;
import java.util.Map;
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

    public ResponseEntity<?> compareAndSwap(HashtableCasInput input) {
        AddEntriesResponse response = raftService.submitCommand(
                new CompareAndSwap(input.key(), input.expected(), input.newValue()));
        return switch (response.status()) {
            case OK -> casResult(response.results().getFirst());
            case TEMPORARY_REDIRECT -> redirectToLeader();
            case CONFLICT -> error(HttpStatus.CONFLICT, "entry_lost");
            case GATEWAY_TIMEOUT, SERVICE_UNAVAILABLE -> error(HttpStatus.SERVICE_UNAVAILABLE, "apply_timeout");
            default -> throw new IllegalStateException("Unexpected Raft status: " + response.status());
        };
    }

    private ResponseEntity<?> casResult(CommandResult result) {
        return switch (result.result().stringValue()) {
            case "swapped" -> ResponseEntity.ok(Map.of("leader_log_index", result.index()));
            case "not_found" -> error(HttpStatus.NOT_FOUND, "not_found");
            case "mismatch" -> error(HttpStatus.PRECONDITION_FAILED, "mismatch");
            default -> throw new IllegalStateException("Unexpected CAS result: " + result.result());
        };
    }

    private ResponseEntity<?> redirectToLeader() {
        var leader = raftService.knownLeader().orElse(null);
        if (leader == null) {
            return error(HttpStatus.SERVICE_UNAVAILABLE, "leader_unknown");
        }

        URI location = UriComponentsBuilder.newInstance()
                .scheme("http")
                .host(leader.host())
                .port(leader.port())
                .path("/cas")
                .build()
                .toUri();
        return ResponseEntity.status(HttpStatus.TEMPORARY_REDIRECT).location(location).build();
    }

    private ResponseEntity<Map<String, String>> error(HttpStatus status, String code) {
        return ResponseEntity.status(status).body(Map.of("error", code));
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
