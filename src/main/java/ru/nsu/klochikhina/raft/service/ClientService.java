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
import ru.nsu.klochikhina.raft.dto.LockInput;
import ru.nsu.klochikhina.raft.dto.ReleaseInput;
import ru.nsu.klochikhina.raft.model.AcquireLease;
import ru.nsu.klochikhina.raft.model.CompareAndSwap;
import ru.nsu.klochikhina.raft.model.LogEntry;
import ru.nsu.klochikhina.raft.model.Put;
import ru.nsu.klochikhina.raft.model.ReleaseLease;
import ru.nsu.klochikhina.raft.statemachine.KeyValueStateMachine;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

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

    public ResponseEntity<?> put(HashtablePostInput input) {
        var response = raftService.submitCommand(new Put(input.key(), input.value()));
        return writeResponse(response, "/query", this::appliedWrite);
    }

    public ResponseEntity<?> compareAndSwap(HashtableCasInput input) {
        var response = raftService.submitCommand(new CompareAndSwap(input.key(), input.expected(), input.newValue()));
        return writeResponse(response, "/cas", this::casResult);
    }

    public ResponseEntity<?> lock(LockInput input) {
        var response = raftService.submitLease((term, elapsedNanos) ->
                new AcquireLease(input.key(), input.ownerId(), input.ttlNanos(), term, elapsedNanos));
        return leaseResponse(response, "/lock");
    }

    public ResponseEntity<?> release(ReleaseInput input) {
        var response = raftService.submitLease((_, elapsedNanos) ->
                new ReleaseLease(input.key(), input.ownerId(), stateMachine.leaseVersion(input.key()), elapsedNanos));
        return leaseResponse(response, "/release");
    }

    private ResponseEntity<?> leaseResponse(Optional<AddEntriesResponse> response, String path) {
        if (response.isEmpty()) {
            return error(HttpStatus.SERVICE_UNAVAILABLE, "leader_not_ready");
        }
        return writeResponse(response.get(), path, this::leaseResult);
    }

    private ResponseEntity<?> writeResponse(AddEntriesResponse response, String path,
                                             Function<CommandResult, ResponseEntity<?>> applied) {
        return switch (response.status()) {
            case OK -> applied.apply(response.results().getFirst());
            case TEMPORARY_REDIRECT -> redirectToLeader(path, null);
            case CONFLICT -> error(HttpStatus.CONFLICT, "entry_lost");
            case GATEWAY_TIMEOUT, SERVICE_UNAVAILABLE -> error(HttpStatus.SERVICE_UNAVAILABLE, "apply_timeout");
            default -> throw new IllegalStateException("Unexpected Raft status: " + response.status());
        };
    }

    private ResponseEntity<?> leaseResult(CommandResult result) {
        String outcome = result.result().stringValue();
        return switch (outcome) {
            case "acquired", "renewed", "released" -> appliedWrite(result);
            case "lease_held", "owner_retired", "lease_changed" -> error(HttpStatus.PRECONDITION_FAILED, outcome);
            default -> throw new IllegalStateException("Unexpected lease result: " + result.result());
        };
    }

    private ResponseEntity<Map<String, Integer>> appliedWrite(CommandResult result) {
        return ResponseEntity.ok(Map.of("leader_log_index", result.index()));
    }

    private ResponseEntity<?> casResult(CommandResult result) {
        return switch (result.result().stringValue()) {
            case "swapped" -> appliedWrite(result);
            case "not_found" -> error(HttpStatus.NOT_FOUND, "not_found");
            case "mismatch" -> error(HttpStatus.PRECONDITION_FAILED, "mismatch");
            default -> throw new IllegalStateException("Unexpected CAS result: " + result.result());
        };
    }

    private ResponseEntity<?> redirectToLeader(String path, String key) {
        var leader = raftService.knownLeader().orElse(null);
        if (leader == null) {
            return error(HttpStatus.SERVICE_UNAVAILABLE, "leader_unknown");
        }

        var target = UriComponentsBuilder.newInstance()
                .scheme("http")
                .host(leader.host())
                .port(leader.port())
                .path(path);
        URI location = key == null
                ? target.build().toUri()
                : target.queryParam("key", "{key}").encode().buildAndExpand(key).toUri();
        return ResponseEntity.status(HttpStatus.TEMPORARY_REDIRECT).location(location).build();
    }

    private ResponseEntity<Map<String, String>> error(HttpStatus status, String code) {
        return ResponseEntity.status(status).body(Map.of("error", code));
    }

    public ResponseEntity<?> getQuery(String key) {
        if (!raftService.isLeader()) {
            return redirectToLeader("/query", key);
        }
        var value = stateMachine.get(key);
        if (value.isEmpty()) {
            return error(HttpStatus.NOT_FOUND, "not_found");
        }
        return ResponseEntity.ok(new HashtablePostOutput(key, value.get()));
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
