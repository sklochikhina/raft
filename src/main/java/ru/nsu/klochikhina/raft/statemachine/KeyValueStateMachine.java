package ru.nsu.klochikhina.raft.statemachine;

import org.springframework.stereotype.Component;
import ru.nsu.klochikhina.raft.model.AcquireLease;
import ru.nsu.klochikhina.raft.model.CompareAndSwap;
import ru.nsu.klochikhina.raft.model.LogEntry;
import ru.nsu.klochikhina.raft.model.NoOp;
import ru.nsu.klochikhina.raft.model.Put;
import ru.nsu.klochikhina.raft.model.ReleaseLease;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.databind.node.StringNode;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

@Component
public class KeyValueStateMachine implements StateMachine {

    private final Map<String, JsonNode> values = new HashMap<>();
    private final Map<String, Lease> leases = new HashMap<>();
    private final Map<String, Set<String>> retiredOwners = new HashMap<>();

    private record Lease(AcquireLease grant, int version) {}

    @Override
    public synchronized JsonNode apply(LogEntry entry) {
        return switch (entry.command()) {
            case Put put -> {
                JsonNode value = put.value();
                ObjectNode result = JsonNodeFactory.instance.objectNode();
                result.put("key", put.key());
                result.set("value", value.deepCopy());
                values.put(put.key(), value);
                yield result;
            }
            case CompareAndSwap cas -> applyCompareAndSwap(cas);
            case AcquireLease lease -> applyAcquireLease(lease, entry.index());
            case ReleaseLease lease -> applyReleaseLease(lease, entry.term());
            case NoOp ignored -> StringNode.valueOf("noop");
        };
    }

    private JsonNode applyAcquireLease(AcquireLease request, int version) {
        String key = request.key();
        Lease current = activeLease(key, request.term(), request.elapsedNanos());

        if (retiredOwners.getOrDefault(key, Set.of()).contains(request.ownerId())) {
            return StringNode.valueOf("owner_retired");
        }
        if (current != null && !current.grant().ownerId().equals(request.ownerId())) {
            return StringNode.valueOf("lease_held");
        }

        leases.put(key, new Lease(request, version));
        return StringNode.valueOf(current == null ? "acquired" : "renewed");
    }

    private JsonNode applyReleaseLease(ReleaseLease request, long term) {
        Lease current = activeLease(request.key(), term, request.elapsedNanos());
        if (current == null || !current.grant().ownerId().equals(request.ownerId())) {
            return StringNode.valueOf("owner_retired");
        }
        if (current.version() != request.expectedVersion()) {
            return StringNode.valueOf("lease_changed");
        }

        retireLease(current);
        return StringNode.valueOf("released");
    }

    public synchronized int leaseVersion(String key) {
        Lease current = leases.get(key);
        return current == null ? 0 : current.version();
    }

    private void retireLease(Lease lease) {
        AcquireLease grant = lease.grant();
        retiredOwners.computeIfAbsent(grant.key(), ignored -> new HashSet<>()).add(grant.ownerId());
        leases.remove(grant.key());
    }

    private Lease activeLease(String key, long term, long elapsedNanos) {
        Lease current = leases.get(key);
        if (current != null && isExpired(current.grant(), term, elapsedNanos)) {
            retireLease(current);
            return null;
        }
        return current;
    }

    private boolean isExpired(AcquireLease current, long term, long elapsedNanos) {
        long elapsed = term == current.term() ? elapsedNanos - current.elapsedNanos() : elapsedNanos;
        return elapsed >= current.ttlNanos();
    }

    private JsonNode applyCompareAndSwap(CompareAndSwap cas) {
        JsonNode current = values.get(cas.key());
        if (current == null) {
            return StringNode.valueOf("not_found");
        }
        if (!current.equals(KeyValueStateMachine::compareJsonLeaves, cas.expected())) {
            return StringNode.valueOf("mismatch");
        }
        values.put(cas.key(), cas.newValue());
        return StringNode.valueOf("swapped");
    }

    private static int compareJsonLeaves(JsonNode left, JsonNode right) {
        if (left.isNumber() && right.isNumber()) {
            return left.decimalValue().compareTo(right.decimalValue());
        }
        return left.equals(right) ? 0 : 1;
    }

    public synchronized Optional<JsonNode> get(String key) {
        return Optional.ofNullable(values.get(key)).map(JsonNode::deepCopy);
    }
}
