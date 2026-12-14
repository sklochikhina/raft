package ru.nsu.klochikhina.raft.statemachine;

import org.springframework.stereotype.Component;
import ru.nsu.klochikhina.raft.model.Command;
import ru.nsu.klochikhina.raft.model.CompareAndSwap;
import ru.nsu.klochikhina.raft.model.NoOp;
import ru.nsu.klochikhina.raft.model.Put;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.databind.node.StringNode;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

@Component
public class KeyValueStateMachine implements StateMachine {

    private final Map<String, JsonNode> values = new HashMap<>();

    @Override
    public synchronized JsonNode apply(Command command) {
        return switch (command) {
            case Put put -> {
                JsonNode value = put.value();
                ObjectNode result = JsonNodeFactory.instance.objectNode();
                result.put("key", put.key());
                result.set("value", value.deepCopy());
                values.put(put.key(), value);
                yield result;
            }
            case CompareAndSwap cas -> applyCompareAndSwap(cas);
            case NoOp ignored -> StringNode.valueOf("noop");
        };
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
