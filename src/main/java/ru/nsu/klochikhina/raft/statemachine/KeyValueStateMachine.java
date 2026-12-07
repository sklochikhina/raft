package ru.nsu.klochikhina.raft.statemachine;

import org.springframework.stereotype.Component;
import ru.nsu.klochikhina.raft.model.Command;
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
            case NoOp ignored -> StringNode.valueOf("noop");
        };
    }

    public synchronized Optional<JsonNode> get(String key) {
        return Optional.ofNullable(values.get(key)).map(JsonNode::deepCopy);
    }
}
