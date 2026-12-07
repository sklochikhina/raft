package ru.nsu.klochikhina.raft.support;

import ru.nsu.klochikhina.raft.RaftNode;
import org.springframework.http.HttpStatus;
import ru.nsu.klochikhina.raft.dto.AddEntriesResponse;
import ru.nsu.klochikhina.raft.dto.CommandResult;
import ru.nsu.klochikhina.raft.model.NodeConfig;
import ru.nsu.klochikhina.raft.model.NodeInfo;
import ru.nsu.klochikhina.raft.model.Put;
import ru.nsu.klochikhina.raft.property.ClusterProperties;
import ru.nsu.klochikhina.raft.service.ApplyService;
import ru.nsu.klochikhina.raft.statemachine.KeyValueStateMachine;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.StringNode;

import java.util.ArrayList;
import java.util.List;

public final class RaftTestFixture {

    private RaftTestFixture() {
    }

    public static RaftNode node(int clusterSize) {
        return node(1, clusterSize);
    }

    public static RaftNode node(int nodeId, int clusterSize) {
        NodeConfig config = new NodeConfig() {
            @Override
            public int getNodeId() {
                return nodeId;
            }

            @Override
            public int getPort() {
                return 8080 + nodeId;
            }
        };
        ClusterProperties cluster = new ClusterProperties();
        List<NodeInfo> nodes = new ArrayList<>();
        for (int id = 1; id <= clusterSize; id++) {
            nodes.add(new NodeInfo(id, 8080 + id, "localhost"));
        }
        cluster.setNodes(nodes);
        RaftNode node = new RaftNode(config, cluster);
        node.init();
        return node;
    }

    public static void electLeader(RaftNode node) {
        node.becomeCandidate();
        node.becomeLeader();
    }

    public static ApplyService application(RaftNode node) {
        return new ApplyService(node, new KeyValueStateMachine());
    }

    public static Put put(String value) {
        return new Put("key", StringNode.valueOf(value));
    }

    public static CommandResult putResult(int index, String value) {
        return new CommandResult(index, JsonNodeFactory.instance.objectNode().put("key", "key").put("value", value));
    }

    public static AddEntriesResponse appliedResponse(int firstIndex, String... values) {
        List<CommandResult> results = new ArrayList<>();
        for (int offset = 0; offset < values.length; offset++) {
            results.add(putResult(firstIndex + offset, values[offset]));
        }
        return new AddEntriesResponse(HttpStatus.OK, true, true, List.copyOf(results));
    }
}
