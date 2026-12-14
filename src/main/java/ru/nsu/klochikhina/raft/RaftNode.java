package ru.nsu.klochikhina.raft;

import jakarta.annotation.PostConstruct;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import ru.nsu.klochikhina.raft.model.LogEntry;
import ru.nsu.klochikhina.raft.model.NoOp;
import ru.nsu.klochikhina.raft.model.NodeConfig;
import ru.nsu.klochikhina.raft.model.NodeInfo;
import ru.nsu.klochikhina.raft.model.NodeStatus;
import ru.nsu.klochikhina.raft.property.ClusterProperties;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

@Component
@Data
@Slf4j
@RequiredArgsConstructor
public class RaftNode {

    private final NodeConfig config;
    private final ClusterProperties clusterProperties;

    private volatile NodeStatus status;
    private final AtomicLong currentTerm = new AtomicLong(0L);
    private volatile Integer votedFor;
    private Integer leaderId;
    private long leaderSinceNanos;

    private List<LogEntry> logEntries;
    private int commitIndex;
    private int lastApplied;

    private Map<Integer, Integer> nextIndex;
    private Map<Integer, Integer> matchIndex;

    private volatile long lastHeartbeat;
    private volatile long electionTimeout;

    private final long lowerLimit = 250L;
    private final long upperLimit = 451L;

    @PostConstruct
    public void init() {
        status = NodeStatus.FOLLOWER;
        currentTerm.set(0L);
        votedFor = null;
        leaderId = null;

        logEntries = new ArrayList<>();
        commitIndex = 0;
        lastApplied = 0;

        int clusterSize = clusterProperties.getNodes().size();
        nextIndex = new HashMap<>(clusterSize);
        matchIndex = new HashMap<>(clusterSize);

        lastHeartbeat = System.currentTimeMillis();
        electionTimeout = randomElectionTimeout();

        logNodeInfo();
        logKnownNodes();
    }

    public synchronized void becomeCandidate() {
        status = NodeStatus.CANDIDATE;
        leaderId = null;
        long newTerm = currentTerm.incrementAndGet();
        votedFor = config.getNodeId();
        notifyAll();
        log.info("[Node {}]: Became CANDIDATE for term {}", config.getNodeId(), newTerm);
    }

    public synchronized void becomeFollower(long term) {
        if (term < currentTerm.get()) {
            return;
        }

        if (term > currentTerm.get() || status != NodeStatus.FOLLOWER) {
            if (term > currentTerm.get()) {
                currentTerm.set(term);
                votedFor = null;
            }
            status = NodeStatus.FOLLOWER;
            leaderId = null;
            notifyAll();
            log.info("[Node {}]: Became FOLLOWER for term {}", config.getNodeId(), term);
        }
    }

    public synchronized void becomeLeader() {
        if (status != NodeStatus.CANDIDATE) {
            return;
        }

        nextIndex.clear();
        matchIndex.clear();

        // Большинство копий NoOp текущего терма позволит зафиксировать и унаследованный префикс.
        // Начинаем отправку каждому follower с индекса самой NoOp.
        int noOpIndex = getLastLogIndex() + 1;
        logEntries.add(new LogEntry(noOpIndex, currentTerm.get(), new NoOp()));

        for (NodeInfo node : clusterProperties.getNodes()) {
            if (node.id() == config.getNodeId()) {
                continue;
            }

            nextIndex.put(node.id(), noOpIndex);
            matchIndex.put(node.id(), 0);
        }

        leaderId = config.getNodeId();
        leaderSinceNanos = System.nanoTime();
        status = NodeStatus.LEADER;
        log.info("[Node {}]: Became LEADER for term {}", config.getNodeId(), currentTerm.get());
    }

    private long randomElectionTimeout() {
        return ThreadLocalRandom.current().nextLong(lowerLimit, upperLimit);
    }

    public void resetElectionTimer() {
        lastHeartbeat = System.currentTimeMillis();
        electionTimeout = randomElectionTimeout();
    }

    public synchronized void setCommitIndex(int commitIndex) {
        this.commitIndex = commitIndex;
        notifyAll();
    }

    public synchronized void setLastApplied(int lastApplied) {
        this.lastApplied = lastApplied;
        notifyAll();
    }

    public synchronized int getLastLogIndex() {
        return logEntries.size();
    }

    public synchronized long getLogTerm(int index) {
        if (index == 0) {
            return 0L;
        }
        return logEntries.get(index - 1).term();
    }

    private void logNodeInfo() {
        log.info("[Node {}]: port = {}, status = {}, term = {}", config.getNodeId(), config.getPort(), status, currentTerm);
    }

    private void logKnownNodes() {
        log.info("[Node {}]: known nodes = {}", config.getNodeId(), clusterProperties.getNodes());
    }
}
