package ru.nsu.klochikhina.raft.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.client.MockMvcClientHttpRequestFactory;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.client.RestClient;
import ru.nsu.klochikhina.raft.RaftNode;
import ru.nsu.klochikhina.raft.dto.AppendEntries;
import ru.nsu.klochikhina.raft.dto.AppendEntriesResponse;
import ru.nsu.klochikhina.raft.model.LogEntry;
import ru.nsu.klochikhina.raft.model.NoOp;
import ru.nsu.klochikhina.raft.model.NodeInfo;
import ru.nsu.klochikhina.raft.model.Put;
import ru.nsu.klochikhina.raft.service.NetworkService;
import ru.nsu.klochikhina.raft.service.ApplyService;
import ru.nsu.klochikhina.raft.service.RaftService;
import ru.nsu.klochikhina.raft.service.ReplicationService;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import static ru.nsu.klochikhina.raft.support.RaftTestFixture.*;

class RaftControllerTests {

    private RaftNode node;
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        node = node(3);
        NetworkService network = mock(NetworkService.class);
        when(network.sendAppendEntries(any(), any())).thenAnswer(_ -> new CompletableFuture<>());
        ApplyService application = application(node);
        RaftService service = new RaftService(node, new ReplicationService(node, network, application), application);
        mvc = MockMvcBuilders.standaloneSetup(new RaftController(service)).build();
    }

    @Test
    void clientWritesHaveMovedOutOfRaftController() throws Exception {
        mvc.perform(post("/raft/add_entries").contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isNotFound());
    }

    @Test
    void statusIncludesLogAndCommittedBoundaryOnFollower() throws Exception {
        node.getCurrentTerm().set(1);
        node.getLogEntries().addAll(List.of(new LogEntry(1, 1, put("A")), new LogEntry(2, 1, put("B"))));
        node.setCommitIndex(1);

        mvc.perform(get("/raft/status"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.nodeInfo.id").value(1))
                .andExpect(jsonPath("$.status").value("FOLLOWER"))
                .andExpect(jsonPath("$.currentTerm").value(1))
                .andExpect(jsonPath("$.peers.length()").value(2))
                .andExpect(jsonPath("$.entries.length()").value(2))
                .andExpect(jsonPath("$.entries[0].index").value(1))
                .andExpect(jsonPath("$.entries[0].term").value(1))
                .andExpect(jsonPath("$.entries[1].index").value(2))
                .andExpect(jsonPath("$.entries[1].command.value").value("B"))
                .andExpect(jsonPath("$.commitIndex").value(1))
                .andExpect(jsonPath("$.lastApplied").value(0));
    }

    @Test
    void removedShowLogEndpointReturnsNotFound() throws Exception {
        mvc.perform(get("/raft/show_log"))
                .andExpect(status().isNotFound());
    }

    @Test
    void statusEndpointReportsNodeAndPeers() throws Exception {
        electLeader(node);
        mvc.perform(get("/raft/status"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.nodeInfo.id").value(1))
                .andExpect(jsonPath("$.status").value("LEADER"))
                .andExpect(jsonPath("$.currentTerm").value(1))
                .andExpect(jsonPath("$.peers.length()").value(2))
                .andExpect(jsonPath("$.entries.length()").value(1))
                .andExpect(jsonPath("$.entries[0].command.type").value("noop"))
                .andExpect(jsonPath("$.commitIndex").value(0))
                .andExpect(jsonPath("$.lastApplied").value(0));
    }

    @Test
    void requestVoteEndpointDeserializesLogMetadata() throws Exception {
        mvc.perform(post("/raft/request_vote").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"term\":2,\"candidateId\":2,\"lastLogTerm\":0,\"lastLogIndex\":0}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.voteGranted").value(true))
                .andExpect(jsonPath("$.term").value(2));
        assertEquals(2, node.getVotedFor());
    }

    @Test
    void appendEntriesEndpointStoresAndCommitsReplicatedCommands() throws Exception {
        mvc.perform(post("/raft/append_entries").contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"term":2,"leaderId":2,"prevLogIndex":0,"prevLogTerm":0,
                                 "entries":[{"index":1,"term":2,"command":{"type":"put","key":"key","value":"A"}}],
                                 "leaderCommit":1}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.term").value(2));
        assertEquals(List.of(new LogEntry(1, 2, put("A"))), node.getLogEntries());
        assertEquals(1, node.getCommitIndex());
        assertEquals(1, node.getLastApplied());
    }

    @Test
    void appendEntriesRejectsAStringCommandWithoutAppendingTheValidPrefix() throws Exception {
        mvc.perform(post("/raft/append_entries").contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"term":2,"leaderId":2,"prevLogIndex":0,"prevLogTerm":0,"leaderCommit":2,
                                 "entries":[
                                   {"index":1,"term":2,"command":{"type":"put","key":"city","value":"Томск"}},
                                   {"index":2,"term":2,"command":"NoOp"}]}
                                """))
                .andExpect(status().isBadRequest());
        assertTrue(node.getLogEntries().isEmpty());
        assertEquals(0, node.getCommitIndex());
        assertEquals(0, node.getLastApplied());
    }

    @Test
    void appendEntriesTransfersNoOpAndPutWithNestedJsonToFollower() throws Exception {
        RaftNode leader = node(2, 3);
        leader.getCurrentTerm().set(1);
        electLeader(leader);
        long term = leader.getCurrentTerm().get();
        JsonNode profile = new JsonMapper().readTree("""
                {"name":"Софья","settings":{"flags":[true,null],"attempts":3}}
                """);
        List<LogEntry> entries = List.of(
                new LogEntry(1, term, new NoOp()),
                new LogEntry(2, term, new Put("profile", profile)),
                new LogEntry(3, term, put("NoOp"))
        );
        AppendEntries request = new AppendEntries(term, leader.getConfig().getNodeId(), 0, 0, entries, 0);
        RestClient client = RestClient.builder()
                .requestFactory(new MockMvcClientHttpRequestFactory(mvc))
                .build();
        NetworkService transport = new NetworkService(client, leader, leader.getClusterProperties());
        NodeInfo follower = leader.getClusterProperties().getNodes().getFirst();

        AppendEntriesResponse response = transport.sendAppendEntries(follower, request).get(5, TimeUnit.SECONDS);

        assertEquals(new AppendEntriesResponse(true, term), response);
        assertEquals(entries, node.getLogEntries());
        mvc.perform(get("/raft/status"))
                .andExpect(jsonPath("$.entries[0].command.type").value("noop"))
                .andExpect(jsonPath("$.entries[1].command.type").value("put"))
                .andExpect(jsonPath("$.entries[1].command.value.settings.flags[0]").value(true))
                .andExpect(jsonPath("$.entries[2].command.type").value("put"))
                .andExpect(jsonPath("$.entries[2].command.value").value("NoOp"));
    }
}
