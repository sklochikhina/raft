package ru.nsu.klochikhina.raft.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import ru.nsu.klochikhina.raft.RaftNode;
import ru.nsu.klochikhina.raft.dto.AppendEntries;
import ru.nsu.klochikhina.raft.dto.AppendEntriesResponse;
import ru.nsu.klochikhina.raft.model.AcquireLease;
import ru.nsu.klochikhina.raft.model.CompareAndSwap;
import ru.nsu.klochikhina.raft.model.LogEntry;
import ru.nsu.klochikhina.raft.model.NodeStatus;
import ru.nsu.klochikhina.raft.model.Put;
import ru.nsu.klochikhina.raft.model.ReleaseLease;
import ru.nsu.klochikhina.raft.service.ApplyService;
import ru.nsu.klochikhina.raft.service.ClientService;
import ru.nsu.klochikhina.raft.service.NetworkService;
import ru.nsu.klochikhina.raft.service.RaftService;
import ru.nsu.klochikhina.raft.service.ReplicationService;
import ru.nsu.klochikhina.raft.statemachine.KeyValueStateMachine;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.json.JsonCompareMode.STRICT;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import static ru.nsu.klochikhina.raft.support.RaftTestFixture.*;

class ClientControllerTests {

    private final JsonMapper json = new JsonMapper();
    private RaftNode node;
    private NetworkService network;
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        setUpCluster(3);
    }

    private void setUpCluster(int size) {
        node = node(size);
        network = mock(NetworkService.class);
        var machine = new KeyValueStateMachine();
        ApplyService application = new ApplyService(node, machine);
        RaftService raft = new RaftService(node, new ReplicationService(node, network, application), application);
        mvc = MockMvcBuilders.standaloneSetup(new ClientController(new ClientService(raft, machine)), new RaftController(raft))
                .setControllerAdvice(new ClientApiExceptionHandler())
                .build();
    }

    private ResultActions postJson(String path, String body) throws Exception {
        return mvc.perform(post(path).contentType(MediaType.APPLICATION_JSON).content(body));
    }

    private ResultActions read(String key) throws Exception {
        return mvc.perform(get("/query").param("key", key));
    }

    @Test
    void batchPreservesValueTypesAndOrderInReplicationAndAppliedResults() throws Exception {
        electLeader(node);
        when(network.sendAppendEntries(any(), any()))
                .thenReturn(CompletableFuture.completedFuture(new AppendEntriesResponse(true, 1)));
        String body = """
                {"entries":[
                  {"key":"profile","value":"NoOp"},
                  {"key":"number","value":2.75},
                  {"key":"list","value":["one",false,null]},
                  {"key":"profile","value":{"settings":{"enabled":true,"levels":[1,2]}}},
                  {"key":"enabled","value":true},
                  {"key":"disabled","value":false},
                  {"key":"","value":null}
                ]}
                """;

        var response = postJson("/add_entries", body)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("200 OK"))
                .andExpect(jsonPath("$.committed").value(true))
                .andExpect(jsonPath("$.applied").value(true))
                .andReturn().getResponse();

        JsonNode pairs = json.readTree(body).get("entries");
        JsonNode results = json.readTree(response.getContentAsByteArray()).get("results");
        assertEquals(pairs.size() + 1, node.getLastApplied());
        assertEquals(pairs.size(), results.size());
        for (int i = 0; i < pairs.size(); i++) {
            JsonNode pair = pairs.get(i);
            assertEquals(new LogEntry(i + 2, 1, new Put(pair.get("key").stringValue(), pair.get("value"))),
                    node.getLogEntries().get(i + 1));
            assertEquals(i + 2, results.get(i).get("index").intValue());
            assertEquals(pair, results.get(i).get("result"));
        }
        var requests = ArgumentCaptor.forClass(AppendEntries.class);
        verify(network, times(2)).sendAppendEntries(any(), requests.capture());
        requests.getAllValues().forEach(request -> assertEquals(node.getLogEntries(), request.entries()));

        for (int i : new int[]{1, 2, 3, 4, 5}) {
            JsonNode pair = pairs.get(i);
            read(pair.get("key").stringValue())
                    .andExpect(status().isOk())
                    .andExpect(content().json(pair.toString(), STRICT));
        }
    }

    @Test
    void singleQueryReturnsLogIndexAfterApplicationOnSingleNode() throws Exception {
        setUpCluster(1);
        electLeader(node);
        postJson("/query", """
                {"key":"profile","value":{"name":"Софья"}}
                """)
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(content().json("""
                        {"leader_log_index":2}
                        """, STRICT));
        assertEquals(2, node.getLastApplied());
        read("profile").andExpect(status().isOk()).andExpect(content().json("""
                {"key":"profile","value":{"name":"Софья"}}
                """, STRICT));
    }

    @Test
    void aStoredJsonNullAndAnUnknownKeyGiveDifferentResponses() throws Exception {
        setUpCluster(1);
        electLeader(node);
        read(" ").andExpect(status().isNotFound())
                .andExpect(content().json("""
                        {"error":"not_found"}
                        """, STRICT));

        postJson("/query", """
                {"key":" ","value":null}
                """).andExpect(status().isOk());

        read(" ").andExpect(status().isOk()).andExpect(content().json("""
                {"key":" ","value":null}
                """, STRICT));
        read("unknown").andExpect(status().isNotFound())
                .andExpect(content().json("""
                        {"error":"not_found"}
                        """, STRICT));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void singleQueryAcceptsBooleanValueAndReturnsItOnRead(boolean value) throws Exception {
        setUpCluster(1);
        electLeader(node);
        String pair = """
                {"key":"catalog:bool_%s","value":%s}
                """.formatted(value, value);

        postJson("/query", pair).andExpect(status().isOk())
                .andExpect(content().json("""
                        {"leader_log_index":2}
                        """, STRICT));

        read("catalog:bool_" + value).andExpect(status().isOk())
                .andExpect(content().json(pair, STRICT));
    }

    @Test
    void casDistinguishesStoredNullFromMissingKeyAndReturnsTheAppliedIndex() throws Exception {
        setUpCluster(1);
        electLeader(node);
        String cas = """
                {"key":"flag","expected":null,"new":true}
                """;

        postJson("/cas", cas).andExpect(status().isNotFound())
                .andExpect(content().json("""
                        {"error":"not_found"}
                        """, STRICT));
        read("flag").andExpect(status().isNotFound());

        postJson("/query", """
                {"key":"flag","value":null}
                """).andExpect(status().isOk());
        postJson("/cas", cas).andExpect(status().isOk())
                .andExpect(content().json("""
                        {"leader_log_index":4}
                        """, STRICT));
        assertInstanceOf(CompareAndSwap.class, node.getLogEntries().getLast().command());
        assertEquals(4, node.getLastApplied());

        postJson("/cas", """
                {"key":"flag","expected":1,"new":false}
                """).andExpect(status().isPreconditionFailed())
                .andExpect(content().json("""
                        {"error":"mismatch"}
                        """, STRICT));
        read("flag").andExpect(status().isOk()).andExpect(jsonPath("$.value").value(true));
        assertEquals(5, node.getLastApplied());
    }

    @Test
    void casComparesJsonObjectsAndNumbersByValueAndArraysInOrder() throws Exception {
        setUpCluster(1);
        electLeader(node);
        postJson("/query", """
                {"key":"settings","value":{"levels":[1,2],"enabled":true}}
                """).andExpect(status().isOk());
        postJson("/cas", """
                {"key":"settings","expected":{"enabled":true,"levels":[2,1]},"new":null}
                """).andExpect(status().isPreconditionFailed());
        postJson("/cas", """
                {"key":"settings","expected":{"enabled":true,"levels":[1.0,2.0]},"new":null}
                """).andExpect(status().isOk());
        read("settings").andExpect(status().isOk()).andExpect(content().json("""
                {"key":"settings","value":null}
                """, STRICT));
    }

    @Test
    void concurrentCasRequestsCompareInRaftLogOrder() throws Exception {
        electLeader(node);
        node.getClusterProperties().setCommitTimeout(5000);
        var replication = mock(ReplicationService.class);
        var machine = new KeyValueStateMachine();
        var application = new ApplyService(node, machine);
        var raft = new RaftService(node, replication, application);
        mvc = MockMvcBuilders.standaloneSetup(new ClientController(new ClientService(raft, machine)))
                .setControllerAdvice(new ClientApiExceptionHandler())
                .build();

        doAnswer(_ -> {
            node.setCommitIndex(2);
            application.applyCommittedEntries();
            return null;
        }).when(replication).replicateLog();
        postJson("/query", """
                {"key":"owner","value":"free"}
                """).andExpect(status().isOk());

        CountDownLatch submitted = new CountDownLatch(2);
        doAnswer(_ -> {
            submitted.countDown();
            return null;
        }).when(replication).replicateLog();

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var alice = executor.submit(() -> postJson("/cas", """
                    {"key":"owner","expected":"free","new":"alice"}
                    """).andReturn());
            var bob = executor.submit(() -> postJson("/cas", """
                    {"key":"owner","expected":"free","new":"bob"}
                    """).andReturn());
            assertTrue(submitted.await(2, TimeUnit.SECONDS));
            assertEquals(4, node.getLastLogIndex());
            assertFalse(alice.isDone());
            assertFalse(bob.isDone());
            read("owner").andExpect(jsonPath("$.value").value("free"));

            synchronized (node) {
                node.setCommitIndex(4);
                application.applyCommittedEntries();
            }

            MvcResult aliceResult = alice.get(2, TimeUnit.SECONDS);
            MvcResult bobResult = bob.get(2, TimeUnit.SECONDS);
            var winner = assertInstanceOf(CompareAndSwap.class, node.getLogEntries().get(2).command());
            boolean aliceWon = winner.newValue().stringValue().equals("alice");
            var success = (aliceWon ? aliceResult : bobResult).getResponse();
            var mismatch = (aliceWon ? bobResult : aliceResult).getResponse();
            assertEquals(200, success.getStatus());
            assertEquals(json.readTree("{\"leader_log_index\":3}"), json.readTree(success.getContentAsByteArray()));
            assertEquals(412, mismatch.getStatus());
            assertEquals(json.readTree("{\"error\":\"mismatch\"}"), json.readTree(mismatch.getContentAsByteArray()));
            read("owner").andExpect(jsonPath("$.value").value(winner.newValue().stringValue()));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"{\"key\":\"a\",\"new\":null}", "{\"key\":\"a\",\"expected\":null}",
            "{\"key\":1,\"expected\":null,\"new\":null}"})
    void casValidatesRequiredFieldsBeforeAppending(String body) throws Exception {
        electLeader(node);
        postJson("/cas", body).andExpect(status().is(422))
                .andExpect(jsonPath("$.detail[0].loc[0]").value("body"));
        assertEquals(1, node.getLastLogIndex());
        verifyNoInteractions(network);
    }

    @Test
    void followerRedirectsCasOnlyWhenItKnowsTheLeader() throws Exception {
        String cas = """
                {"key":"flag","expected":null,"new":true}
                """;
        postJson("/cas", cas).andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("leader_unknown"));
        postJson("/raft/append_entries", """
                {"term":2,"leaderId":2,"prevLogIndex":0,"prevLogTerm":0,"entries":[],"leaderCommit":0}
                """).andExpect(jsonPath("$.success").value(true));
        postJson("/cas", cas).andExpect(status().isTemporaryRedirect())
                .andExpect(header().string(HttpHeaders.LOCATION, "http://localhost:8082/cas"));
        assertTrue(node.getLogEntries().isEmpty());

        node.becomeCandidate();
        postJson("/cas", cas).andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("leader_unknown"));
        verifyNoInteractions(network);
    }

    @Test
    void onlyOneConcurrentLockRequestForTheSameKeySucceeds() throws Exception {
        electLeader(node);
        var replication = mock(ReplicationService.class);
        var machine = new KeyValueStateMachine();
        var application = new ApplyService(node, machine);
        var raft = new RaftService(node, replication, application);
        mvc = MockMvcBuilders.standaloneSetup(new ClientController(new ClientService(raft, machine)))
                .setControllerAdvice(new ClientApiExceptionHandler())
                .build();

        node.setCommitIndex(1);
        application.applyCommittedEntries();

        CountDownLatch submitted = new CountDownLatch(2);
        doAnswer(_ -> {
            submitted.countDown();
            return null;
        }).when(replication).replicateLog();

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var alice = executor.submit(() -> postJson("/lock", """
                    {"key":"worker","owner_id":"alice","ttl":30.5}
                    """).andReturn().getResponse());
            var bob = executor.submit(() -> postJson("/lock", """
                    {"key":"worker","owner_id":"bob","ttl":30.5}
                    """).andReturn().getResponse());

            assertTrue(submitted.await(2, TimeUnit.SECONDS));
            assertEquals(1, node.getLastApplied());
            node.setCommitIndex(3);
            application.applyCommittedEntries();

            var aliceResponse = alice.get(2, TimeUnit.SECONDS);
            var bobResponse = bob.get(2, TimeUnit.SECONDS);
            var lease = assertInstanceOf(AcquireLease.class, node.getLogEntries().get(1).command());
            boolean aliceWon = lease.ownerId().equals("alice");
            var winner = aliceWon ? aliceResponse : bobResponse;
            var loser = aliceWon ? bobResponse : aliceResponse;
            assertEquals(200, winner.getStatus());
            assertEquals(json.readTree("{\"leader_log_index\":2}"), json.readTree(winner.getContentAsByteArray()));
            assertEquals(412, loser.getStatus());
            assertEquals(json.readTree("{\"error\":\"lease_held\"}"), json.readTree(loser.getContentAsByteArray()));
            assertEquals(3, node.getLastApplied());
        }
    }

    @Test
    void lockWaitsForTheLeadersNoOpAndCanRenewWithoutChangingKv() throws Exception {
        setUpCluster(1);
        electLeader(node);
        String request = """
                {"key":"worker","owner_id":"alice","ttl":30.5}
                """;
        postJson("/lock", request).andExpect(status().isServiceUnavailable())
                .andExpect(content().json("{\"error\":\"leader_not_ready\"}", STRICT));
        assertEquals(1, node.getLastLogIndex());

        postJson("/query", """
                {"key":"worker","value":"profile"}
                """).andExpect(status().isOk());
        postJson("/lock", request).andExpect(status().isOk())
                .andExpect(content().json("{\"leader_log_index\":3}", STRICT));
        var lock = assertInstanceOf(AcquireLease.class, node.getLogEntries().getLast().command());
        assertEquals(30_500_000_000L, lock.ttlNanos());

        postJson("/lock", """
                {"key":"worker","owner_id":"alice","ttl":86400}
                """).andExpect(status().isOk())
                .andExpect(content().json("{\"leader_log_index\":4}", STRICT));
        read("worker").andExpect(status().isOk())
                .andExpect(content().json("{\"key\":\"worker\",\"value\":\"profile\"}", STRICT));
    }

    @Test
    void followerRedirectsLockOnlyWhenItKnowsTheLeader() throws Exception {
        String request = """
                {"key":"worker","owner_id":"alice","ttl":30}
                """;
        postJson("/lock", request).andExpect(status().isServiceUnavailable())
                .andExpect(content().json("{\"error\":\"leader_unknown\"}", STRICT));
        postJson("/raft/append_entries", """
                {"term":2,"leaderId":2,"prevLogIndex":0,"prevLogTerm":0,"entries":[],"leaderCommit":0}
                """).andExpect(jsonPath("$.success").value(true));
        postJson("/lock", request).andExpect(status().isTemporaryRedirect())
                .andExpect(header().string(HttpHeaders.LOCATION, "http://localhost:8082/lock"));
        assertEquals(0, node.getLastLogIndex());
        verifyNoInteractions(network);
    }

    @ParameterizedTest
    @ValueSource(strings = {"{}", "{\"key\":\"\",\"owner_id\":\"a\",\"ttl\":1}",
            "{\"key\":\"k\",\"owner_id\":\"\",\"ttl\":1}", "{\"key\":\"k\",\"owner_id\":1,\"ttl\":1}",
            "{\"key\":\"k\",\"owner_id\":\"a\",\"ttl\":\"1\"}", "{\"key\":\"k\",\"owner_id\":\"a\",\"ttl\":0}",
            "{\"key\":\"k\",\"owner_id\":\"a\",\"ttl\":86400.01}"})
    void invalidLockRequestReturns422(String body) throws Exception {
        postJson("/lock", body).andExpect(status().is(422))
                .andExpect(jsonPath("$.detail[0].loc[0]").value("body"));
        assertEquals(0, node.getLastLogIndex());
        verifyNoInteractions(network);
    }

    @Test
    void onlyTheOwnerCanReleaseAndAnotherOwnerCanAcquireImmediately() throws Exception {
        setUpCluster(1);
        electLeader(node);
        postJson("/query", """
                {"key":"worker","value":"profile"}
                """).andExpect(status().isOk());
        String aliceLock = """
                {"key":"worker","owner_id":"alice","ttl":30}
                """;
        String bobLock = """
                {"key":"worker","owner_id":"bob","ttl":30}
                """;
        String aliceRelease = """
                {"key":"worker","owner_id":"alice"}
                """;
        postJson("/lock", aliceLock).andExpect(status().isOk())
                .andExpect(content().json("{\"leader_log_index\":3}", STRICT));

        postJson("/release", """
                {"key":"worker","owner_id":"bob"}
                """).andExpect(status().isPreconditionFailed())
                .andExpect(content().json("{\"error\":\"owner_retired\"}", STRICT));
        postJson("/lock", bobLock).andExpect(status().isPreconditionFailed())
                .andExpect(content().json("{\"error\":\"lease_held\"}", STRICT));

        postJson("/release", aliceRelease).andExpect(status().isOk())
                .andExpect(content().json("{\"leader_log_index\":6}", STRICT));
        var release = assertInstanceOf(ReleaseLease.class, node.getLogEntries().getLast().command());
        assertEquals(3, release.expectedVersion());
        assertEquals(6, node.getLastApplied());
        postJson("/lock", bobLock).andExpect(status().isOk())
                .andExpect(content().json("{\"leader_log_index\":7}", STRICT));
        postJson("/release", aliceRelease).andExpect(status().isPreconditionFailed())
                .andExpect(content().json("{\"error\":\"owner_retired\"}", STRICT));
        postJson("/lock", aliceLock).andExpect(status().isPreconditionFailed())
                .andExpect(content().json("{\"error\":\"owner_retired\"}", STRICT));
        read("worker").andExpect(status().isOk())
                .andExpect(content().json("{\"key\":\"worker\",\"value\":\"profile\"}", STRICT));
    }

    @Test
    void pendingRenewalPreventsReleaseOfTheOldLeaseVersion() throws Exception {
        electLeader(node);
        var replication = mock(ReplicationService.class);
        var machine = new KeyValueStateMachine();
        var application = new ApplyService(node, machine);
        var raft = new RaftService(node, replication, application);
        mvc = MockMvcBuilders.standaloneSetup(new ClientController(new ClientService(raft, machine)))
                .setControllerAdvice(new ClientApiExceptionHandler())
                .build();

        node.setCommitIndex(1);
        application.applyCommittedEntries();
        doAnswer(_ -> {
            node.setCommitIndex(node.getLastLogIndex());
            application.applyCommittedEntries();
            return null;
        }).when(replication).replicateLog();
        String lease = """
                {"key":"worker","owner_id":"alice","ttl":30}
                """;
        postJson("/lock", lease).andExpect(status().isOk());

        Semaphore submitted = new Semaphore(0);
        doAnswer(_ -> {
            submitted.release();
            return null;
        }).when(replication).replicateLog();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var renewal = executor.submit(() -> postJson("/lock", lease)
                    .andExpect(status().isOk())
                    .andExpect(content().json("{\"leader_log_index\":3}", STRICT)));
            assertTrue(submitted.tryAcquire(2, TimeUnit.SECONDS));
            var release = executor.submit(() -> postJson("/release", """
                    {"key":"worker","owner_id":"alice"}
                    """).andExpect(status().isPreconditionFailed())
                    .andExpect(content().json("{\"error\":\"lease_changed\"}", STRICT)));
            assertTrue(submitted.tryAcquire(2, TimeUnit.SECONDS));

            var command = assertInstanceOf(ReleaseLease.class, node.getLogEntries().getLast().command());
            assertEquals(2, command.expectedVersion());
            node.setCommitIndex(4);
            application.applyCommittedEntries();

            renewal.get(2, TimeUnit.SECONDS);
            release.get(2, TimeUnit.SECONDS);
            assertEquals(3, machine.leaseVersion("worker"));
        }
    }

    @Test
    void releaseRedirectsToAKnownLeaderAndWaitsForNoOpOnANewLeader() throws Exception {
        String request = """
                {"key":"worker","owner_id":"alice"}
                """;
        postJson("/release", request).andExpect(status().isServiceUnavailable())
                .andExpect(content().json("{\"error\":\"leader_unknown\"}", STRICT));
        postJson("/raft/append_entries", """
                {"term":2,"leaderId":2,"prevLogIndex":0,"prevLogTerm":0,"entries":[],"leaderCommit":0}
                """).andExpect(jsonPath("$.success").value(true));
        postJson("/release", request).andExpect(status().isTemporaryRedirect())
                .andExpect(header().string(HttpHeaders.LOCATION, "http://localhost:8082/release"));

        electLeader(node);
        postJson("/release", request).andExpect(status().isServiceUnavailable())
                .andExpect(content().json("{\"error\":\"leader_not_ready\"}", STRICT));
        assertEquals(1, node.getLastLogIndex());
        verifyNoInteractions(network);
    }

    @ParameterizedTest
    @ValueSource(strings = {"{}", "{\"key\":\"\",\"owner_id\":\"a\"}", "{\"key\":\"k\"}",
            "{\"key\":\"k\",\"owner_id\":\"\"}", "{\"key\":\"k\",\"owner_id\":1}"})
    void invalidReleaseRequestReturns422(String body) throws Exception {
        postJson("/release", body).andExpect(status().is(422))
                .andExpect(jsonPath("$.detail[0].loc[0]").value("body"));
        assertEquals(0, node.getLastLogIndex());
        verifyNoInteractions(network);
    }

    @ParameterizedTest
    @NullAndEmptySource
    void readRequiresANonEmptyKey(String key) throws Exception {
        var request = get("/query");
        if (key != null) {
            request.param("key", key);
        }
        mvc.perform(request).andExpect(status().is(422))
                .andExpect(jsonPath("$.detail[0].loc[0]").value("query"))
                .andExpect(jsonPath("$.detail[0].loc[1]").value("key"))
                .andExpect(jsonPath("$.detail[0].msg").isString())
                .andExpect(jsonPath("$.detail[0].type").isString());
    }

    @Test
    void logIsAnEmptyArrayWhenThereAreNoUserCommands() throws Exception {
        mvc.perform(get("/log")).andExpect(status().isOk()).andExpect(content().json("[]", STRICT));

        postJson("/raft/append_entries", """
                {"term":2,"leaderId":2,"prevLogIndex":0,"prevLogTerm":0,"leaderCommit":1,
                 "entries":[{"index":1,"term":2,"command":{"type":"noop"}}]}
                """).andExpect(jsonPath("$.success").value(true));

        mvc.perform(get("/log")).andExpect(status().isOk()).andExpect(content().json("[]", STRICT));
    }

    @Test
    void followerLogIncludesEveryPutInIndexOrderThroughTheUncommittedTail() throws Exception {
        postJson("/raft/append_entries", """
                {"term":2,"leaderId":2,"prevLogIndex":0,"prevLogTerm":0,"leaderCommit":2,
                 "entries":[
                   {"index":1,"term":1,"command":{"type":"put","key":"profile","value":"NoOp"}},
                   {"index":2,"term":2,"command":{"type":"noop"}},
                   {"index":3,"term":2,"command":{"type":"put","key":"profile","value":{"flags":[true,null]}}},
                   {"index":4,"term":2,"command":{"type":"put","key":"city","value":null}}]}
                """).andExpect(jsonPath("$.success").value(true));

        mvc.perform(get("/log"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(content().json("""
                        [{"key":"profile","value":"NoOp"},
                         {"key":"profile","value":{"flags":[true,null]}},
                         {"key":"city","value":null}]
                        """, STRICT));
        verifyNoInteractions(network);
    }

    @Test
    void followerRedirectsBothQueryMethodsToTheLeader() throws Exception {
        postJson("/raft/append_entries", """
                {"term":2,"leaderId":2,"prevLogIndex":0,"prevLogTerm":0,"leaderCommit":1,
                 "entries":[{"index":1,"term":2,"command":{"type":"put","key":"city","value":"Омск"}}]}
                """).andExpect(jsonPath("$.success").value(true));
        assertEquals(NodeStatus.FOLLOWER, node.getStatus());
        assertEquals(1, node.getLastApplied());

        read("city").andExpect(status().isTemporaryRedirect())
                .andExpect(header().string(HttpHeaders.LOCATION, "http://localhost:8082/query?key=city"))
                .andExpect(content().string(""));
        read("a +&=/?#é").andExpect(status().isTemporaryRedirect())
                .andExpect(header().string(HttpHeaders.LOCATION,
                        "http://localhost:8082/query?key=a%20%2B%26%3D%2F%3F%23%C3%A9"));
        postJson("/query", """
                {"key":"city","value":"Томск"}
                """).andExpect(status().isTemporaryRedirect())
                .andExpect(header().string(HttpHeaders.LOCATION, "http://localhost:8082/query"))
                .andExpect(content().string(""));
        assertEquals(1, node.getLastLogIndex());
        verifyNoInteractions(network);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void bothQueryMethodsReportAnUnknownLeader(boolean candidate) throws Exception {
        if (candidate) {
            node.becomeCandidate();
        }
        String error = """
                {"error":"leader_unknown"}
                """;
        read("city").andExpect(status().isServiceUnavailable())
                .andExpect(header().doesNotExist(HttpHeaders.LOCATION))
                .andExpect(content().json(error, STRICT));
        postJson("/query", """
                {"key":"city","value":"Омск"}
                """).andExpect(status().isServiceUnavailable())
                .andExpect(header().doesNotExist(HttpHeaders.LOCATION))
                .andExpect(content().json(error, STRICT));
        assertTrue(node.getLogEntries().isEmpty());
        verifyNoInteractions(network);
    }

    @Test
    void singleQueryReportsEntryLostWhenLeadershipChangesBeforeApplication() throws Exception {
        electLeader(node);
        when(network.sendAppendEntries(any(), any())).thenAnswer(_ -> {
            node.becomeFollower(2);
            return CompletableFuture.completedFuture(new AppendEntriesResponse(false, 2));
        });

        postJson("/query", """
                {"key":"city","value":"Омск"}
                """).andExpect(status().isConflict()).andExpect(content().json("""
                        {"error":"entry_lost"}
                        """, STRICT));
        assertEquals(2, node.getLastLogIndex());
        assertEquals(0, node.getLastApplied());
    }

    @Test
    void singleQueryReportsApplyTimeoutWhenThereIsNoMajority() throws Exception {
        electLeader(node);
        node.getClusterProperties().setCommitTimeout(25);
        when(network.sendAppendEntries(any(), any())).thenAnswer(_ -> new CompletableFuture<>());

        postJson("/query", """
                {"key":"pending","value":null}
                """).andExpect(status().isServiceUnavailable()).andExpect(content().json("""
                        {"error":"apply_timeout"}
                        """, STRICT));
        assertEquals(2, node.getLastLogIndex());
        assertEquals(0, node.getLastApplied());
        read("pending").andExpect(status().isNotFound());
    }

    @ParameterizedTest
    @ValueSource(strings = {"{}", "{\"entries\":null}", "{\"entries\":[]}", "{", "{\"entries\":[\"text\"]}",
            "{\"entries\":[{\"key\":\"ok\",\"value\":1},null]}",
            "{\"entries\":[{\"key\":\"ok\",\"value\":1},{\"key\":\"missing\"}]}"})
    void invalidBatchReturns422BeforeAppendingAnyCommand(String body) throws Exception {
        electLeader(node);
        var before = List.copyOf(node.getLogEntries());
        postJson("/add_entries", body)
                .andExpect(status().is(422))
                .andExpect(jsonPath("$.detail[0].loc[0]").value("body"))
                .andExpect(jsonPath("$.detail[0].msg").isString())
                .andExpect(jsonPath("$.detail[0].type").isString());
        assertEquals(before, node.getLogEntries());
        verifyNoInteractions(network);
    }

    @ParameterizedTest
    @ValueSource(strings = {"[{\"key\":\"a\",\"value\":1}]", "{\"value\":1}", "{\"key\":null,\"value\":1}",
            "{\"key\":12,\"value\":1}", "{\"key\":\"missing\"}"})
    void singleQueryRequiresOneValidPair(String body) throws Exception {
        electLeader(node);
        var before = List.copyOf(node.getLogEntries());
        postJson("/query", body).andExpect(status().is(422));
        assertEquals(before, node.getLogEntries());
        verifyNoInteractions(network);
    }

    @Test
    void followerReturnsBare307ForBatchWrite() throws Exception {
        postJson("/add_entries", "{\"entries\":[{\"key\":\"a\",\"value\":1},{\"key\":\"b\",\"value\":2}]}")
                .andExpect(status().isTemporaryRedirect())
                .andExpect(header().doesNotExist(HttpHeaders.LOCATION))
                .andExpect(content().string(""));
        assertTrue(node.getLogEntries().isEmpty());
        verifyNoInteractions(network);
    }

    @Test
    void candidateRejectsBatch() throws Exception {
        node.becomeCandidate();
        postJson("/add_entries", "{\"entries\":[{\"key\":\"a\",\"value\":1}]}")
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.applied").value(false));
        assertTrue(node.getLogEntries().isEmpty());
        verifyNoInteractions(network);
    }

    @Test
    void batchTimesOutWithoutMajority() throws Exception {
        electLeader(node);
        node.getClusterProperties().setCommitTimeout(25);
        when(network.sendAppendEntries(any(), any())).thenAnswer(_ -> new CompletableFuture<>());
        postJson("/add_entries", "{\"entries\":[{\"key\":\"pending\",\"value\":null}]}")
                .andExpect(status().isGatewayTimeout())
                .andExpect(jsonPath("$.committed").value(false))
                .andExpect(jsonPath("$.applied").value(false))
                .andExpect(jsonPath("$.results").isEmpty());
        assertEquals(2, node.getLastLogIndex());
        assertEquals(0, node.getLastApplied());
        read("pending").andExpect(status().isNotFound());
    }
}
