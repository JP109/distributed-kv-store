package com.kvstore.raft;

import com.kvstore.config.ClusterConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class RaftNodeTest {

    private ClusterConfig config;

    @BeforeEach
    void setUp() {
        String json = """
                {
                  "replicationFactor": 3,
                  "virtualNodes": 150,
                  "nodes": [
                    {"id": "node1", "host": "localhost", "port": 9001},
                    {"id": "node2", "host": "localhost", "port": 9002},
                    {"id": "node3", "host": "localhost", "port": 9003}
                  ]
                }
                """;
        config = ClusterConfig.fromJson(json);
    }

    @Test
    void nodeStartsAsFollower() {
        RaftNode node = new RaftNode("node1", config);
        assertEquals(NodeState.FOLLOWER, node.getState());
        assertEquals(0, node.getCurrentTerm());
        assertNull(node.getVotedFor());
    }

    @Test
    void nodeGrantsVoteToFirstCandidate() {
        RaftNode node = new RaftNode("node1", config);

        RequestVoteRequest request = new RequestVoteRequest(1, "node2", -1, 0);
        RequestVoteResponse response = node.handleRequestVote(request);

        assertTrue(response.isVoteGranted());
        assertEquals(1, response.getTerm());
    }

    @Test
    void nodeRejectsVoteForOlderTerm() {
        RaftNode node = new RaftNode("node1", config);

        // First give it a higher term via AppendEntries
        AppendEntriesRequest ae = new AppendEntriesRequest(
                5, "node3", -1, 0, Collections.emptyList(), -1);
        node.handleAppendEntries(ae);

        RequestVoteRequest request = new RequestVoteRequest(3, "node2", -1, 0);
        RequestVoteResponse response = node.handleRequestVote(request);

        assertFalse(response.isVoteGranted());
        assertEquals(5, response.getTerm());
    }

    @Test
    void nodeRejectsDuplicateVoteInSameTerm() {
        RaftNode node = new RaftNode("node1", config);

        RequestVoteRequest request1 = new RequestVoteRequest(1, "node2", -1, 0);
        RequestVoteResponse response1 = node.handleRequestVote(request1);
        assertTrue(response1.isVoteGranted());

        RequestVoteRequest request2 = new RequestVoteRequest(1, "node3", -1, 0);
        RequestVoteResponse response2 = node.handleRequestVote(request2);
        assertFalse(response2.isVoteGranted());
    }

    @Test
    void nodeUpdatesTermOnHigherTermRequest() {
        RaftNode node = new RaftNode("node1", config);
        assertEquals(0, node.getCurrentTerm());

        RequestVoteRequest request = new RequestVoteRequest(5, "node2", -1, 0);
        node.handleRequestVote(request);

        assertEquals(5, node.getCurrentTerm());
    }

    @Test
    void appendEntriesRejectsOlderTerm() {
        RaftNode node = new RaftNode("node1", config);

        // Set a high term
        AppendEntriesRequest ae1 = new AppendEntriesRequest(
                5, "node2", -1, 0, Collections.emptyList(), -1);
        node.handleAppendEntries(ae1);

        // Send with older term
        AppendEntriesRequest ae2 = new AppendEntriesRequest(
                3, "node3", -1, 0, Collections.emptyList(), -1);
        AppendEntriesResponse response = node.handleAppendEntries(ae2);

        assertFalse(response.isSuccess());
        assertEquals(5, response.getTerm());
    }

    @Test
    void appendEntriesAppendsNewEntries() {
        RaftNode node = new RaftNode("node1", config);

        List<LogEntry> entries = new ArrayList<>();
        entries.add(new LogEntry(1, "PUT", "key1", "value1"));
        entries.add(new LogEntry(1, "PUT", "key2", "value2"));

        AppendEntriesRequest request = new AppendEntriesRequest(
                1, "node2", -1, 0, entries, -1);
        AppendEntriesResponse response = node.handleAppendEntries(request);

        assertTrue(response.isSuccess());
        assertEquals(2, node.getLogSize());
    }

    @Test
    void appendEntriesUpdatesCommitIndex() {
        RaftNode node = new RaftNode("node1", config);
        List<String> applied = new ArrayList<>();
        node.setStateMachineApplier(entry -> applied.add(entry.getKey()));

        List<LogEntry> entries = new ArrayList<>();
        entries.add(new LogEntry(1, "PUT", "key1", "value1"));
        entries.add(new LogEntry(1, "PUT", "key2", "value2"));

        AppendEntriesRequest request = new AppendEntriesRequest(
                1, "node2", -1, 0, entries, 1);
        node.handleAppendEntries(request);

        assertEquals(1, node.getCommitIndex());
        assertEquals(2, applied.size());
        assertEquals("key1", applied.get(0));
        assertEquals("key2", applied.get(1));
    }

    @Test
    void followerBecomesFollowerOnHeartbeat() {
        RaftNode node = new RaftNode("node1", config);

        AppendEntriesRequest heartbeat = new AppendEntriesRequest(
                1, "node2", -1, 0, Collections.emptyList(), -1);
        AppendEntriesResponse response = node.handleAppendEntries(heartbeat);

        assertTrue(response.isSuccess());
        assertEquals(NodeState.FOLLOWER, node.getState());
        assertEquals("node2", node.getCurrentLeaderId());
    }

    @Test
    void voteGrantedForCandidateWithUpToDateLog() {
        RaftNode node = new RaftNode("node1", config);

        // Give node1 some log entries
        List<LogEntry> entries = List.of(new LogEntry(1, "PUT", "k", "v"));
        node.handleAppendEntries(new AppendEntriesRequest(1, "node2", -1, 0, entries, -1));

        // Candidate with same log should get vote
        RequestVoteRequest request = new RequestVoteRequest(2, "node3", 0, 1);
        RequestVoteResponse response = node.handleRequestVote(request);
        assertTrue(response.isVoteGranted());
    }

    @Test
    void voteRejectedForCandidateWithStaleLog() {
        RaftNode node = new RaftNode("node1", config);

        // Give node1 entries at term 2
        List<LogEntry> entries = List.of(new LogEntry(2, "PUT", "k", "v"));
        node.handleAppendEntries(new AppendEntriesRequest(2, "node2", -1, 0, entries, -1));

        // Candidate with older log term should be rejected
        RequestVoteRequest request = new RequestVoteRequest(3, "node3", 0, 1);
        RequestVoteResponse response = node.handleRequestVote(request);
        assertFalse(response.isVoteGranted());
    }
}
