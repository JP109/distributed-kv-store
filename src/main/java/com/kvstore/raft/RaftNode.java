package com.kvstore.raft;

import com.kvstore.config.ClusterConfig;
import com.kvstore.config.NodeConfig;

import java.io.*;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

public class RaftNode {
    private static final Logger logger = Logger.getLogger(RaftNode.class.getName());

    private static final int MIN_ELECTION_TIMEOUT_MS = 1500;
    private static final int MAX_ELECTION_TIMEOUT_MS = 3000;
    private static final int HEARTBEAT_INTERVAL_MS = 500;

    private final String nodeId;
    private final ClusterConfig clusterConfig;

    private volatile NodeState state = NodeState.FOLLOWER;
    private volatile int currentTerm = 0;
    private volatile String votedFor = null;
    private final List<LogEntry> log = new CopyOnWriteArrayList<>();
    private volatile int commitIndex = -1;
    private volatile int lastApplied = -1;

    private final Map<String, Integer> nextIndex = new ConcurrentHashMap<>();
    private final Map<String, Integer> matchIndex = new ConcurrentHashMap<>();

    private volatile String currentLeaderId = null;

    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(4);
    private ScheduledFuture<?> electionTimer;
    private ScheduledFuture<?> heartbeatTimer;
    private final Random random = new Random();
    private final AtomicBoolean running = new AtomicBoolean(false);

    private Consumer<LogEntry> stateMachineApplier;
    private final Object lock = new Object();

    public RaftNode(String nodeId, ClusterConfig clusterConfig) {
        this.nodeId = nodeId;
        this.clusterConfig = clusterConfig;
    }

    public void setStateMachineApplier(Consumer<LogEntry> applier) {
        this.stateMachineApplier = applier;
    }

    public void start() {
        if (running.compareAndSet(false, true)) {
            logger.info("Node " + nodeId + " starting as FOLLOWER");
            state = NodeState.FOLLOWER;
            resetElectionTimer();
        }
    }

    public void stop() {
        if (running.compareAndSet(true, false)) {
            if (electionTimer != null) electionTimer.cancel(true);
            if (heartbeatTimer != null) heartbeatTimer.cancel(true);
            scheduler.shutdownNow();
            logger.info("Node " + nodeId + " stopped");
        }
    }

    private void resetElectionTimer() {
        if (electionTimer != null) {
            electionTimer.cancel(false);
        }
        int timeout = MIN_ELECTION_TIMEOUT_MS + random.nextInt(MAX_ELECTION_TIMEOUT_MS - MIN_ELECTION_TIMEOUT_MS);
        electionTimer = scheduler.schedule(this::startElection, timeout, TimeUnit.MILLISECONDS);
    }

    private void startElection() {
        if (!running.get()) return;

        synchronized (lock) {
            currentTerm++;
            state = NodeState.CANDIDATE;
            votedFor = nodeId;
            currentLeaderId = null;
        }

        logger.info("Node " + nodeId + " starting election for term " + currentTerm);

        int lastLogIndex = log.size() - 1;
        int lastLogTerm = lastLogIndex >= 0 ? log.get(lastLogIndex).getTerm() : 0;

        RequestVoteRequest request = new RequestVoteRequest(currentTerm, nodeId, lastLogIndex, lastLogTerm);

        List<String> peerIds = getPeerIds();
        int votesNeeded = (peerIds.size() + 1) / 2 + 1;
        int[] votesReceived = {1}; // self-vote

        for (String peerId : peerIds) {
            scheduler.submit(() -> {
                RequestVoteResponse response = sendRequestVote(peerId, request);
                if (response == null) return;

                synchronized (lock) {
                    if (response.getTerm() > currentTerm) {
                        stepDown(response.getTerm());
                        return;
                    }

                    if (state == NodeState.CANDIDATE && response.isVoteGranted()) {
                        votesReceived[0]++;
                        logger.info("Node " + nodeId + " received vote from " + peerId +
                                " (" + votesReceived[0] + "/" + votesNeeded + ")");
                        if (votesReceived[0] >= votesNeeded) {
                            becomeLeader();
                        }
                    }
                }
            });
        }

        resetElectionTimer();
    }

    private void becomeLeader() {
        if (state != NodeState.CANDIDATE) return;

        state = NodeState.LEADER;
        currentLeaderId = nodeId;
        logger.info("Node " + nodeId + " became LEADER for term " + currentTerm);

        for (String peerId : getPeerIds()) {
            nextIndex.put(peerId, log.size());
            matchIndex.put(peerId, -1);
        }

        if (electionTimer != null) {
            electionTimer.cancel(false);
        }

        sendHeartbeats();
        heartbeatTimer = scheduler.scheduleAtFixedRate(
                this::sendHeartbeats, HEARTBEAT_INTERVAL_MS, HEARTBEAT_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    private void stepDown(int newTerm) {
        currentTerm = newTerm;
        state = NodeState.FOLLOWER;
        votedFor = null;
        if (heartbeatTimer != null) {
            heartbeatTimer.cancel(false);
            heartbeatTimer = null;
        }
        resetElectionTimer();
    }

    private void sendHeartbeats() {
        if (!running.get() || state != NodeState.LEADER) return;

        for (String peerId : getPeerIds()) {
            scheduler.submit(() -> replicateLog(peerId));
        }
    }

    private void replicateLog(String peerId) {
        if (state != NodeState.LEADER) return;

        int ni = nextIndex.getOrDefault(peerId, log.size());
        int prevLogIndex = ni - 1;
        int prevLogTerm = prevLogIndex >= 0 && prevLogIndex < log.size()
                ? log.get(prevLogIndex).getTerm() : 0;

        List<LogEntry> entries = ni < log.size()
                ? new ArrayList<>(log.subList(ni, log.size()))
                : Collections.emptyList();

        AppendEntriesRequest request = new AppendEntriesRequest(
                currentTerm, nodeId, prevLogIndex, prevLogTerm, entries, commitIndex);

        AppendEntriesResponse response = sendAppendEntries(peerId, request);
        if (response == null) return;

        synchronized (lock) {
            if (response.getTerm() > currentTerm) {
                stepDown(response.getTerm());
                return;
            }

            if (state != NodeState.LEADER) return;

            if (response.isSuccess()) {
                if (!entries.isEmpty()) {
                    nextIndex.put(peerId, ni + entries.size());
                    matchIndex.put(peerId, ni + entries.size() - 1);
                    advanceCommitIndex();
                }
            } else {
                nextIndex.put(peerId, Math.max(0, ni - 1));
            }
        }
    }

    private void advanceCommitIndex() {
        List<String> peerIds = getPeerIds();
        for (int n = log.size() - 1; n > commitIndex; n--) {
            if (log.get(n).getTerm() != currentTerm) continue;

            int replicationCount = 1; // leader
            for (String peerId : peerIds) {
                if (matchIndex.getOrDefault(peerId, -1) >= n) {
                    replicationCount++;
                }
            }

            if (replicationCount > (peerIds.size() + 1) / 2) {
                commitIndex = n;
                applyCommitted();
                break;
            }
        }
    }

    private void applyCommitted() {
        while (lastApplied < commitIndex) {
            lastApplied++;
            LogEntry entry = log.get(lastApplied);
            if (stateMachineApplier != null) {
                stateMachineApplier.accept(entry);
            }
            logger.fine("Node " + nodeId + " applied entry at index " + lastApplied);
        }
    }

    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        synchronized (lock) {
            if (request.getTerm() > currentTerm) {
                stepDown(request.getTerm());
            }

            if (request.getTerm() < currentTerm) {
                return new RequestVoteResponse(currentTerm, false);
            }

            int lastLogIndex = log.size() - 1;
            int lastLogTerm = lastLogIndex >= 0 ? log.get(lastLogIndex).getTerm() : 0;

            boolean logIsUpToDate = request.getLastLogTerm() > lastLogTerm ||
                    (request.getLastLogTerm() == lastLogTerm && request.getLastLogIndex() >= lastLogIndex);

            if ((votedFor == null || votedFor.equals(request.getCandidateId())) && logIsUpToDate) {
                votedFor = request.getCandidateId();
                resetElectionTimer();
                return new RequestVoteResponse(currentTerm, true);
            }

            return new RequestVoteResponse(currentTerm, false);
        }
    }

    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        synchronized (lock) {
            if (request.getTerm() > currentTerm) {
                stepDown(request.getTerm());
            }

            if (request.getTerm() < currentTerm) {
                return new AppendEntriesResponse(currentTerm, false, -1);
            }

            state = NodeState.FOLLOWER;
            currentLeaderId = request.getLeaderId();
            resetElectionTimer();

            if (request.getPrevLogIndex() >= 0) {
                if (request.getPrevLogIndex() >= log.size()) {
                    return new AppendEntriesResponse(currentTerm, false, log.size() - 1);
                }
                if (log.get(request.getPrevLogIndex()).getTerm() != request.getPrevLogTerm()) {
                    while (log.size() > request.getPrevLogIndex()) {
                        log.remove(log.size() - 1);
                    }
                    return new AppendEntriesResponse(currentTerm, false, log.size() - 1);
                }
            }

            if (request.getEntries() != null && !request.getEntries().isEmpty()) {
                int insertIndex = request.getPrevLogIndex() + 1;
                for (int i = 0; i < request.getEntries().size(); i++) {
                    int logIndex = insertIndex + i;
                    if (logIndex < log.size()) {
                        if (log.get(logIndex).getTerm() != request.getEntries().get(i).getTerm()) {
                            while (log.size() > logIndex) {
                                log.remove(log.size() - 1);
                            }
                            log.add(request.getEntries().get(i));
                        }
                    } else {
                        log.add(request.getEntries().get(i));
                    }
                }
            }

            if (request.getLeaderCommit() > commitIndex) {
                commitIndex = Math.min(request.getLeaderCommit(), log.size() - 1);
                applyCommitted();
            }

            return new AppendEntriesResponse(currentTerm, true, log.size() - 1);
        }
    }

    public CompletableFuture<Boolean> propose(LogEntry entry) {
        if (state != NodeState.LEADER) {
            return CompletableFuture.completedFuture(false);
        }

        synchronized (lock) {
            log.add(entry);
            int entryIndex = log.size() - 1;
            logger.info("Leader " + nodeId + " appended entry at index " + entryIndex);
        }

        sendHeartbeats();

        return CompletableFuture.supplyAsync(() -> {
            long deadline = System.currentTimeMillis() + 5000;
            while (System.currentTimeMillis() < deadline) {
                if (commitIndex >= log.size() - 1) {
                    return true;
                }
                try {
                    Thread.sleep(50);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            return false;
        }, scheduler);
    }

    private RequestVoteResponse sendRequestVote(String peerId, RequestVoteRequest request) {
        NodeConfig peer = clusterConfig.getNode(peerId);
        if (peer == null) return null;

        try {
            String url = "http://" + peer.getHost() + ":" + peer.getPort() + "/raft/request-vote";
            String json = String.format(
                    "{\"term\":%d,\"candidateId\":\"%s\",\"lastLogIndex\":%d,\"lastLogTerm\":%d}",
                    request.getTerm(), request.getCandidateId(),
                    request.getLastLogIndex(), request.getLastLogTerm());

            String responseBody = httpPost(url, json);
            if (responseBody == null) return null;

            return parseRequestVoteResponse(responseBody);
        } catch (Exception e) {
            logger.log(Level.FINE, "Failed to send RequestVote to " + peerId, e);
            return null;
        }
    }

    private AppendEntriesResponse sendAppendEntries(String peerId, AppendEntriesRequest request) {
        NodeConfig peer = clusterConfig.getNode(peerId);
        if (peer == null) return null;

        try {
            String url = "http://" + peer.getHost() + ":" + peer.getPort() + "/raft/append-entries";
            StringBuilder entriesJson = new StringBuilder("[");
            for (int i = 0; i < request.getEntries().size(); i++) {
                if (i > 0) entriesJson.append(",");
                LogEntry e = request.getEntries().get(i);
                entriesJson.append(String.format(
                        "{\"term\":%d,\"command\":\"%s\",\"key\":\"%s\",\"value\":\"%s\"}",
                        e.getTerm(), e.getCommand(), e.getKey(),
                        e.getValue() != null ? e.getValue() : ""));
            }
            entriesJson.append("]");

            String json = String.format(
                    "{\"term\":%d,\"leaderId\":\"%s\",\"prevLogIndex\":%d,\"prevLogTerm\":%d,\"entries\":%s,\"leaderCommit\":%d}",
                    request.getTerm(), request.getLeaderId(),
                    request.getPrevLogIndex(), request.getPrevLogTerm(),
                    entriesJson, request.getLeaderCommit());

            String responseBody = httpPost(url, json);
            if (responseBody == null) return null;

            return parseAppendEntriesResponse(responseBody);
        } catch (Exception e) {
            logger.log(Level.FINE, "Failed to send AppendEntries to " + peerId, e);
            return null;
        }
    }

    private String httpPost(String urlStr, String json) {
        try {
            URL url = URI.create(urlStr).toURL();
            HttpURLConnection conn = (HttpURLConnection) url.openConnection();
            conn.setRequestMethod("POST");
            conn.setRequestProperty("Content-Type", "application/json");
            conn.setConnectTimeout(1000);
            conn.setReadTimeout(1000);
            conn.setDoOutput(true);

            try (OutputStream os = conn.getOutputStream()) {
                os.write(json.getBytes(StandardCharsets.UTF_8));
            }

            int code = conn.getResponseCode();
            if (code == 200) {
                try (BufferedReader br = new BufferedReader(
                        new InputStreamReader(conn.getInputStream(), StandardCharsets.UTF_8))) {
                    StringBuilder sb = new StringBuilder();
                    String line;
                    while ((line = br.readLine()) != null) {
                        sb.append(line);
                    }
                    return sb.toString();
                }
            }
        } catch (Exception e) {
            logger.log(Level.FINE, "HTTP POST failed: " + urlStr, e);
        }
        return null;
    }

    private RequestVoteResponse parseRequestVoteResponse(String json) {
        int term = extractInt(json, "term");
        boolean granted = extractBoolean(json, "voteGranted");
        return new RequestVoteResponse(term, granted);
    }

    private AppendEntriesResponse parseAppendEntriesResponse(String json) {
        int term = extractInt(json, "term");
        boolean success = extractBoolean(json, "success");
        int mi = extractInt(json, "matchIndex");
        return new AppendEntriesResponse(term, success, mi);
    }

    private int extractInt(String json, String key) {
        String search = "\"" + key + "\":";
        int idx = json.indexOf(search);
        if (idx < 0) return 0;
        int start = idx + search.length();
        int end = start;
        while (end < json.length() && (Character.isDigit(json.charAt(end)) || json.charAt(end) == '-')) {
            end++;
        }
        return Integer.parseInt(json.substring(start, end));
    }

    private boolean extractBoolean(String json, String key) {
        String search = "\"" + key + "\":";
        int idx = json.indexOf(search);
        if (idx < 0) return false;
        return json.substring(idx + search.length()).trim().startsWith("true");
    }

    private List<String> getPeerIds() {
        List<String> peers = new ArrayList<>();
        for (String id : clusterConfig.getNodeIds()) {
            if (!id.equals(nodeId)) {
                peers.add(id);
            }
        }
        return peers;
    }

    public String getNodeId() { return nodeId; }
    public NodeState getState() { return state; }
    public int getCurrentTerm() { return currentTerm; }
    public String getVotedFor() { return votedFor; }
    public String getCurrentLeaderId() { return currentLeaderId; }
    public int getCommitIndex() { return commitIndex; }
    public int getLogSize() { return log.size(); }
    public List<LogEntry> getLog() { return Collections.unmodifiableList(log); }
    public boolean isLeader() { return state == NodeState.LEADER; }
}
