package com.kvstore.cluster;

import com.kvstore.api.HttpServer;
import com.kvstore.api.KVHandler;
import com.kvstore.api.RaftHandler;
import com.kvstore.config.ClusterConfig;
import com.kvstore.hash.ConsistentHash;
import com.kvstore.raft.LogEntry;
import com.kvstore.raft.RaftNode;
import com.kvstore.store.KVStore;

import java.io.IOException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.logging.Logger;

public class ClusterNode {
    private static final Logger logger = Logger.getLogger(ClusterNode.class.getName());

    private final String nodeId;
    private final ClusterConfig config;
    private final RaftNode raftNode;
    private final KVStore kvStore;
    private final ConsistentHash consistentHash;
    private final HttpServer httpServer;

    public ClusterNode(String nodeId, ClusterConfig config) throws IOException {
        this.nodeId = nodeId;
        this.config = config;
        this.kvStore = new KVStore();
        this.raftNode = new RaftNode(nodeId, config);
        this.consistentHash = new ConsistentHash(config.getVirtualNodes());

        for (String id : config.getNodeIds()) {
            consistentHash.addNode(id);
        }

        raftNode.setStateMachineApplier(this::applyEntry);

        int port = config.getNode(nodeId).getPort();
        this.httpServer = new HttpServer(port);
        httpServer.addHandler("/kv/", new KVHandler(this));
        httpServer.addHandler("/raft/", new RaftHandler(raftNode));
    }

    private void applyEntry(LogEntry entry) {
        switch (entry.getCommand()) {
            case "PUT" -> kvStore.put(entry.getKey(), entry.getValue());
            case "DELETE" -> kvStore.delete(entry.getKey());
        }
        logger.fine("Applied " + entry.getCommand() + " " + entry.getKey());
    }

    public void start() {
        httpServer.start();
        raftNode.start();
        logger.info("Cluster node " + nodeId + " started");
    }

    public void stop() {
        raftNode.stop();
        httpServer.stop();
        logger.info("Cluster node " + nodeId + " stopped");
    }

    public boolean put(String key, String value) {
        if (!raftNode.isLeader()) {
            return false;
        }
        LogEntry entry = new LogEntry(raftNode.getCurrentTerm(), "PUT", key, value);
        try {
            return raftNode.propose(entry).get(5, TimeUnit.SECONDS);
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            logger.warning("Failed to replicate PUT for key: " + key);
            return false;
        }
    }

    public String get(String key) {
        return kvStore.get(key);
    }

    public boolean delete(String key) {
        if (!raftNode.isLeader()) {
            return false;
        }
        LogEntry entry = new LogEntry(raftNode.getCurrentTerm(), "DELETE", key, null);
        try {
            return raftNode.propose(entry).get(5, TimeUnit.SECONDS);
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            logger.warning("Failed to replicate DELETE for key: " + key);
            return false;
        }
    }

    public String getLeaderId() {
        return raftNode.getCurrentLeaderId();
    }

    public RaftNode getRaftNode() { return raftNode; }
    public KVStore getKvStore() { return kvStore; }
    public ConsistentHash getConsistentHash() { return consistentHash; }
    public String getNodeId() { return nodeId; }
}
