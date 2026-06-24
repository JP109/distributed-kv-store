package com.kvstore.hash;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

public class ConsistentHash {
    private final int virtualNodeCount;
    private final TreeMap<Long, String> ring = new TreeMap<>();
    private final Set<String> physicalNodes = new HashSet<>();

    public ConsistentHash(int virtualNodeCount) {
        this.virtualNodeCount = virtualNodeCount;
    }

    public void addNode(String nodeId) {
        physicalNodes.add(nodeId);
        for (int i = 0; i < virtualNodeCount; i++) {
            long hash = hash(nodeId + "-vnode-" + i);
            ring.put(hash, nodeId);
        }
    }

    public void removeNode(String nodeId) {
        physicalNodes.remove(nodeId);
        ring.entrySet().removeIf(entry -> entry.getValue().equals(nodeId));
    }

    public String getNode(String key) {
        if (ring.isEmpty()) return null;

        long hash = hash(key);
        Map.Entry<Long, String> entry = ring.ceilingEntry(hash);
        if (entry == null) {
            entry = ring.firstEntry();
        }
        return entry.getValue();
    }

    public List<String> getReplicaNodes(String key, int replicationFactor) {
        if (ring.isEmpty()) return Collections.emptyList();

        List<String> replicas = new ArrayList<>();
        long hash = hash(key);

        Map.Entry<Long, String> entry = ring.ceilingEntry(hash);
        if (entry == null) {
            entry = ring.firstEntry();
        }

        Iterator<Map.Entry<Long, String>> it = ring.tailMap(entry.getKey()).entrySet().iterator();
        while (replicas.size() < Math.min(replicationFactor, physicalNodes.size())) {
            if (!it.hasNext()) {
                it = ring.entrySet().iterator();
            }
            String nodeId = it.next().getValue();
            if (!replicas.contains(nodeId)) {
                replicas.add(nodeId);
            }
        }

        return replicas;
    }

    public Set<String> getPhysicalNodes() {
        return Collections.unmodifiableSet(physicalNodes);
    }

    public int getRingSize() {
        return ring.size();
    }

    private long hash(String key) {
        try {
            MessageDigest md = MessageDigest.getInstance("MD5");
            byte[] digest = md.digest(key.getBytes(StandardCharsets.UTF_8));
            return ((long) (digest[0] & 0xFF) << 24)
                    | ((long) (digest[1] & 0xFF) << 16)
                    | ((long) (digest[2] & 0xFF) << 8)
                    | (digest[3] & 0xFF);
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException(e);
        }
    }
}
