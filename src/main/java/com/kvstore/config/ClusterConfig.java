package com.kvstore.config;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

public class ClusterConfig {
    private final Map<String, NodeConfig> nodes = new LinkedHashMap<>();
    private int replicationFactor = 3;
    private int virtualNodes = 150;

    public static ClusterConfig fromFile(String path) throws IOException {
        String content = Files.readString(Path.of(path));
        return fromJson(content);
    }

    public static ClusterConfig fromJson(String json) {
        ClusterConfig config = new ClusterConfig();
        Gson gson = new Gson();
        JsonObject root = gson.fromJson(json, JsonObject.class);

        if (root.has("replicationFactor")) {
            config.replicationFactor = root.get("replicationFactor").getAsInt();
        }
        if (root.has("virtualNodes")) {
            config.virtualNodes = root.get("virtualNodes").getAsInt();
        }

        JsonArray nodesArray = root.getAsJsonArray("nodes");
        for (JsonElement elem : nodesArray) {
            JsonObject nodeObj = elem.getAsJsonObject();
            String id = nodeObj.get("id").getAsString();
            String host = nodeObj.get("host").getAsString();
            int port = nodeObj.get("port").getAsInt();
            config.nodes.put(id, new NodeConfig(id, host, port));
        }

        return config;
    }

    public NodeConfig getNode(String id) {
        return nodes.get(id);
    }

    public Collection<NodeConfig> getAllNodes() {
        return Collections.unmodifiableCollection(nodes.values());
    }

    public Set<String> getNodeIds() {
        return Collections.unmodifiableSet(nodes.keySet());
    }

    public int getReplicationFactor() { return replicationFactor; }
    public int getVirtualNodes() { return virtualNodes; }
    public int getClusterSize() { return nodes.size(); }
}
