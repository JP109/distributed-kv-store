package com.kvstore.config;

public class NodeConfig {
    private final String id;
    private final String host;
    private final int port;

    public NodeConfig(String id, String host, int port) {
        this.id = id;
        this.host = host;
        this.port = port;
    }

    public String getId() { return id; }
    public String getHost() { return host; }
    public int getPort() { return port; }

    @Override
    public String toString() {
        return String.format("NodeConfig{id=%s, host=%s, port=%d}", id, host, port);
    }
}
