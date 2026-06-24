package com.kvstore.integration;

import com.kvstore.cluster.ClusterNode;
import com.kvstore.config.ClusterConfig;
import org.junit.jupiter.api.*;

import java.io.*;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ClusterIntegrationTest {

    private static ClusterNode node1;
    private static ClusterNode node2;
    private static ClusterNode node3;
    private static final int PORT1 = 9101;
    private static final int PORT2 = 9102;
    private static final int PORT3 = 9103;

    @BeforeAll
    static void startCluster() throws Exception {
        String json = String.format("""
                {
                  "replicationFactor": 3,
                  "virtualNodes": 150,
                  "nodes": [
                    {"id": "node1", "host": "localhost", "port": %d},
                    {"id": "node2", "host": "localhost", "port": %d},
                    {"id": "node3", "host": "localhost", "port": %d}
                  ]
                }
                """, PORT1, PORT2, PORT3);

        ClusterConfig config = ClusterConfig.fromJson(json);

        node1 = new ClusterNode("node1", config);
        node2 = new ClusterNode("node2", config);
        node3 = new ClusterNode("node3", config);

        node1.start();
        node2.start();
        node3.start();

        // Wait for leader election
        Thread.sleep(5000);
    }

    @AfterAll
    static void stopCluster() {
        if (node1 != null) node1.stop();
        if (node2 != null) node2.stop();
        if (node3 != null) node3.stop();
    }

    @Test
    @Order(1)
    void leaderIsElected() {
        ClusterNode leader = findLeader();
        assertNotNull(leader, "A leader should be elected within 5 seconds");
    }

    @Test
    @Order(2)
    void putAndGetKey() throws Exception {
        ClusterNode leader = findLeader();
        assertNotNull(leader, "Need a leader to write");

        int leaderPort = getPort(leader);

        String putResp = httpPut(leaderPort, "hello", "world");
        assertTrue(putResp.contains("\"status\":\"ok\""), "PUT should succeed: " + putResp);

        // Read from leader
        String getResp = httpGet(leaderPort, "hello");
        assertTrue(getResp.contains("\"value\":\"world\""), "GET should return value: " + getResp);
    }

    @Test
    @Order(3)
    void writeAndReadMultipleKeys() throws Exception {
        ClusterNode leader = findLeader();
        assertNotNull(leader);

        int leaderPort = getPort(leader);

        for (int i = 0; i < 100; i++) {
            String resp = httpPut(leaderPort, "key" + i, "value" + i);
            assertTrue(resp.contains("\"status\":\"ok\""), "PUT key" + i + " should succeed");
        }

        // Wait for replication
        Thread.sleep(2000);

        // Read all keys from leader
        for (int i = 0; i < 100; i++) {
            String resp = httpGet(leaderPort, "key" + i);
            assertTrue(resp.contains("\"value\":\"value" + i + "\""),
                    "GET key" + i + " should return value" + i + " got: " + resp);
        }
    }

    @Test
    @Order(4)
    void deleteKey() throws Exception {
        ClusterNode leader = findLeader();
        assertNotNull(leader);

        int leaderPort = getPort(leader);

        httpPut(leaderPort, "deleteme", "tempvalue");
        Thread.sleep(500);

        String delResp = httpDelete(leaderPort, "deleteme");
        assertTrue(delResp.contains("\"status\":\"deleted\""), "DELETE should succeed");

        Thread.sleep(500);

        String getResp = httpGet(leaderPort, "deleteme");
        assertTrue(getResp.contains("\"error\""), "GET deleted key should return error");
    }

    @Test
    @Order(5)
    void statusEndpoint() throws Exception {
        String resp = httpGetRaw("http://localhost:" + PORT1 + "/raft/status");
        assertTrue(resp.contains("\"nodeId\":\"node1\""));
        assertTrue(resp.contains("\"state\""));
        assertTrue(resp.contains("\"term\""));
    }

    @Test
    @Order(6)
    void replicasReceiveData() throws Exception {
        ClusterNode leader = findLeader();
        assertNotNull(leader);

        int leaderPort = getPort(leader);
        httpPut(leaderPort, "replicated-key", "replicated-value");

        // Wait for replication to followers
        Thread.sleep(2000);

        // All nodes should have the data in their state machine
        for (ClusterNode node : new ClusterNode[]{node1, node2, node3}) {
            String value = node.getKvStore().get("replicated-key");
            assertEquals("replicated-value", value,
                    "Node " + node.getNodeId() + " should have replicated data");
        }
    }

    private ClusterNode findLeader() {
        for (ClusterNode node : new ClusterNode[]{node1, node2, node3}) {
            if (node.getRaftNode().isLeader()) {
                return node;
            }
        }
        return null;
    }

    private int getPort(ClusterNode node) {
        return switch (node.getNodeId()) {
            case "node1" -> PORT1;
            case "node2" -> PORT2;
            case "node3" -> PORT3;
            default -> throw new IllegalStateException("Unknown node: " + node.getNodeId());
        };
    }

    private String httpPut(int port, String key, String value) throws IOException {
        URL url = URI.create("http://localhost:" + port + "/kv/" + key).toURL();
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod("PUT");
        conn.setRequestProperty("Content-Type", "application/json");
        conn.setDoOutput(true);
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(5000);

        String body = "{\"value\":\"" + value + "\"}";
        try (OutputStream os = conn.getOutputStream()) {
            os.write(body.getBytes(StandardCharsets.UTF_8));
        }

        return readResponse(conn);
    }

    private String httpGet(int port, String key) throws IOException {
        return httpGetRaw("http://localhost:" + port + "/kv/" + key);
    }

    private String httpDelete(int port, String key) throws IOException {
        URL url = URI.create("http://localhost:" + port + "/kv/" + key).toURL();
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod("DELETE");
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(5000);
        return readResponse(conn);
    }

    private String httpGetRaw(String urlStr) throws IOException {
        URL url = URI.create(urlStr).toURL();
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod("GET");
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(5000);
        return readResponse(conn);
    }

    private String readResponse(HttpURLConnection conn) throws IOException {
        int code = conn.getResponseCode();
        InputStream is = code >= 400 ? conn.getErrorStream() : conn.getInputStream();
        if (is == null) return "";
        try (BufferedReader br = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
            StringBuilder sb = new StringBuilder();
            String line;
            while ((line = br.readLine()) != null) {
                sb.append(line);
            }
            return sb.toString();
        }
    }
}
