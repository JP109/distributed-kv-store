package com.kvstore.api;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.kvstore.cluster.ClusterNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;

import java.io.IOException;
import java.util.logging.Level;
import java.util.logging.Logger;

public class KVHandler implements HttpHandler {
    private static final Logger logger = Logger.getLogger(KVHandler.class.getName());
    private final ClusterNode clusterNode;
    private final Gson gson = new Gson();

    public KVHandler(ClusterNode clusterNode) {
        this.clusterNode = clusterNode;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try {
            String path = exchange.getRequestURI().getPath();
            String key = path.substring("/kv/".length());

            if (key.isEmpty()) {
                HttpServer.sendResponse(exchange, 400, "{\"error\":\"key is required\"}");
                return;
            }

            switch (exchange.getRequestMethod()) {
                case "GET" -> handleGet(exchange, key);
                case "PUT" -> handlePut(exchange, key);
                case "DELETE" -> handleDelete(exchange, key);
                default -> HttpServer.sendResponse(exchange, 405, "{\"error\":\"method not allowed\"}");
            }
        } catch (Exception e) {
            logger.log(Level.WARNING, "Error handling KV request", e);
            HttpServer.sendResponse(exchange, 500, "{\"error\":\"internal server error\"}");
        }
    }

    private void handleGet(HttpExchange exchange, String key) throws IOException {
        String value = clusterNode.get(key);
        if (value != null) {
            JsonObject resp = new JsonObject();
            resp.addProperty("key", key);
            resp.addProperty("value", value);
            HttpServer.sendResponse(exchange, 200, gson.toJson(resp));
        } else {
            HttpServer.sendResponse(exchange, 404, "{\"error\":\"key not found\"}");
        }
    }

    private void handlePut(HttpExchange exchange, String key) throws IOException {
        String body = HttpServer.readRequestBody(exchange);
        JsonObject json = gson.fromJson(body, JsonObject.class);
        String value = json.has("value") ? json.get("value").getAsString() : "";

        boolean success = clusterNode.put(key, value);
        if (success) {
            JsonObject resp = new JsonObject();
            resp.addProperty("key", key);
            resp.addProperty("value", value);
            resp.addProperty("status", "ok");
            HttpServer.sendResponse(exchange, 200, gson.toJson(resp));
        } else {
            HttpServer.sendResponse(exchange, 503,
                    "{\"error\":\"not leader or replication failed\",\"leader\":\"" +
                            clusterNode.getLeaderId() + "\"}");
        }
    }

    private void handleDelete(HttpExchange exchange, String key) throws IOException {
        boolean success = clusterNode.delete(key);
        if (success) {
            HttpServer.sendResponse(exchange, 200, "{\"status\":\"deleted\"}");
        } else {
            HttpServer.sendResponse(exchange, 503,
                    "{\"error\":\"not leader or replication failed\",\"leader\":\"" +
                            clusterNode.getLeaderId() + "\"}");
        }
    }
}
