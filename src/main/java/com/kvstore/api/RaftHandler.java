package com.kvstore.api;

import com.google.gson.*;
import com.kvstore.raft.*;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Level;
import java.util.logging.Logger;

public class RaftHandler implements HttpHandler {
    private static final Logger logger = Logger.getLogger(RaftHandler.class.getName());
    private final RaftNode raftNode;
    private final Gson gson = new Gson();

    public RaftHandler(RaftNode raftNode) {
        this.raftNode = raftNode;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try {
            String path = exchange.getRequestURI().getPath();

            if (path.endsWith("/request-vote")) {
                handleRequestVote(exchange);
            } else if (path.endsWith("/append-entries")) {
                handleAppendEntries(exchange);
            } else if (path.endsWith("/status")) {
                handleStatus(exchange);
            } else {
                HttpServer.sendResponse(exchange, 404, "{\"error\":\"not found\"}");
            }
        } catch (Exception e) {
            logger.log(Level.WARNING, "Error handling Raft request", e);
            HttpServer.sendResponse(exchange, 500, "{\"error\":\"internal server error\"}");
        }
    }

    private void handleRequestVote(HttpExchange exchange) throws IOException {
        String body = HttpServer.readRequestBody(exchange);
        JsonObject json = gson.fromJson(body, JsonObject.class);

        RequestVoteRequest request = new RequestVoteRequest(
                json.get("term").getAsInt(),
                json.get("candidateId").getAsString(),
                json.get("lastLogIndex").getAsInt(),
                json.get("lastLogTerm").getAsInt()
        );

        RequestVoteResponse response = raftNode.handleRequestVote(request);

        JsonObject resp = new JsonObject();
        resp.addProperty("term", response.getTerm());
        resp.addProperty("voteGranted", response.isVoteGranted());
        HttpServer.sendResponse(exchange, 200, gson.toJson(resp));
    }

    private void handleAppendEntries(HttpExchange exchange) throws IOException {
        String body = HttpServer.readRequestBody(exchange);
        JsonObject json = gson.fromJson(body, JsonObject.class);

        List<LogEntry> entries = new ArrayList<>();
        if (json.has("entries") && json.get("entries").isJsonArray()) {
            JsonArray entriesArray = json.getAsJsonArray("entries");
            for (JsonElement elem : entriesArray) {
                JsonObject entryObj = elem.getAsJsonObject();
                entries.add(new LogEntry(
                        entryObj.get("term").getAsInt(),
                        entryObj.get("command").getAsString(),
                        entryObj.get("key").getAsString(),
                        entryObj.has("value") ? entryObj.get("value").getAsString() : null
                ));
            }
        }

        AppendEntriesRequest request = new AppendEntriesRequest(
                json.get("term").getAsInt(),
                json.get("leaderId").getAsString(),
                json.get("prevLogIndex").getAsInt(),
                json.get("prevLogTerm").getAsInt(),
                entries,
                json.get("leaderCommit").getAsInt()
        );

        AppendEntriesResponse response = raftNode.handleAppendEntries(request);

        JsonObject resp = new JsonObject();
        resp.addProperty("term", response.getTerm());
        resp.addProperty("success", response.isSuccess());
        resp.addProperty("matchIndex", response.getMatchIndex());
        HttpServer.sendResponse(exchange, 200, gson.toJson(resp));
    }

    private void handleStatus(HttpExchange exchange) throws IOException {
        JsonObject resp = new JsonObject();
        resp.addProperty("nodeId", raftNode.getNodeId());
        resp.addProperty("state", raftNode.getState().name());
        resp.addProperty("term", raftNode.getCurrentTerm());
        resp.addProperty("leader", raftNode.getCurrentLeaderId());
        resp.addProperty("commitIndex", raftNode.getCommitIndex());
        resp.addProperty("logSize", raftNode.getLogSize());
        HttpServer.sendResponse(exchange, 200, gson.toJson(resp));
    }
}
