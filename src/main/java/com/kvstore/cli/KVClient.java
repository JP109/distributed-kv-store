package com.kvstore.cli;

import java.io.*;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;

public class KVClient {

    public static void main(String[] args) {
        if (args.length < 2) {
            printUsage();
            System.exit(1);
        }

        String command = args[0].toLowerCase();
        String host = System.getenv("KV_HOST") != null ? System.getenv("KV_HOST") : "localhost";
        String port = System.getenv("KV_PORT") != null ? System.getenv("KV_PORT") : "8001";
        String baseUrl = "http://" + host + ":" + port;

        try {
            switch (command) {
                case "get" -> {
                    if (args.length < 2) { printUsage(); return; }
                    doGet(baseUrl, args[1]);
                }
                case "put" -> {
                    if (args.length < 3) { printUsage(); return; }
                    doPut(baseUrl, args[1], args[2]);
                }
                case "delete" -> {
                    if (args.length < 2) { printUsage(); return; }
                    doDelete(baseUrl, args[1]);
                }
                case "status" -> doStatus(baseUrl);
                default -> printUsage();
            }
        } catch (Exception e) {
            System.err.println("Error: " + e.getMessage());
            System.exit(1);
        }
    }

    private static void doGet(String baseUrl, String key) throws IOException {
        String response = httpRequest(baseUrl + "/kv/" + key, "GET", null);
        System.out.println(response);
    }

    private static void doPut(String baseUrl, String key, String value) throws IOException {
        String body = "{\"value\":\"" + value + "\"}";
        String response = httpRequest(baseUrl + "/kv/" + key, "PUT", body);
        System.out.println(response);
    }

    private static void doDelete(String baseUrl, String key) throws IOException {
        String response = httpRequest(baseUrl + "/kv/" + key, "DELETE", null);
        System.out.println(response);
    }

    private static void doStatus(String baseUrl) throws IOException {
        String response = httpRequest(baseUrl + "/raft/status", "GET", null);
        System.out.println(response);
    }

    private static String httpRequest(String urlStr, String method, String body) throws IOException {
        URL url = URI.create(urlStr).toURL();
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod(method);
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(5000);

        if (body != null) {
            conn.setRequestProperty("Content-Type", "application/json");
            conn.setDoOutput(true);
            try (OutputStream os = conn.getOutputStream()) {
                os.write(body.getBytes(StandardCharsets.UTF_8));
            }
        }

        int code = conn.getResponseCode();
        InputStream is = code >= 400 ? conn.getErrorStream() : conn.getInputStream();
        try (BufferedReader br = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
            StringBuilder sb = new StringBuilder();
            String line;
            while ((line = br.readLine()) != null) {
                sb.append(line);
            }
            return sb.toString();
        }
    }

    private static void printUsage() {
        System.out.println("Usage: kv <command> [args]");
        System.out.println();
        System.out.println("Commands:");
        System.out.println("  get <key>           Get the value for a key");
        System.out.println("  put <key> <value>   Set a key-value pair");
        System.out.println("  delete <key>        Delete a key");
        System.out.println("  status              Show node status");
        System.out.println();
        System.out.println("Environment variables:");
        System.out.println("  KV_HOST  Host to connect to (default: localhost)");
        System.out.println("  KV_PORT  Port to connect to (default: 8001)");
    }
}
