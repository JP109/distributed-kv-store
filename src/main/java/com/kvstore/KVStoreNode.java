package com.kvstore;

import com.kvstore.cluster.ClusterNode;
import com.kvstore.config.ClusterConfig;

import java.util.logging.Logger;

public class KVStoreNode {
    private static final Logger logger = Logger.getLogger(KVStoreNode.class.getName());

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: java -jar kv-store.jar <node-id> <config-file>");
            System.err.println("Example: java -jar kv-store.jar node1 cluster.json");
            System.exit(1);
        }

        String nodeId = args[0];
        String configFile = args[1];

        ClusterConfig config = ClusterConfig.fromFile(configFile);

        if (config.getNode(nodeId) == null) {
            System.err.println("Node ID '" + nodeId + "' not found in config file");
            System.exit(1);
        }

        ClusterNode node = new ClusterNode(nodeId, config);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutting down node " + nodeId + "...");
            node.stop();
        }));

        node.start();
        logger.info("Node " + nodeId + " is running. Press Ctrl+C to stop.");

        Thread.currentThread().join();
    }
}
