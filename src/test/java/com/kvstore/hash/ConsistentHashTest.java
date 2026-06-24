package com.kvstore.hash;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

class ConsistentHashTest {

    private ConsistentHash hash;

    @BeforeEach
    void setUp() {
        hash = new ConsistentHash(150);
        hash.addNode("node1");
        hash.addNode("node2");
        hash.addNode("node3");
    }

    @Test
    void virtualNodesCreated() {
        assertEquals(450, hash.getRingSize());
        assertEquals(3, hash.getPhysicalNodes().size());
    }

    @Test
    void keyMapsToNode() {
        String node = hash.getNode("testkey");
        assertNotNull(node);
        assertTrue(Set.of("node1", "node2", "node3").contains(node));
    }

    @Test
    void sameKeyAlwaysMapsToSameNode() {
        String node1 = hash.getNode("mykey");
        String node2 = hash.getNode("mykey");
        assertEquals(node1, node2);
    }

    @Test
    void keysDistributedAcrossNodes() {
        Map<String, Integer> distribution = new HashMap<>();
        for (int i = 0; i < 10000; i++) {
            String node = hash.getNode("key-" + i);
            distribution.merge(node, 1, Integer::sum);
        }

        assertEquals(3, distribution.size());
        for (int count : distribution.values()) {
            assertTrue(count > 1000, "Each node should get at least 10% of keys, got " + count);
            assertTrue(count < 6000, "No node should get more than 60% of keys, got " + count);
        }
    }

    @Test
    void replicaNodesReturnsCorrectCount() {
        List<String> replicas = hash.getReplicaNodes("testkey", 3);
        assertEquals(3, replicas.size());

        // All replicas should be distinct
        assertEquals(new HashSet<>(replicas).size(), replicas.size());
    }

    @Test
    void replicaNodesCappedAtClusterSize() {
        List<String> replicas = hash.getReplicaNodes("testkey", 5);
        assertEquals(3, replicas.size()); // only 3 physical nodes
    }

    @Test
    void nodeRemovalRemapsKeys() {
        Map<String, String> beforeRemoval = new HashMap<>();
        for (int i = 0; i < 1000; i++) {
            String key = "key-" + i;
            beforeRemoval.put(key, hash.getNode(key));
        }

        hash.removeNode("node2");
        assertEquals(2, hash.getPhysicalNodes().size());
        assertEquals(300, hash.getRingSize());

        int remapped = 0;
        for (int i = 0; i < 1000; i++) {
            String key = "key-" + i;
            String newNode = hash.getNode(key);
            assertNotEquals("node2", newNode);
            if (!newNode.equals(beforeRemoval.get(key))) {
                remapped++;
            }
        }

        // Only keys that were on node2 should be remapped
        assertTrue(remapped > 0, "Some keys should be remapped");
        assertTrue(remapped < 600, "Most keys should stay on the same node");
    }

    @Test
    void emptyRingReturnsNull() {
        ConsistentHash empty = new ConsistentHash(10);
        assertNull(empty.getNode("key"));
        assertTrue(empty.getReplicaNodes("key", 3).isEmpty());
    }

    @Test
    void singleNodeHandlesAllKeys() {
        ConsistentHash single = new ConsistentHash(10);
        single.addNode("only-node");

        for (int i = 0; i < 100; i++) {
            assertEquals("only-node", single.getNode("key-" + i));
        }

        List<String> replicas = single.getReplicaNodes("key", 3);
        assertEquals(1, replicas.size());
        assertEquals("only-node", replicas.get(0));
    }
}
