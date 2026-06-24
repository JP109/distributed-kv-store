# Distributed Key-Value Store

A distributed, fault-tolerant key-value store implementing the **Raft consensus algorithm** for leader election and log replication across a cluster of nodes. Built in Java with no external dependencies beyond Gson and JUnit.

## Architecture

```
                         ┌─────────────────────────────────────┐
                         │            Client (CLI/HTTP)         │
                         │   PUT /kv/key  GET /kv/key  DELETE  │
                         └──────────────┬──────────────────────┘
                                        │
                    ┌───────────────────┼───────────────────┐
                    ▼                   ▼                   ▼
            ┌──────────────┐   ┌──────────────┐   ┌──────────────┐
            │    Node 1    │   │    Node 2    │   │    Node 3    │
            │  (Follower)  │   │   (LEADER)   │   │  (Follower)  │
            │              │   │              │   │              │
            │ ┌──────────┐ │   │ ┌──────────┐ │   │ ┌──────────┐ │
            │ │ Raft     │ │   │ │ Raft     │ │   │ │ Raft     │ │
            │ │ Module   │◄├───┤►│ Module   │◄├───┤►│ Module   │ │
            │ └────┬─────┘ │   │ └────┬─────┘ │   │ └────┬─────┘ │
            │      │       │   │      │       │   │      │       │
            │ ┌────▼─────┐ │   │ ┌────▼─────┐ │   │ ┌────▼─────┐ │
            │ │ KV Store │ │   │ │ KV Store │ │   │ │ KV Store │ │
            │ │ (State   │ │   │ │ (State   │ │   │ │ (State   │ │
            │ │ Machine) │ │   │ │ Machine) │ │   │ │ Machine) │ │
            │ └──────────┘ │   │ └──────────┘ │   │ └──────────┘ │
            └──────────────┘   └──────────────┘   └──────────────┘
```

### Raft Log Replication Flow

```
  Client PUT("foo", "bar")
         │
         ▼
  ┌──────────────┐
  │    Leader     │ 1. Append to local log
  │    Node 2     │ 2. Send AppendEntries RPC to followers
  └──┬────────┬───┘
     │        │
     ▼        ▼
  ┌──────┐ ┌──────┐
  │Node 1│ │Node 3│  3. Followers append to their logs
  │      │ │      │  4. Respond success=true
  └──┬───┘ └──┬───┘
     │        │
     ▼        ▼
  ┌──────────────┐
  │    Leader     │ 5. Majority acknowledged → commit
  │    Node 2     │ 6. Apply to state machine (KV Store)
  │               │ 7. Notify followers of new commitIndex
  └──────────────┘    via next AppendEntries (heartbeat)
```

## How Raft Leader Election Works

1. **All nodes start as Followers.** Each follower sets a randomized election timeout (1500-3000ms). If a follower doesn't hear from a leader before its timeout fires, it assumes the leader is down.

2. **A follower becomes a Candidate.** It increments its term number, votes for itself, and sends `RequestVote` RPCs to all other nodes in the cluster.

3. **Voting rules.** A node grants its vote if:
   - The candidate's term is at least as high as the voter's current term
   - The voter hasn't already voted for someone else in this term
   - The candidate's log is at least as up-to-date as the voter's log (compared by last entry's term, then by log length)

4. **Winning the election.** If a candidate receives votes from a majority of the cluster (e.g., 2 out of 3 nodes), it becomes the Leader and immediately starts sending heartbeats (empty `AppendEntries` RPCs) to prevent new elections.

5. **Split vote handling.** Randomized timeouts make it unlikely that two candidates start elections simultaneously. If it does happen, neither gets a majority, both time out, and a new election starts with fresh random timeouts.

6. **Term enforcement.** If any node receives a message with a higher term than its own, it immediately steps down to Follower and updates its term. This ensures stale leaders can't continue operating.

## Quick Start

### Prerequisites

- Java 17+ (tested with Java 23)
- Maven (or use the included `mvnw.cmd` wrapper)

### Build

```bash
./mvnw.cmd compile
./mvnw.cmd package -DskipTests
```

### Start a 3-Node Cluster Locally

The default `cluster.json` configures three nodes on ports 8001, 8002, and 8003.

Open three terminals and run:

```bash
# Terminal 1
java -cp target/distributed-kv-store-1.0-SNAPSHOT-jar-with-dependencies.jar com.kvstore.KVStoreNode node1 cluster.json

# Terminal 2
java -cp target/distributed-kv-store-1.0-SNAPSHOT-jar-with-dependencies.jar com.kvstore.KVStoreNode node2 cluster.json

# Terminal 3
java -cp target/distributed-kv-store-1.0-SNAPSHOT-jar-with-dependencies.jar com.kvstore.KVStoreNode node3 cluster.json
```

Within a few seconds, one node will be elected leader. Check node status:

```bash
curl http://localhost:8001/raft/status
curl http://localhost:8002/raft/status
curl http://localhost:8003/raft/status
```

### Using the CLI Client

```bash
# Set which node to talk to (default: localhost:8001)
export KV_PORT=8001

# Write a key (must target the leader)
java -cp target/distributed-kv-store-1.0-SNAPSHOT-jar-with-dependencies.jar com.kvstore.cli.KVClient put mykey myvalue

# Read a key (can target any node)
java -cp target/distributed-kv-store-1.0-SNAPSHOT-jar-with-dependencies.jar com.kvstore.cli.KVClient get mykey

# Delete a key (must target the leader)
java -cp target/distributed-kv-store-1.0-SNAPSHOT-jar-with-dependencies.jar com.kvstore.cli.KVClient delete mykey

# Check node status
java -cp target/distributed-kv-store-1.0-SNAPSHOT-jar-with-dependencies.jar com.kvstore.cli.KVClient status
```

### Using the HTTP API Directly

```bash
# PUT a key-value pair (on the leader node)
curl -X PUT http://localhost:8001/kv/hello -d '{"value":"world"}'

# GET a key (from any node)
curl http://localhost:8001/kv/hello

# DELETE a key (on the leader node)
curl -X DELETE http://localhost:8001/kv/hello
```

### Run Tests

```bash
# Unit tests only
./mvnw.cmd test -Dtest="RaftNodeTest,ConsistentHashTest"

# Integration tests (starts a 3-node cluster)
./mvnw.cmd test -Dtest="ClusterIntegrationTest"

# All tests
./mvnw.cmd test
```

## Project Structure

```
src/main/java/com/kvstore/
├── KVStoreNode.java          # Main entry point
├── raft/
│   ├── NodeState.java         # FOLLOWER, CANDIDATE, LEADER enum
│   ├── RaftNode.java          # Core Raft algorithm
│   ├── LogEntry.java          # Replicated log entries
│   ├── RequestVote*.java      # RequestVote RPC messages
│   └── AppendEntries*.java    # AppendEntries RPC messages
├── store/
│   └── KVStore.java           # In-memory key-value state machine
├── hash/
│   └── ConsistentHash.java    # Hash ring with virtual nodes
├── cluster/
│   └── ClusterNode.java       # Ties Raft + KVStore + HTTP together
├── config/
│   ├── ClusterConfig.java     # JSON config parser
│   └── NodeConfig.java        # Per-node configuration
├── api/
│   ├── HttpServer.java        # Lightweight HTTP server
│   ├── KVHandler.java         # REST API for key-value ops
│   └── RaftHandler.java       # Raft RPC HTTP endpoints
└── cli/
    └── KVClient.java          # Command-line client
```

## Configuration

Cluster membership is defined in `cluster.json`:

```json
{
  "replicationFactor": 3,
  "virtualNodes": 150,
  "nodes": [
    {"id": "node1", "host": "localhost", "port": 8001},
    {"id": "node2", "host": "localhost", "port": 8002},
    {"id": "node3", "host": "localhost", "port": 8003}
  ]
}
```

- **replicationFactor**: Number of replicas for consistent hashing (default 3)
- **virtualNodes**: Virtual nodes per physical node on the hash ring (default 150)

## Known Limitations

- **In-memory only**: All data is lost on restart. Future work: integrate an LSM-Tree storage engine (like RocksDB/LevelDB) for durable persistence.
- **No log compaction/snapshotting**: The Raft log grows unbounded. Future work: implement Raft snapshots to truncate the log and speed up follower catch-up.
- **No dynamic membership**: The cluster membership is static and defined at startup. Future work: implement Raft membership change RPCs for adding/removing nodes at runtime.
- **No TLS/authentication**: All communication is unencrypted. Future work: add mutual TLS and token-based authentication.
- **No client-side leader discovery**: The client must know which node is the leader for writes. Future work: implement automatic leader redirect or a smart client that discovers the leader.

## Future Work

1. **Persistent storage** — LSM-Tree or RocksDB integration for durability
2. **Log compaction** — Raft snapshots to bound log growth
3. **Dynamic membership** — Joint consensus for adding/removing nodes
4. **Leader forwarding** — Followers automatically forward writes to the leader
5. **Read linearizability** — ReadIndex or lease-based reads for strong consistency
6. **Metrics and monitoring** — Prometheus/Grafana integration
