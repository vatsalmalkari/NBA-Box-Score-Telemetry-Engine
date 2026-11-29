# Distributed Live NBA Box-Score & Telemetry Engine

A distributed NBA telemetry engine built from scratch in Java 21 using gRPC, Protocol Buffers, and a custom Raft consensus implementation. A three-node cluster elects a leader, replicates live play-by-play events to a majority before committing them, and maintains per-player statistics in an in-memory state machine. Finalized game box scores are planned for persistence in PostgreSQL, and Docker Compose orchestrates the local cluster.

The project focuses on understanding and implementing distributed systems fundamentals rather than relying on external consensus frameworks or message brokers.

---

## Current Status

**Implemented and tested**

- Three-node Raft cluster with randomized leader election, heartbeats, and gRPC peer communication.
- Pre-Vote and a 400ms leader lease, so a restarted or partitioned node does not force an election while a leader is active.
- Persistent term and vote metadata, recovered on restart.
- Failover and rejoin: a surviving node becomes leader in a higher term, and a restarted node rejoins as a follower.
- Replicated write-ahead log (`RaftLog`) with conflict detection and truncation on followers.
- Leader replication with `nextIndex` and `matchIndex` tracking, and per-peer in-flight limits.
- Majority-based commitment with the current-term rule.
- A leader no-op entry on election, so a new leader commits entries from earlier terms.
- Apply of committed entries to an in-memory player-statistics state machine, in log order, exactly once.
- Duplicate event IDs are counted once, so client retries are safe.
- Client ingestion through `IngestPlayEvent`. The leader acknowledges an event only after it is committed. Followers reject with a leader hint.
- `GetPlayerStats`, served from the leader. Followers return `FAILED_PRECONDITION`.
- Failover test: an event committed before the leader is stopped is present on the new leader and applied once.

**Test status**

The JUnit suite has 28 tests covering election safety, log append and conflict handling, majority commit, failover with committed data, client ingestion, and state-machine behavior. The suite passes. Timing-dependent tests should be run repeatedly before relying on them, and the election race that appeared earlier was fixed by waiting for cluster convergence before isolating nodes in tests.

**Known limitations**

- **No check-quorum.** A leader that loses contact with a majority does not step down. Until it sees a higher term, it can accept ingests that never commit and serve stale reads. Ingest calls time out and should be retried with the same `event_id`.
- **Reads are not linearizable.** `GetPlayerStats` is served by the leader without a quorum check, so it may be stale during a network partition.
- **In-memory state only.** The log and state machine are not yet durable beyond the Raft log file. Full-cluster restart recovery of application state is not implemented. PostgreSQL will be the durability boundary for finalized games once implemented.
- **Ingest holds a gRPC thread** while it waits for commit, up to a two-second timeout. This limits throughput.
- **No load testing yet.** Throughput and latency numbers have not been measured.

---

## Core Architectural Principles

### Distributed Consensus & Fault Tolerance

**Consensus layer (Raft):** Three Java nodes communicate over gRPC with Protocol Buffers. The implementation covers leader election, Pre-Vote, heartbeats, log replication, and majority commitment. Each node persists its current term and vote, and its log is stored in a write-ahead log file.

**Replication:** The leader appends each client event to its log and replicates it through `AppendEntries`. An event is committed once a majority of nodes store it, and only entries from the leader's current term advance the commit index. A no-op entry on election commits entries from earlier terms.

### In-Memory Processing & Relational Persistence

**Hot path:** Committed events are applied to an in-memory state machine that maintains points, rebounds, and assists per player and game.

**Cold path (planned):** When a game ends, finalized statistics will be flushed to PostgreSQL using an idempotent upsert keyed by `(game_id, player_id)`.

### Containerized Infrastructure

Docker Compose runs the three Raft nodes and PostgreSQL locally, with a persistent volume per node.

**Planned:** Terraform-managed Azure deployment and GitHub Actions for tests, image builds, and deployment.

---

## Deep Dive: Engine Internals

### 1. Concurrency Model (Java 21 Virtual Threads)

Outbound Raft RPCs run on a virtual-thread-per-task executor, so blocking gRPC calls do not tie up platform threads. Election and heartbeat scheduling use a separate scheduler. All Raft state changes happen under a single node monitor, and network calls are made outside that monitor.

### 2. Leader Election

Each node starts as a follower with a randomized election timeout between 500ms and 800ms. Before incrementing its term, a candidate runs a Pre-Vote round to confirm it could win. Only a majority of pre-votes starts a real election.

Votes are tracked per peer in a set, so duplicate replies cannot inflate the count. Election round identifiers cause stale Pre-Vote and vote replies to be ignored. A node that has heard from a leader within the 400ms lease refuses to grant votes to higher terms.

Leaders send AppendEntries every 75ms. Heartbeats and replication use the same RPC.

### 3. Log Replication and Commitment

The leader tracks `nextIndex` and `matchIndex` per peer. When a follower rejects an AppendEntries, the leader moves `nextIndex` back using the follower's conflict index and retries. Followers validate `prevLogIndex` and `prevLogTerm`, reject non-sequential entries before modifying their log, truncate conflicting suffixes, and append new entries.

The commit index advances to the highest index N where N is stored on a majority, and the entry at N has the leader's current term. A follower commits no further than the entries its latest AppendEntries verified.

On election, the leader appends a no-op entry in its new term. Committing it also commits earlier entries it holds, which is how a new leader catches up.

### 4. Persistent State

- **`RaftStateStore`** persists the current term and vote. It writes to a temporary file, forces it to disk, and atomically replaces the previous state file.
- **`RaftLog`** is an append-only write-ahead log. Each record is a length-prefixed Protobuf `LogEntry`, forced to disk on append. On startup it recovers entries, truncates an incomplete final record, and rejects non-contiguous indexes.

### 5. Client Ingestion and Reads

- **`IngestPlayEvent`** is accepted only by the leader. The leader appends the event, waits up to two seconds for it to commit, and then returns `accepted=true` with the log index. If the node is not the leader, it returns `accepted=false` with a leader hint. If the commit is not confirmed in time, or leadership changes first, it returns `accepted=false`, and the client should retry with the same `event_id`.
- **`GetPlayerStats`** is served by the leader from its state machine. Followers return `FAILED_PRECONDITION` with the leader's ID.

### 6. NBA State Machine

`PlayerStatsStateMachine` applies committed entries in log order. It accumulates points, rebounds, and assists per `(game_id, player_id)`. Events with blank IDs, negative values, or unspecified types are skipped deterministically on every node. Event IDs already applied are ignored, so a retried event is counted once. No-op entries carry no stats.

### 7. PostgreSQL Persistence (Planned)

When a game ends, per-player totals will be written to PostgreSQL:

| Column | Description |
|---|---|
| `game_id` | NBA game identifier |
| `player_id` | Player identifier |
| `points` | Total points |
| `rebounds` | Total rebounds |
| `assists` | Total assists |
| `updated_at` | Last update timestamp |

A composite primary key on `(game_id, player_id)` makes writes idempotent.

---

## Repository Structure

```text
nba-telemetry-raft-engine/
├── src/
│   ├── main/
│   │   ├── proto/
│   │   │   └── telemetry.proto                  # gRPC service and Protobuf messages
│   │   └── java/com/nba/engine/
│   │       ├── TelemetryServer.java             # gRPC server entrypoint
│   │       ├── NodeConfig.java                  # Node identity and peer configuration
│   │       ├── grpc/
│   │       │   ├── PeerClient.java              # Outbound gRPC calls to peers
│   │       │   └── TelemetryServiceImpl.java    # Raft, ingest, and query RPC handlers
│   │       └── raft/
│   │           ├── RaftNode.java                # Election, replication, commitment, apply
│   │           ├── RaftRole.java                # Follower, candidate, leader
│   │           ├── RaftLog.java                 # Write-ahead log
│   │           ├── RaftStateStore.java          # Persistent term and vote
│   │           └── PlayerStatsStateMachine.java # Points, rebounds, assists per player
│   └── test/
│       └── java/com/nba/engine/
│           ├── raft/
│           │   ├── OneLeaderPerTermTest.java
│           │   ├── LeaderReplicationTest.java
│           │   ├── FailoverCommittedEventTest.java
│           │   ├── RaftNodeAppendEntriesTest.java
│           │   └── PlayerStatsStateMachineTest.java
│           └── grpc/
│               ├── IngestPlayEventTest.java
│               └── GetPlayerStatsTest.java
├── pom.xml                                      # Maven, Java 21, gRPC, Protobuf
├── Dockerfile                                   # Java application container image
├── docker-compose.yml                           # Three-node cluster and PostgreSQL
└── README.md
```

---

## Configuration

Each node is configured through environment variables.

| Variable | Description | Example |
|---|---|---|
| `NODE_ID` | Unique Raft peer identifier | `node-1` |
| `PORT` | TCP port the gRPC server binds to | `50051` |
| `PEERS` | Comma-separated peer addresses | `node-2:50051,node-3:50051` |
| `RAFT_STATE_FILE` | Path to the persistent term and vote file | `/data/raft-state.properties` |
| `WAL_DIR` | Directory for the replicated log | `/data/wal` |

PostgreSQL connection variables (`DB_URL`, `DB_USER`, `DB_PASS`) are provided to the containers and will be used by the persistence layer once it is implemented.

---

## Local Quickstart

### Prerequisites

- Java 21
- Maven
- Docker Engine and Docker Compose v2+

### 1. Build

```bash
mvn clean package -DskipTests
```

### 2. Start the cluster

```bash
docker compose build
docker compose up -d
docker compose ps
docker compose logs -f node-1 node-2 node-3
```

One node should become leader after a majority vote.

### 3. Failover

Find the current leader, stop it, and confirm a survivor takes over:

```bash
docker compose logs node-1 node-2 node-3 | grep "became LEADER" | tail -1
docker compose stop node-1      # replace with the current leader
docker compose start node-1
```

The restarted node should recover its term and vote from disk and rejoin as a follower without starting an election.

### 4. Run the tests

```bash
mvn test
```

The suite runs three-node clusters in a single JVM with in-process peers, so it needs no Docker. Randomized timeouts make some tests timing-sensitive. Run the suite several times before treating a single green run as proof of stability.

### 5. Tear down

```bash
docker compose down        # stop containers, keep data
docker compose down -v     # also delete node state and PostgreSQL data
```

---

## Roadmap

- [x] Three-node Java 21 Raft cluster
- [x] gRPC inter-node communication
- [x] Persistent term and vote metadata
- [x] Randomized leader election, heartbeats, Pre-Vote, and leader lease
- [x] Duplicate-vote protection and stale response filtering
- [x] Persistent Raft write-ahead log
- [x] AppendEntries log replication with conflict resolution
- [x] `nextIndex` and `matchIndex` tracking
- [x] Majority-based log commitment
- [x] Leader no-op on election
- [x] In-memory NBA statistics state machine
- [x] Leader-only play-by-play ingestion with commit confirmation
- [x] Committed-event survival after leader failure (tested)
- [ ] Check-quorum so partitioned leaders step down
- [ ] PostgreSQL flush of finalized game statistics
- [ ] Repeated-run stability validation of timing-sensitive tests
- [ ] Load test with measured latency and throughput
- [ ] Azure deployment using Terraform
- [ ] GitHub Actions CI/CD pipeline
