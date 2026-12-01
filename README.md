# Distributed Live NBA Box-Score & Telemetry Engine

A distributed NBA telemetry engine built from scratch in Java 21 using gRPC, Protocol Buffers, and a custom Raft consensus implementation. A three-node cluster elects a leader, replicates live play-by-play events to a majority before committing them, and maintains per-player statistics in an in-memory state machine. When a game ends, finalized box scores are written to PostgreSQL with an idempotent upsert. Docker Compose runs the local cluster.

The project focuses on understanding and implementing distributed systems fundamentals rather than relying on external consensus frameworks or message brokers.

---

## Current Status

Three-node Raft cluster with randomized leader election, heartbeats, and gRPC peer communication.
Pre-Vote and a 400ms leader lease, so a restarted or partitioned node does not force an election while a leader is active.
Persistent term and vote metadata, recovered on restart.
Failover and rejoin: a surviving node becomes leader in a higher term, and a restarted node rejoins as a follower.
Replicated write-ahead log (`RaftLog`) with conflict detection and truncation on followers.
Leader replication with `nextIndex` and `matchIndex` tracking, and per-peer in-flight limits.
Majority-based commitment with the current-term rule.
A leader no-op entry on election, so a new leader commits entries from earlier terms.
Apply of committed entries to an in-memory player-statistics state machine, in log order, exactly once.
Duplicate event IDs are counted once, so client retries are safe.
Client ingestion through `IngestPlayEvent`. The leader acknowledges an event only after it is committed. Followers reject with a leader hint.
`GetPlayerStats`, served from the leader. Followers return `FAILED_PRECONDITION`.
A `GAME_END` event marks a game finished. The leader then writes per-player totals to PostgreSQL using an idempotent upsert keyed by `(game_id, player_id)`.
Failover test: an event committed before the leader is stopped is present on the new leader and applied once.

Events sent with `grpcurl` to a running cluster, a `GAME_END`, and the resulting rows checked with `psql`.
Rows persisted across a full `docker compose down` and `docker compose up -d`.
`JdbcGameStatsSinkIntegrationTest` runs the JDBC sink against a real PostgreSQL instance using Testcontainers.

The JUnit suite covers election safety, log append and conflict handling, majority commit, failover with committed data, client ingestion, state-machine behavior, the flush logic, and the JDBC sink. The suite passes. Timing-dependent tests should be run repeatedly before relying on them. The election race seen earlier was fixed by waiting for cluster convergence before isolating nodes in tests.

**limitations**

**No check-quorum.** A leader that loses contact with a majority does not step down. Until it sees a higher term, it can accept ingests that never commit and serve stale reads. Ingest calls time out and should be retried with the same `event_id`.
**Reads are not linearizable.** `GetPlayerStats` is served by the leader without a quorum check, so it may be stale during a network partition.
**Late events are not re-flushed.** Once a game is written, events that arrive after `GAME_END` change in-memory totals but not the stored row.
**Failover can repeat a flush.** A new leader may write a game that the old leader already wrote. The upsert makes this harmless, but it is not deduplicated.
**In-memory state only.** The Raft log and the state machine are rebuilt from the log on restart, but the state machine is not snapshotted. PostgreSQL is the durable record for finalized games.
**Ingest holds a gRPC thread** while it waits for commit, up to a two-second timeout. This limits throughput.
**No load testing yet.** Throughput and latency numbers have not been measured.


### Distributed Consensus & Fault Tolerance

**Consensus layer (Raft):** Three Java nodes communicate over gRPC with Protocol Buffers. The implementation covers leader election, Pre-Vote, heartbeats, log replication, and majority commitment. Each node persists its current term and vote, and its log is stored in a write-ahead log file.

**Replication:** The leader appends each client event to its log and replicates it through `AppendEntries`. An event is committed once a majority of nodes store it, and only entries from the leader's current term advance the commit index. A no-op entry on election commits entries from earlier terms.

### In-Memory Processing & Relational Persistence

Committed events are applied to an in-memory state machine that maintains points, rebounds, and assists per player and game.

When a `GAME_END` event commits, the leader flushes that game's per-player totals to PostgreSQL. The write is an upsert of absolute totals, so replaying it leaves the same rows.

### Containerized Infrastructure

Docker Compose runs the three Raft nodes and PostgreSQL locally, with a persistent volume per node.

**Planned:** A single small Azure VM running the same Compose stack, followed by Terraform and GitHub Actions if time allows.

## Deep Dive: Engine Internals

### 1. Concurrency Model (Java 21 Virtual Threads)

Outbound Raft RPCs run on a virtual-thread-per-task executor, so blocking gRPC calls do not tie up platform threads. Election and heartbeat scheduling use a separate scheduler. All Raft state changes happen under a single node monitor, and network calls are made outside that monitor. Database writes run on the RPC executor, so a slow database does not delay heartbeats.

### 2. Leader Election

Each node starts as a follower with a randomized election timeout between 500ms and 800ms. Before incrementing its term, a candidate runs a Pre-Vote round to confirm it could win. Only a majority of pre-votes starts a real election.

Votes are tracked per peer in a set, so duplicate replies cannot inflate the count. Election round identifiers cause stale Pre-Vote and vote replies to be ignored. A node that has heard from a leader within the 400ms lease refuses to grant votes to higher terms.

Leaders send AppendEntries every 75ms. Heartbeats and replication use the same RPC.

### 3. Log Replication and Commitment

The leader tracks `nextIndex` and `matchIndex` per peer. When a follower rejects an AppendEntries, the leader moves `nextIndex` back using the follower's conflict index and retries. Followers validate `prevLogIndex` and `prevLogTerm`, reject non-sequential entries before modifying their log, truncate conflicting suffixes, and append new entries.

The commit index advances to the highest index N where N is stored on a majority, and the entry at N has the leader's current term. A follower commits no further than the entries its latest AppendEntries verified.

On election, the leader appends a no-op entry in its new term. Committing it also commits earlier entries it holds, which is how a new leader catches up.

### 4. Persistent State

**`RaftStateStore`** persists the current term and vote. It writes to a temporary file, forces it to disk, and atomically replaces the previous state file.
**`RaftLog`** is an append-only write-ahead log. Each record is a length-prefixed Protobuf `LogEntry`, forced to disk on append. On startup it recovers entries, truncates an incomplete final record, and rejects non-contiguous indexes.

### 5. Client Ingestion and Reads

**`IngestPlayEvent`** is accepted only by the leader. The leader appends the event, waits up to two seconds for it to commit, and then returns `accepted=true` with the log index. If the node is not the leader, it returns `accepted=false` with a leader hint. If the commit is not confirmed in time, or leadership changes first, it returns `accepted=false`, and the client should retry with the same `event_id`.
**`GetPlayerStats`** is served by the leader from its state machine. Followers return `FAILED_PRECONDITION` with the leader's ID.

### 6. NBA State Machine

`PlayerStatsStateMachine` applies committed entries in log order. It accumulates points, rebounds, and assists per `(game_id, player_id)`. Events with blank IDs, negative values, or unspecified types are skipped deterministically on every node. Event IDs already applied are ignored, so a retried event is counted once. No-op entries carry no stats. A `GAME_END` event records the game as finished and carries no stats.

### 7. PostgreSQL Persistence

The leader checks once per second for finished games it has not yet written. For each one, it writes that game's per-player totals in a single transaction:

| Column | Description |
|---|---|
| `game_id` | NBA game identifier |
| `player_id` | Player identifier |
| `points` | Total points |
| `rebounds` | Total rebounds |
| `assists` | Total assists |
| `updated_at` | Last update timestamp |

The composite primary key on `(game_id, player_id)` makes writes idempotent. A failed write is not recorded as flushed, so the next tick retries it.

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
│   │       ├── persistence/
│   │       │   └── JdbcGameStatsSink.java       # Idempotent PostgreSQL upsert
│   │       └── raft/
│   │           ├── RaftNode.java                # Election, replication, commitment, apply, flush
│   │           ├── RaftRole.java                # Follower, candidate, leader
│   │           ├── RaftLog.java                 # Write-ahead log
│   │           ├── RaftStateStore.java          # Persistent term and vote
│   │           ├── GameStatsSink.java           # Destination interface for finished games
│   │           └── PlayerStatsStateMachine.java # Points, rebounds, assists, finished games
│   └── test/
│       └── java/com/nba/engine/
│           ├── raft/
│           │   ├── OneLeaderPerTermTest.java
│           │   ├── LeaderReplicationTest.java
│           │   ├── FailoverCommittedEventTest.java
│           │   ├── RaftNodeAppendEntriesTest.java
│           │   ├── PlayerStatsStateMachineTest.java
│           │   └── GameFlushTest.java
│           ├── grpc/
│           │   ├── IngestPlayEventTest.java
│           │   └── GetPlayerStatsTest.java
│           └── persistence/
│               └── JdbcGameStatsSinkIntegrationTest.java
├── pom.xml                                      # Maven, Java 21, gRPC, Protobuf, PostgreSQL driver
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
| `DB_URL` | JDBC URL for PostgreSQL. If unset, finished games are not flushed. | `jdbc:postgresql://postgres:5432/nba_telemetry` |
| `DB_USER` | PostgreSQL user | `nba_admin` |
| `DB_PASS` | PostgreSQL password | (set in compose) |

---

## Local Quickstart

### Prerequisites

Java
Maven
Docker Engine and Docker Compose v2+
`grpcurl` (`brew install grpcurl`)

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

### 3. Send events and check the database

Send events to the leader. Ports are `50051` (node-1), `50052` (node-2), and `50053` (node-3). If a node is not the leader, the response includes a `leader_hint`, so send the request to that node instead.

```bash
grpcurl -plaintext -d '{"event_id":"e1","game_id":"game-1","player_id":23,"event_type":"POINTS_SCORED","value":2,"timestamp_ms":1000}' localhost:50051 telemetry.RaftTelemetryService/IngestPlayEvent

grpcurl -plaintext -d '{"event_id":"end","game_id":"game-1","player_id":0,"event_type":"GAME_END","value":0,"timestamp_ms":2000}' localhost:50051 telemetry.RaftTelemetryService/IngestPlayEvent
```

Wait a second or two for the flush, then check the table:

```bash
docker exec -it nba-postgres psql -U nba_admin -d nba_telemetry -c "SELECT * FROM player_game_stats ORDER BY game_id, player_id;"
```

### 4. Failover

Find the current leader, stop it, and confirm a survivor takes over:

```bash
docker compose logs node-1 node-2 node-3 | grep "became LEADER" | tail -1
docker compose stop node-1      
docker compose start node-1
```

The restarted node should recover its term and vote from disk and rejoin as a follower without starting an election.

### 5. Run the tests

```bash
mvn test
```

The suite runs three-node clusters in a single JVM with in-process peers. The PostgreSQL integration test uses Testcontainers, so Docker must be running. Randomized timeouts make some tests timing-sensitive, so run the suite several times before treating one green run as proof of stability.

### 6. Tear down

```bash
docker compose down        # stop containers, keep data
docker compose down -v     # also delete node state and PostgreSQL data
```

---

## Deployment Plan (Azure, Student Plan)

The simplest deployment is one small Azure Linux VM running the same Compose stack:

Create an Ubuntu VM (B1s or B2s, where the student subscription allows) with SSH key login. Open ports 22 and 50051 to your IP only.
Install Docker and the Compose plugin.
Copy the project to the VM and run `docker compose up -d`.
Test with `grpcurl` against the VM's public IP.
Stop or deallocate the VM when not in use.

All three Raft nodes share one host, so this demonstrates the cluster but not node-level fault isolation. Postgres data lives on the VM's disk, and deleting the VM deletes the data. Terraform and GitHub Actions are optional follow-ups.

---

## Roadmap

Three-node Java 21 Raft cluster
gRPC inter-node communication
Persistent term and vote metadata
Randomized leader election, heartbeats, Pre-Vote, and leader lease
Duplicate-vote protection and stale response filtering
Persistent Raft write-ahead log
AppendEntries log replication with conflict resolution
`nextIndex` and `matchIndex` tracking
Majority-based log commitment
Leader no-op on election
In-memory NBA statistics state machine
Leader-only play-by-play ingestion with commit confirmation
Committed-event survival after leader failure (tested)
PostgreSQL flush of finalized game statistics on `GAME_END`
PostgreSQL integration test with Testcontainers
End-to-end verification with grpcurl and psql, including restart # I am here
Check-quorum so partitioned leaders step down
README and test-suite stability runs (repeated `mvn test`)
Load test with measured latency and throughput
Azure VM deployment of the Compose stack
GitHub Actions CI pipeline