```markdown
# Distributed Live NBA Box-Score & Telemetry Engine

A distributed NBA telemetry engine built from scratch in Java 21 using gRPC, Protocol Buffers, and a custom Raft consensus implementation. A three-node cluster elects a leader, replicates live play-by-play events to a majority before committing them, and maintains per-player statistics in an in-memory state machine. When a game ends, finalized box scores are written to PostgreSQL with an idempotent upsert. Docker Compose runs the local cluster, and the same stack has been deployed and verified on a single Azure VM.

I wanted to understand and implement distributed systems fundamentals.


## Current Status

Three-node Raft cluster with randomized leader election, heartbeats, and gRPC peer communication.
Pre-Vote and a 400ms leader lease, so a restarted or partitioned node does not force an election while a leader is active.
Persistent term and vote metadata, recovered on restart.
Failover and rejoin: a surviving node becomes leader in a higher term, and a restarted node rejoins as a follower.
Replicated write-ahead log (RaftLog) with conflict detection and truncation on followers.
Leader replication with nextIndex and matchIndex tracking, and per-peer in-flight limits.
Majority-based commitment with the current-term rule.
A leader no-op entry on election, so a new leader commits entries from earlier terms.
Apply of committed entries to an in-memory player-statistics state machine, in log order, exactly once.
Duplicate event IDs are counted once, so client retries are safe.
Client ingestion through IngestPlayEvent. The leader acknowledges an event only after it is committed. Followers reject with a leader hint.
GetPlayerStats, served from the leader. Followers return FAILED_PRECONDITION.
A GAME_END event marks a game finished. The leader then writes per-player totals to PostgreSQL using an idempotent upsert keyed by (game_id, player_id).
Failover test: an event committed before the leader is stopped is present on the new leader and applied once.

Events sent with grpcurl to a running cluster, a GAME_END, and the resulting rows checked with psql.
Rows persisted across a full docker compose down and docker compose up -d.
JdbcGameStatsSinkIntegrationTest runs the JDBC sink against a real PostgreSQL instance using Testcontainers.
The same Compose stack deployed to a single Azure VM. An ingest and a stats read were run from a laptop over the VM's public IP and returned the expected totals.

The JUnit suite covers election safety, log append and conflict handling, majority commit, failover with committed data, client ingestion, state-machine behavior, the flush logic, and the JDBC sink. The suite passes. The workflow in .github/workflows/ci.yml runs the suite on GitHub Actions, and repeated runs on clean runners have been green. Timing-dependent tests can still flake on a slower machine, so treat the results as stability across the runs performed, not a proof that the tests are flake-free. The election race seen earlier was fixed by waiting for cluster convergence before isolating nodes in tests.

### Distributed Consensus & Fault Tolerance

Consensus layer (Raft): Three Java nodes communicate over gRPC with Protocol Buffers. The implementation covers leader election, Pre-Vote, heartbeats, log replication, and majority commitment. Each node persists its current term and vote, and its log is stored in a write-ahead log file.

Replication: The leader appends each client event to its log and replicates it through AppendEntries. An event is committed once a majority of nodes store it, and only entries from the leader's current term advance the commit index. A no-op entry on election commits entries from earlier terms.

### In-Memory Processing & Relational Persistence

Committed events are applied to an in-memory state machine that maintains points, rebounds, and assists per player and game.

When a GAME_END event commits, the leader flushes that game's per-player totals to PostgreSQL. The write is an upsert of absolute totals, so replaying it leaves the same rows.

### Containerized Infrastructure

Docker Compose runs the three Raft nodes and PostgreSQL, with a persistent volume per node. The same stack runs on a single Azure Linux VM, deployed manually: the VM was created in the Azure portal, Docker was installed, and the repository was cloned and started with docker compose up -d.

GitHub Actions runs the test suite on every push. Infrastructure provisioning and deployment to Azure are manual.

## Deep Dive: Engine Internals

### Concurrency Model (Java 21 Virtual Threads)

Outbound Raft RPCs run on a virtual-thread-per-task executor, so blocking gRPC calls do not tie up platform threads. Election and heartbeat scheduling use a separate scheduler. All Raft state changes happen under a single node monitor, and network calls are made outside that monitor. Database writes run on the RPC executor, so a slow database does not delay heartbeats.

### Leader Election

Each node starts as a follower with a randomized election timeout between 500ms and 800ms. Before incrementing its term, a candidate runs a Pre-Vote round to confirm it could win. Only a majority of pre-votes starts a real election.

Votes are tracked per peer in a set, so duplicate replies cannot inflate the count. Election round identifiers cause stale Pre-Vote and vote replies to be ignored. A node that has heard from a leader within the 400ms lease refuses to grant votes to higher terms.

Leaders send AppendEntries every 75ms. Heartbeats and replication use the same RPC.

### Log Replication and Commitment

The leader tracks nextIndex and matchIndex per peer. When a follower rejects an AppendEntries, the leader moves nextIndex back using the follower's conflict index and retries. Followers validate prevLogIndex and prevLogTerm, reject non-sequential entries before modifying their log, truncate conflicting suffixes, and append new entries.

The commit index advances to the highest index N where N is stored on a majority, and the entry at N has the leader's current term. A follower commits no further than the entries its latest AppendEntries verified.

On election, the leader appends a no-op entry in its new term. Committing it also commits earlier entries it holds, which is how a new leader catches up.

### Persistent State

RaftStateStore persists the current term and vote. It writes to a temporary file, forces it to disk, and atomically replaces the previous state file.
RaftLog is an append-only write-ahead log. Each record is a length-prefixed Protobuf LogEntry, forced to disk on append. On startup it recovers entries, truncates an incomplete final record, and rejects non-contiguous indexes.

### Client Ingestion and Reads

IngestPlayEvent is accepted only by the leader. The leader appends the event, waits up to two seconds for it to commit, and then returns accepted=true with the log index. If the node is not the leader, it returns accepted=false with a leader hint. If the commit is not confirmed in time, or leadership changes first, it returns accepted=false, and the client should retry with the same event_id.
GetPlayerStats is served by the leader from its state machine. Followers return FAILED_PRECONDITION with the leader's ID.

### NBA State Machine

PlayerStatsStateMachine applies committed entries in log order. It accumulates points, rebounds, and assists per (game_id, player_id). Events with blank IDs, negative values, or unspecified types are skipped deterministically on every node. Event IDs already applied are ignored, so a retried event is counted once. No-op entries carry no stats. A GAME_END event records the game as finished and carries no stats.

### PostgreSQL Persistence

The leader checks once per second for finished games it has not yet written. For each one, it writes that game's per-player totals in a single transaction:

game_id - NBA game identifier 
player_id - Player identifier 
points - Total points 
rebounds - Total rebounds 
assists - Total assists 
updated_at - Last update timestamp 

The composite primary key on (game_id, player_id) makes writes idempotent. A failed write is not recorded as flushed, so the next tick retries it.

## tree

```text
nba-telemetry-raft-engine/
├── .github/
│   └── workflows/
│       └── ci.yml                               # GitHub Actions: runs mvn test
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

NODE_ID- Unique Raft peer identifier ( node-1 )
PORT - TCP port the gRPC server binds to ( 50051 )
PEERS - Comma-separated peer addresses (node-2:50051,node-3:50051 )
RAFT_STATE_FILE - Path to the vote file (/data/raft-state.properties)
WAL_DIR - Directory for the replicated log  (/data/wal)
DB_URL - JDBC URL for PostgreSQL. If not set, finished games are not flushed (jdbc:postgresql://postgres:5432/nba_telemetry )
DB_USER - PostgreSQL user  ( nba_admin )
DB_PASS - PostgreSQL password ((set in compose) )


### Prerequisites

Java 21
Maven
Docker Engine and Docker Compose v2+
`grpcurl` (`brew install grpcurl`)

### Build

```bash
mvn clean package -DskipTests
```

### Start the cluster

```bash
docker compose build
docker compose up -d
docker compose ps
docker compose logs -f node-1 node-2 node-3
```

One node should become leader after a majority vote.

### Send events and check database

Send events to the leader. Ports are 50051 (node-1), 50052 (node-2), and 50053 (node-3). If a node is not the leader, the response includes a leaderHint, so send the request to that node instead. Each event_id must be unique, because a repeated ID is counted once.

Because the server does not expose gRPC reflection, pass the proto file to grpcurl with `-import-path` and `-proto`. Run these from the project root:

```bash
grpcurl -plaintext -import-path src/main/proto -proto telemetry.proto -d '{"event_id":"e1","game_id":"game-1","player_id":23,"event_type":"POINTS_SCORED","value":2,"timestamp_ms":1000}' localhost:50051 telemetry.RaftTelemetryService/IngestPlayEvent

grpcurl -plaintext -import-path src/main/proto -proto telemetry.proto '{"event_id":"end","game_id":"game-1","player_id":0,"event_type":"GAME_END","value":0,"timestamp_ms":2000}' localhost:50051 telemetry.RaftTelemetryService/IngestPlayEvent
```
check the table:

```bash
docker exec -it nba-postgres psql -U nba_admin -d nba_telemetry -c "SELECT * FROM player_game_stats ORDER BY game_id, player_id;"
```

To read live stats from the leader:

```bash
grpcurl -plaintext -import-path src/main/proto -proto telemetry.proto -d '{"game_id":"game-1","player_id":23}' \
  localhost:50051 telemetry.RaftTelemetryService/GetPlayerStats
```

### Failover

Find the current leader, stop it, and confirm a survivor takes over:

```bash
docker compose logs node-1 node-2 node-3 | grep "became LEADER" | tail -1
docker compose stop node-1 
docker compose start node-1
```

The restarted node should recover its term and vote from disk and rejoin as a follower without starting an election.

### Run the tests

```bash
mvn test
```

The suite runs three-node clusters in a single JVM with in-process peers. The PostgreSQL integration test uses Testcontainers, so Docker must be running. Randomized timeouts make some tests timing-sensitive, so run the suite several times before treating one green run as proof of stability.

### Tear down

```bash
docker compose down        
docker compose down -v     
```

## Azure Deployment 

The same Compose stack runs on one Ubuntu VM in Azure. The VM was created manually in the Azure portal in an region allowed by the student subscription policy.

Create an Ubuntu 24.04 VM (Standard_B2s or Standard_B1s) with SSH key login. Allow inbound TCP 22 and 50051 to 50053 only from your current IP address.
Install Docker and the Compose plugin, and install `git`.
Clone the repository on the VM and run `docker compose build` and `docker compose up -d`.
From a laptop, send an ingest and a stats read to the VM's public IP using `grpcurl` with the proto file, as in the local quickstart.
Deallocate the VM when not in use, and delete it when the project is finished.

Verified on a single VM: an ingest sent over the public IP was committed on the leader, and `GetPlayerStats` returned the expected points.

Limits of this deployment: all three nodes share one host, so it does not demonstrate fault isolation between machines. Postgres data lives on the VM's disk, and deleting the VM deletes the data. Provisioning is manual, and Terraform was considered and removed to keep the project focused.

---

## What was done

Three-node Java 21 Raft cluster
gRPC inter-node communication
Persistent term and vote metadata
Randomized leader election, heartbeats, Pre-Vote, and leader lease
Duplicate-vote protection and stale response filtering
Persistent Raft write-ahead log
AppendEntries log replication with conflict resolution
nextIndex and matchIndex tracking
Majority-based log commitment
Leader no-op on election
In-memory NBA statistics state machine
Leader-only play-by-play ingestion with commit confirmation
Committed-event survival after leader failure (tested)
PostgreSQL flush of finalized game statistics on GAME_END
PostgreSQL integration test with Testcontainers
End-to-end verification with grpcurl and psql, including restart
GitHub Actions CI pipeline running the test suite
Azure VM deployment of the Compose stack (manual, verified)
Check-quorum so partitioned leaders step down
Repeated-run stability validation of timing-sensitive tests
Load test with measured latency and throughput
Optional: GitHub Actions deploy step over SSH
```