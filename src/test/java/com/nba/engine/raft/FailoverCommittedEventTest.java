package com.nba.engine.raft;

import com.nba.engine.grpc.AppendRequest;
import com.nba.engine.grpc.AppendResponse;
import com.nba.engine.grpc.EventType;
import com.nba.engine.grpc.PeerClient;
import com.nba.engine.grpc.PlayEvent;
import com.nba.engine.grpc.VoteRequest;
import com.nba.engine.grpc.VoteResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

class FailoverCommittedEventTest {

    @TempDir
    Path tempDir;

    private static final List<String> IDS = List.of("node-1", "node-2", "node-3");

    private final Map<String, RaftNode> nodes = new HashMap<>();
    private final Map<String, RaftLog> logs = new HashMap<>();
    private final Set<String> isolated = ConcurrentHashMap.newKeySet();

    static class Peer extends PeerClient {
        final String sourceId;
        final String targetId;
        private final Set<String> isolated;
        private volatile RaftNode target;

        Peer(String sourceId, String targetId, Set<String> isolated) {
            super(targetId + ":50051");
            this.sourceId = sourceId;
            this.targetId = targetId;
            this.isolated = isolated;
        }

        void connect(RaftNode node) {
            this.target = node;
        }

        private RaftNode reach() {
            if (isolated.contains(sourceId) || isolated.contains(targetId)) {
                throw new RuntimeException("UNAVAILABLE: link " + sourceId + "->" + targetId + " is cut");
            }
            return target;
        }

        @Override
        public VoteResponse requestVote(VoteRequest request) {
            return reach().handleVoteRequest(request);
        }

        @Override
        public VoteResponse preVote(VoteRequest request) {
            return reach().handlePreVote(request);
        }

        @Override
        public AppendResponse appendEntries(AppendRequest request) {
            return reach().handleAppendEntries(request);
        }
    }

    @AfterEach
    void tearDown() throws IOException {
        for (RaftNode node : nodes.values()) {
            node.shutdown();
        }
        for (RaftLog log : logs.values()) {
            log.close();
        }
    }

    @Test
    void committedEventSurvivesLeaderFailureAndIsAppliedOnce() throws Exception {
        buildAndStart();

        String oldId = awaitLeader(5_000, Set.of());
        assertNotNull(oldId, "no initial leader");
        RaftNode oldLeader = nodes.get(oldId);
        long oldTerm = oldLeader.getCurrentTerm();

        RaftNode.IngestResult first = oldLeader.ingest(event("e1"));
        assertTrue(first.accepted(), "initial leader rejected ingest");
        final long firstIndex = first.index();

        awaitTrue(() -> oldLeader.getCommitIndex() >= firstIndex, 3_000, "e1 never committed on the original leader");

        isolated.add(oldId);
        oldLeader.shutdown();

        String newId = awaitLeader(3_000, Set.of(oldId));
        assertNotNull(newId, "no new leader after " + oldId + " was killed");
        RaftNode newLeader = nodes.get(newId);
        assertTrue(newLeader.getCurrentTerm() > oldTerm, "new leader term did not increase");

        assertEquals("e1", logs.get(newId).getEntry(firstIndex).orElseThrow(() -> new AssertionError("committed entry missing on new leader")).getEvent().getEventId());

        awaitTrue(() -> newLeader.leaderStats("game-1", 23).map(line -> line.points() == 2).orElse(false), 3_000, "new leader never applied the committed event");

        RaftNode.IngestResult retry = newLeader.ingest(event("e1"));
        assertTrue(retry.accepted(), "new leader rejected retry");
        final long retryIndex = retry.index();

        awaitTrue(() -> newLeader.getCommitIndex() >= retryIndex, 3_000, "retry of e1 never committed on the new leader");

        assertEquals(2, newLeader.leaderStats("game-1", 23).orElseThrow().points(), "event e1 was applied more than once after failover");
    }

    private void buildAndStart() throws IOException {
        Map<String, List<Peer>> peersById = new HashMap<>();
        List<Peer> allPeers = new ArrayList<>();

        for (String id : IDS) {
            List<Peer> peers = new ArrayList<>();
            for (String other : IDS) {
                if (!other.equals(id)) {
                    Peer peer = new Peer(id, other, isolated);
                    peers.add(peer);
                    allPeers.add(peer);
                }
            }
            peersById.put(id, peers);
        }

        for (String id : IDS) {
            RaftLog log = new RaftLog(tempDir.resolve(id + ".wal"));
            RaftStateStore store = new RaftStateStore(tempDir.resolve(id + ".properties").toString());

            logs.put(id, log);
            nodes.put(id, new RaftNode(id, new ArrayList<PeerClient>(peersById.get(id)), store, log));
        }

        for (Peer peer : allPeers) {
            peer.connect(nodes.get(peer.targetId));
        }

        for (RaftNode node : nodes.values()) {
            node.start();
        }
    }

    private String awaitLeader(long timeoutMs, Set<String> excluded) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            for (String id : IDS) {
                if (excluded.contains(id) || isolated.contains(id)) {
                    continue;
                }
                if (nodes.get(id).leaderTermIfLeader().isPresent()) {
                    return id;
                }
            }
            Thread.sleep(10);
        }
        return null;
    }

    private void awaitTrue(BooleanSupplier condition, long timeoutMs, String message)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(10);
        }
        fail(message);
    }

    private static PlayEvent event(String eventId) {
        return PlayEvent.newBuilder().setEventId(eventId).setGameId("game-1").setPlayerId(23).setEventType(EventType.POINTS_SCORED).setValue(2).setTimestampMs(1000).build();
    }
}