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

class LeaderReplicationTest {

    @TempDir
    Path tempDir;

    private static final List<String> IDS = List.of("node-1", "node-2", "node-3");

    private final Map<String, RaftNode> nodes = new HashMap<>();
    private final Map<String, RaftLog> logs = new HashMap<>();

    // Node IDs whose links are cut. A call fails if either end is in this set.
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
    void committedEventIsOnMajorityAndAppliedOnce() throws Exception {
        buildAndStart();

        String leaderId = awaitLeader(5_000);
        assertNotNull(leaderId, "no leader elected");
        RaftNode leader = nodes.get(leaderId);

        RaftNode.IngestResult first = leader.ingest(event("e1"));
        assertTrue(first.accepted(), "leader rejected ingest");
        final long firstIndex = first.index();

        awaitTrue(() -> leader.getCommitIndex() >= firstIndex,
                3_000, "event e1 never committed");

        long holders = logs.values().stream()
                .filter(log -> log.lastIndex() >= firstIndex)
                .count();
        assertTrue(holders >= 2,
                "committed event stored on only " + holders + " node(s)");

        // A client retry of the same event is logged again but applied once.
        RaftNode.IngestResult retry = leader.ingest(event("e1"));
        assertTrue(retry.accepted(), "leader rejected retry");
        final long retryIndex = retry.index();

        awaitTrue(() -> leader.getCommitIndex() >= retryIndex,3_000, "retry of e1 never committed");

        assertEquals(2, leader.stats("game-1", 23).points(),"event e1 was applied more than once");
    }

    @Test
    void eventNeedsMajorityToCommitAndCommitsWhenOneFollowerReturns() throws Exception {
        buildAndStart();

        String leaderId = awaitLeader(5_000);
        assertNotNull(leaderId, "no leader elected");
        RaftNode leader = nodes.get(leaderId);

        List<String> followers = IDS.stream().filter(id -> !id.equals(leaderId)).toList();
        String followerA = followers.get(0);
        String followerB = followers.get(1);

        long termBefore = leader.getCurrentTerm();

        // Cut both followers off. The leader alone is 1 of 3 replicas.
        isolated.add(followerA);
        isolated.add(followerB);

        RaftNode.IngestResult result = leader.ingest(event("e-majority"));
        assertTrue(result.accepted(), "leader rejected ingest");
        final long index = result.index();

        // Give replication several rounds to prove the entry is not committed.
        Thread.sleep(1_000);

        assertTrue(leader.getCommitIndex() < index, "entry committed with only the leader holding it (commitIndex=" + leader.getCommitIndex() + ", index=" + index + ")");
       
        assertEquals(0, leader.stats("game-1", 23).points(), "uncommitted event was applied to stats");
      
        assertEquals(0, logs.get(followerA).lastIndex(), followerA + " received an entry while isolated");
        
        assertEquals(RaftRole.LEADER, leader.getRole(), "leader stepped down while isolated");
        
        assertEquals(termBefore, leader.getCurrentTerm(),"term changed while leader was isolated from majority");

        // Restore one follower. Two of three replicas now hold the entry.
        isolated.remove(followerA);

        awaitTrue(() -> leader.getCommitIndex() >= index, 3_000, "entry did not commit after " + followerA + " returned");

        assertTrue(logs.get(followerA).lastIndex() >= index, followerA + " did not receive the entry after returning");
       
        assertEquals(0, logs.get(followerB).lastIndex(), followerB + " is still isolated but received an entry");
        
        assertEquals(2, leader.stats("game-1", 23).points(), "committed event was not applied to stats");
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
            RaftStateStore store = new RaftStateStore(
                    tempDir.resolve(id + ".properties").toString());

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

    private String awaitLeader(long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            for (Map.Entry<String, RaftNode> e : nodes.entrySet()) {
                if (e.getValue().leaderTermIfLeader().isPresent()) {
                    return e.getKey();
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