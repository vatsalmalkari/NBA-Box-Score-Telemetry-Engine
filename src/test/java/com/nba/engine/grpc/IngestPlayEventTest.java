package com.nba.engine.grpc;

import com.nba.engine.raft.RaftLog;
import com.nba.engine.raft.RaftNode;
import com.nba.engine.raft.RaftStateStore;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class IngestPlayEventTest {

    @TempDir
    Path tempDir;

    private RaftNode node;
    private RaftLog log;

    private static class Capture implements StreamObserver<IngestAck> {
        IngestAck value;

        @Override public void onNext(IngestAck v) { value = v; }
        @Override public void onError(Throwable t) { throw new AssertionError(t); }
        @Override public void onCompleted() { }
    }

    private void buildSingleNode(String id) throws Exception {
        log = new RaftLog(tempDir.resolve(id + ".wal"));
        node = new RaftNode(id, List.of(), new RaftStateStore(tempDir.resolve(id + ".properties").toString()), log);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (node != null){
            node.shutdown();
        }
        if (log != null){
            log.close();
        }
    }

    private static PlayEvent event(String id) {
        return PlayEvent.newBuilder().setEventId(id).setGameId("game-1").setPlayerId(23).setEventType(EventType.POINTS_SCORED).setValue(2).setTimestampMs(1000).build();
    }

    @Test
    void leaderAcceptsAndWaitsForCommit() throws Exception {
        buildSingleNode("node-1");
        node.start();

        long deadline = System.currentTimeMillis() + 5_000;
        while (node.leaderTermIfLeader().isEmpty()) {
            assertTrue(System.currentTimeMillis() < deadline, "no leader elected");
            Thread.sleep(10);
        }

        var service = new TelemetryServiceImpl("node-1", node);
        Capture capture = new Capture();
        service.ingestPlayEvent(event("e1"), capture);

        assertTrue(capture.value.getAccepted(), "leader rejected a valid event");
        assertEquals(2, capture.value.getLogIndex());
        assertEquals("node-1", capture.value.getLeaderHint());
        assertEquals(2, node.stats("game-1", 23).points(),"accepted event was not applied");
    }

    @Test
    void followerRejectsWithoutAppending() throws Exception {
        buildSingleNode("node-2"); // never started, so it stays a follower

        var service = new TelemetryServiceImpl("node-2", node);
        Capture capture = new Capture();
        service.ingestPlayEvent(event("e1"), capture);

        assertFalse(capture.value.getAccepted(), "follower accepted an event");
        assertEquals("", capture.value.getLeaderHint());
        assertEquals(0, log.lastIndex(), "follower appended an event");
    }

    @Test
    void blankEventIdIsRejected() throws Exception {
        buildSingleNode("node-3");

        var service = new TelemetryServiceImpl("node-3", node);
        Capture capture = new Capture();
        service.ingestPlayEvent(PlayEvent.newBuilder().setGameId("game-1").build(), capture);

        assertFalse(capture.value.getAccepted());
        assertEquals(0, log.lastIndex());
    }
}