package com.nba.engine.grpc;

import com.nba.engine.raft.RaftLog;
import com.nba.engine.raft.RaftNode;
import com.nba.engine.raft.RaftStateStore;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class GetPlayerStatsTest {

    @TempDir
    Path tempDir;

    private RaftNode node;
    private RaftLog log;

    private static class Capture implements StreamObserver<PlayerBoxScore> {
        final AtomicReference<PlayerBoxScore> value = new AtomicReference<>();
        final AtomicReference<Throwable> error = new AtomicReference<>();

        @Override public void onNext(PlayerBoxScore v) { value.set(v); }
        @Override public void onError(Throwable t) { error.set(t); }
        @Override public void onCompleted() { }
    }

    private void build(String id) throws Exception {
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

    private static PlayEvent event(String id, EventType type, int value) {
        return PlayEvent.newBuilder().setEventId(id).setGameId("game-1").setPlayerId(23).setEventType(type).setValue(value).setTimestampMs(1000).build();
    }

    @Test
    void leaderReturnsCommittedTotals() throws Exception {
        build("node-1");
        node.start();
        awaitLeader();

        var service = new TelemetryServiceImpl("node-1", node);
        service.ingestPlayEvent(event("e1", EventType.POINTS_SCORED, 2), ignored());
        service.ingestPlayEvent(event("e2", EventType.REBOUND, 5), ignored());
        service.ingestPlayEvent(event("e3", EventType.ASSIST, 3), ignored());

        Capture capture = new Capture();
        service.getPlayerStats(PlayerQuery.newBuilder().setGameId("game-1").setPlayerId(23).build(), capture);

        assertNull(capture.error.get(), "leader returned an error");
        PlayerBoxScore box = capture.value.get();
        assertEquals(2, box.getPoints());
        assertEquals(5, box.getRebounds());
        assertEquals(3, box.getAssists());
    }

    @Test
    void followerReturnsFailedPrecondition() throws Exception {
        build("node-2"); // never started, so it stays a follower

        var service = new TelemetryServiceImpl("node-2", node);
        Capture capture = new Capture();
        service.getPlayerStats(PlayerQuery.newBuilder().setGameId("game-1").setPlayerId(23).build(), capture);

        assertNotNull(capture.error.get(), "follower answered a read");
        
        assertEquals(Status.Code.FAILED_PRECONDITION,((StatusRuntimeException) capture.error.get()).getStatus().getCode());
    }

    private void awaitLeader() throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5_000;
        while (node.leaderTermIfLeader().isEmpty()) {
            if (System.currentTimeMillis() > deadline) {
                fail("no leader elected");
            }
            Thread.sleep(10);
        }
    }

    private static StreamObserver<IngestAck> ignored() {
        return new StreamObserver<>() {
            @Override public void onNext(IngestAck v) { }
            @Override public void onError(Throwable t) { throw new AssertionError(t); }
            @Override public void onCompleted() { }
        };
    }
}