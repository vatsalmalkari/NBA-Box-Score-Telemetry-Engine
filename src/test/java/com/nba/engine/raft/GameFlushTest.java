package com.nba.engine.raft;

import com.nba.engine.grpc.EventType;
import com.nba.engine.grpc.PlayEvent;
import com.nba.engine.raft.PlayerStatsStateMachine.PlayerLine;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class GameFlushTest {

    @TempDir
    Path tempDir;

    private RaftNode node;
    private RaftLog log;

    private final Map<String, List<PlayerLine>> written = new ConcurrentHashMap<>();
    private final AtomicInteger writes = new AtomicInteger();

    @AfterEach
    void tearDown() throws Exception {
        if (node != null){
            node.shutdown();
        }
        if (log != null) {
            log.close();
        }
    }

    @Test
    void leaderFlushesFinishedGameOnce() throws Exception {
        log = new RaftLog(tempDir.resolve("n.wal"));
        node = new RaftNode("node-1", List.of(), new RaftStateStore(tempDir.resolve("n.properties").toString()), log);

        node.setGameStatsSink((gameId, rows) -> {
            writes.incrementAndGet();
            written.put(gameId, rows);
        });
        node.start();

        long deadline = System.currentTimeMillis() + 5_000;
        while (node.leaderTermIfLeader().isEmpty()) {
            assertTrue(System.currentTimeMillis() < deadline, "no leader elected");
            Thread.sleep(10);
        }

        node.ingest(event("e1", EventType.POINTS_SCORED, 2));
        node.ingest(event("e2", EventType.REBOUND, 5));
        node.ingest(event("end", EventType.GAME_END, 0));

        deadline = System.currentTimeMillis() + 5_000;
        while (!written.containsKey("game-1")) {
            assertTrue(System.currentTimeMillis() < deadline, "game-1 was never flushed");
            Thread.sleep(10);
        }

        Thread.sleep(2_500);
        assertEquals(1, writes.get(), "finished game was written more than once");

        List<PlayerLine> rows = written.get("game-1");
        assertEquals(1, rows.size());
        assertEquals(23, rows.get(0).playerId());
        assertEquals(2, rows.get(0).points());
        assertEquals(0, rows.get(0).assists());
    }

    private static PlayEvent event(String id, EventType type, int value) {
        return PlayEvent.newBuilder().setEventId(id).setGameId("game-1").setPlayerId(type == EventType.GAME_END ? 0 : 23).setEventType(type).setValue(value).setTimestampMs(1000).build();
    }
}