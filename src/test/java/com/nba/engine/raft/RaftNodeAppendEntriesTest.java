
package com.nba.engine.raft;

import com.nba.engine.grpc.AppendRequest;
import com.nba.engine.grpc.AppendResponse;
import com.nba.engine.grpc.EventType;
import com.nba.engine.grpc.LogEntry;
import com.nba.engine.grpc.PlayEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class RaftNodeAppendEntriesTest {

    @TempDir
    Path tempDir;

    private static class NodeFixture implements AutoCloseable {
        final RaftLog log;
        final RaftNode node;

        NodeFixture(Path directory) throws IOException {
            log = new RaftLog(directory.resolve("raft-log.wal"));

            RaftStateStore stateStore = new RaftStateStore(
                    directory.resolve("state.properties").toString()
            );

            node = new RaftNode(
                    "node-2",
                    List.of(),
                    stateStore,
                    log
            );
        }

        @Override
        public void close() throws IOException {
            node.shutdown();
            log.close();
        }
    }

    private LogEntry entry(long index, long term) {
        PlayEvent event = PlayEvent.newBuilder()
                .setEventId("event-" + index)
                .setGameId("game-1")
                .setPlayerId(23)
                .setEventType(EventType.POINTS_SCORED)
                .setValue(2)
                .setTimestampMs(1000 + index)
                .build();

        return LogEntry.newBuilder()
                .setIndex(index)
                .setTerm(term)
                .setEvent(event)
                .build();
    }

    private AppendRequest request(
            long term,
            long prevIndex,
            long prevTerm,
            long leaderCommit,
            LogEntry... entries
    ) {
        return AppendRequest.newBuilder()
                .setTerm(term)
                .setLeaderId("node-1")
                .setPrevLogIndex(prevIndex)
                .setPrevLogTerm(prevTerm)
                .setLeaderCommit(leaderCommit)
                .addAllEntries(List.of(entries))
                .build();
    }

    @Test
    void acceptsValidHeartbeat() throws Exception {
        try (NodeFixture fixture = new NodeFixture(tempDir)) {
            AppendResponse response = fixture.node.handleAppendEntries(
                    request(1, 0, 0, 0)
            );

            assertTrue(response.getSuccess());
            assertEquals(1, response.getTerm());
            assertEquals("node-1", fixture.node.getLeaderId());
        }
    }

    @Test
    void rejectsStaleTerm() throws Exception {
        try (NodeFixture fixture = new NodeFixture(tempDir)) {
            fixture.node.handleAppendEntries(request(2, 0, 0, 0));

            AppendResponse response = fixture.node.handleAppendEntries(
                    request(1, 0, 0, 0)
            );

            assertFalse(response.getSuccess());
            assertEquals(2, response.getTerm());
        }
    }

    @Test
    void rejectsPreviousLogTermMismatchWithConflictInformation()
            throws Exception {
        try (NodeFixture fixture = new NodeFixture(tempDir)) {
            fixture.log.append(entry(1, 1));
            fixture.log.append(entry(2, 2));
            fixture.log.append(entry(3, 2));

            AppendResponse response = fixture.node.handleAppendEntries(
                    request(3, 2, 1, 0)
            );

            assertFalse(response.getSuccess());
            assertEquals(2, response.getConflictIndex());
            assertEquals(2, response.getConflictTerm());
            assertEquals(3, fixture.log.lastIndex());
        }
    }

    @Test
    void appendsNewEntriesToFollowerLog() throws Exception {
        try (NodeFixture fixture = new NodeFixture(tempDir)) {
            AppendResponse response = fixture.node.handleAppendEntries(
                    request(1, 0, 0, 0, entry(1, 1), entry(2, 1))
            );

            assertTrue(response.getSuccess());
            assertEquals(2, fixture.log.lastIndex());
            assertEquals(
                    "event-1",
                    fixture.log.getEntry(1).orElseThrow()
                            .getEvent().getEventId()
            );
            assertEquals(
                    "event-2",
                    fixture.log.getEntry(2).orElseThrow()
                            .getEvent().getEventId()
            );
        }
    }

    @Test
    void replacesConflictingLogSuffix() throws Exception {
        try (NodeFixture fixture = new NodeFixture(tempDir)) {
            fixture.log.append(entry(1, 1));
            fixture.log.append(entry(2, 1));
            fixture.log.append(entry(3, 2));

            AppendResponse response = fixture.node.handleAppendEntries(
                    request(3, 1, 1, 0, entry(2, 3), entry(3, 3))
            );

            assertTrue(response.getSuccess());
            assertEquals(3, fixture.log.lastIndex());
            assertEquals(3, fixture.log.termAt(2));
            assertEquals(3, fixture.log.termAt(3));
        }
    }

    @Test
    void rejectsNonSequentialEntriesWithoutModifyingLog()
            throws Exception {
        try (NodeFixture fixture = new NodeFixture(tempDir)) {
            fixture.log.append(entry(1, 1));

            AppendResponse response = fixture.node.handleAppendEntries(
                    request(2, 1, 1, 0, entry(3, 2))
            );

            assertFalse(response.getSuccess());
            assertEquals(1, fixture.log.lastIndex());
            assertEquals(1, fixture.log.termAt(1));
        }
    }

    @Test
    void advancesCommitIndexButNeverBeyondLocalLog()
            throws Exception {
        try (NodeFixture fixture = new NodeFixture(tempDir)) {
            fixture.node.handleAppendEntries(
                    request(1, 0, 0, 100, entry(1, 1), entry(2, 1))
            );

            assertEquals(2, fixture.node.getCommitIndex());
        }
    }
}
