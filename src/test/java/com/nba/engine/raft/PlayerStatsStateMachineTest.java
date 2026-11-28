package com.nba.engine.raft;

import com.nba.engine.grpc.EventType;
import com.nba.engine.grpc.LogEntry;
import com.nba.engine.grpc.PlayEvent;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class PlayerStatsStateMachineTest {

    private static LogEntry entry(long index, String eventId, String gameId, int playerId, EventType type, int value) {
        return LogEntry.newBuilder().setIndex(index).setTerm(1).setEvent(PlayEvent.newBuilder().setEventId(eventId).
        setGameId(gameId).setPlayerId(playerId).setEventType(type).setValue(value).setTimestampMs(1000 + index).build()).build();
    }

    @Test
    void accumulatesPointsReboundsAndAssists() {
        var sm = new PlayerStatsStateMachine();
        sm.apply(entry(1, "a", "g1", 23, EventType.POINTS_SCORED, 2));
        sm.apply(entry(2, "b", "g1", 23, EventType.POINTS_SCORED, 3));
        sm.apply(entry(3, "c", "g1", 23, EventType.REBOUND, 1));
        sm.apply(entry(4, "d", "g1", 23, EventType.ASSIST, 4));

        var line = sm.get("g1", 23);
        assertEquals(5, line.points());
        assertEquals(1, line.rebounds());
        assertEquals(4, line.assists());
    }

    @Test
    void duplicateEventIdCountsOnce() {
        var sm = new PlayerStatsStateMachine();
        sm.apply(entry(1, "same", "g1", 23, EventType.POINTS_SCORED, 2));
        sm.apply(entry(2, "same", "g1", 23, EventType.POINTS_SCORED, 2));

        assertEquals(2, sm.get("g1", 23).points());
    }

    @Test
    void separatesPlayersAndGames() {
        var sm = new PlayerStatsStateMachine();
        sm.apply(entry(1, "a", "g1", 23, EventType.POINTS_SCORED, 2));
        sm.apply(entry(2, "b", "g1", 7, EventType.POINTS_SCORED, 3));
        sm.apply(entry(3, "c", "g2", 23, EventType.POINTS_SCORED, 5));

        assertEquals(2, sm.get("g1", 23).points());
        assertEquals(3, sm.get("g1", 7).points());
        assertEquals(5, sm.get("g2", 23).points());
    }

    @Test
    void ignoresNoOpInvalidAndUnspecifiedEvents() {
        var sm = new PlayerStatsStateMachine();

        sm.apply(LogEntry.newBuilder().setIndex(1).setTerm(1).build());
        sm.apply(entry(2, "", "g1", 23, EventType.POINTS_SCORED, 2));
        sm.apply(entry(3, "neg", "g1", 23, EventType.POINTS_SCORED, -2));
        sm.apply(entry(4, "u", "g1", 23, EventType.EVENT_TYPE_UNSPECIFIED, 2));

        assertEquals(0, sm.get("g1", 23).points());
        assertEquals(0, sm.get("g1", 23).rebounds());
    }

    @Test
    void unknownPlayerReturnsZeroLine() {
        var sm = new PlayerStatsStateMachine();
        assertEquals(0, sm.get("nope", 99).points());
    }
}