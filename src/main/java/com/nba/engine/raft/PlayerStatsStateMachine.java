package com.nba.engine.raft;

import com.nba.engine.grpc.EventType;
import com.nba.engine.grpc.LogEntry;
import com.nba.engine.grpc.PlayEvent;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

public class PlayerStatsStateMachine {

    public record Line(int points, int rebounds, int assists) {}

    private record PlayerKey(String gameId, int playerId) {}

    private static final class Totals {
        int points;
        int rebounds;
        int assists;
    }

    private final Map<PlayerKey, Totals> totals = new HashMap<>();

    // Event IDs already counted. Makes client retries idempotent.
    // Grows without bound; bound it per game once games are flushed.
    private final Set<String> appliedEventIds = new HashSet<>();

    public void apply(LogEntry entry) {
        if (!entry.hasEvent()) {
            return; // no-op entry carries no stats
        }

        PlayEvent event = entry.getEvent();

        // Validation is deterministic, so every node skips the same entries.
        if (event.getEventId().isBlank() || event.getValue() < 0) {
            System.out.println("Skipped invalid event at index " + entry.getIndex());
            return;
        }

        if (event.getEventType() == EventType.EVENT_TYPE_UNSPECIFIED
                || event.getEventType() == EventType.UNRECOGNIZED) {
            return;
        }

        if (!appliedEventIds.add(event.getEventId())) {
            return; // duplicate retry, already counted
        }

        Totals t = totals.computeIfAbsent(
                new PlayerKey(event.getGameId(), event.getPlayerId()),
                k -> new Totals());

        switch (event.getEventType()) {
            case POINTS_SCORED -> t.points += event.getValue();
            case REBOUND -> t.rebounds += event.getValue();
            case ASSIST -> t.assists += event.getValue();
            default -> {}
        }
    }

    public Line get(String gameId, int playerId) {
        Totals t = totals.get(new PlayerKey(gameId, playerId));
        if (t == null) {
            return new Line(0, 0, 0);
        }
        else {
            return new Line(t.points, t.rebounds, t.assists);
        }
    }
}