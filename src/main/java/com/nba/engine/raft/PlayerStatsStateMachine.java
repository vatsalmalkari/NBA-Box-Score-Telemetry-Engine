package com.nba.engine.raft;

import com.nba.engine.grpc.LogEntry;
import com.nba.engine.grpc.PlayEvent;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

public class PlayerStatsStateMachine {

    public record Line(int points, int rebounds, int assists) {}

    private static class Totals {
        int points;
        int rebounds;
        int assists;
    }

    private final Map<String, Totals> totals = new HashMap<>();

    // Makes retries idempotent. Grows without bound; fine for now.
    private final Set<String> appliedEventIds = new HashSet<>();

    public void apply(LogEntry entry) {
        if (!entry.hasEvent()) {
            return; // no-op entries carry no stats
        }

        PlayEvent event = entry.getEvent();

        if (!appliedEventIds.add(event.getEventId())) {
            return; // already applied this event
        }

        Totals t = totals.computeIfAbsent(
                key(event.getGameId(), event.getPlayerId()), k -> new Totals());

        switch (event.getEventType()) {
            case POINTS_SCORED -> t.points += event.getValue();
            case REBOUND -> t.rebounds += event.getValue();
            case ASSIST -> t.assists += event.getValue();
            default -> { }
        }
    }

    public Line get(String gameId, int playerId) {
        Totals t = totals.get(key(gameId, playerId));
        if(t == null) {
            return new Line(0, 0, 0);
        }
        else {
            return new Line(t.points, t.rebounds, t.assists);
        }
    }

    private static String key(String gameId, int playerId) {
        return gameId + ":" + playerId;
    }
}