package com.nba.engine.raft;

import com.nba.engine.grpc.EventType;
import com.nba.engine.grpc.LogEntry;
import com.nba.engine.grpc.PlayEvent;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
public class PlayerStatsStateMachine {

    public record Line(int points, int rebounds, int assists) {}

    public record PlayerLine(int playerId, int points, int rebounds, int assists) {}

    private record PlayerKey(String gameId, int playerId) {}

    private static final class Totals {
        int points;
        int rebounds;
        int assists;
    }

    private final Map<PlayerKey, Totals> totals = new HashMap<>();

    // Event IDs already counted. Makes client retries idempotent.
    private final Set<String> appliedEventIds = new HashSet<>();

    // Games whose GAME_END event has been committed.
    private final Set<String> finishedGames = new HashSet<>();

    public void apply(LogEntry entry) {
        if (!entry.hasEvent()) {
            return; 
        }

        PlayEvent event = entry.getEvent();

        if (event.getEventId().isBlank() || event.getValue() < 0) {
            System.out.println("Skipped invalid event at index " + entry.getIndex());
            return;
        }

        if (event.getEventType() == EventType.EVENT_TYPE_UNSPECIFIED
                || event.getEventType() == EventType.UNRECOGNIZED) {
            return;
        }

        if (!appliedEventIds.add(event.getEventId())) {
            return; 
        }

        if (event.getEventType() == EventType.GAME_END) {
            finishedGames.add(event.getGameId());
            return;
        }

        Totals t = totals.computeIfAbsent(
                new PlayerKey(event.getGameId(), event.getPlayerId()),
                k -> new Totals());

        switch (event.getEventType()) {
            case POINTS_SCORED -> t.points += event.getValue();
            case REBOUND -> t.rebounds += event.getValue();
            case ASSIST -> t.assists += event.getValue();
            default -> { }
        }
    }

    public Line get(String gameId, int playerId) {
        Totals t = totals.get(new PlayerKey(gameId, playerId));
        if(t == null) {
            return new Line(0, 0, 0);
        }
        else{
            return new Line(t.points, t.rebounds, t.assists);
        }
    }

    public Set<String> finishedGames() {
        return new HashSet<>(finishedGames);
    }

    public List<PlayerLine> snapshot(String gameId) {
        List<PlayerLine> rows = new ArrayList<>();
        for (Map.Entry<PlayerKey, Totals> e : totals.entrySet()) {
            if (e.getKey().gameId().equals(gameId)) {
                Totals t = e.getValue();
                rows.add(new PlayerLine(e.getKey().playerId(), t.points, t.rebounds, t.assists));
            }
        }
        rows.sort((a, b) -> Integer.compare(a.playerId(), b.playerId()));
        return rows;
    }
}