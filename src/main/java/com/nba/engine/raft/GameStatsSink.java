package com.nba.engine.raft;

import java.util.List;

public interface GameStatsSink {
    void upsertGame(String gameId, List<PlayerStatsStateMachine.PlayerLine> rows) throws Exception;
}