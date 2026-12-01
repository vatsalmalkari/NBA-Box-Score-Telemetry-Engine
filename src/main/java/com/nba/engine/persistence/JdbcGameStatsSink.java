package com.nba.engine.persistence;

import com.nba.engine.raft.GameStatsSink;
import com.nba.engine.raft.PlayerStatsStateMachine.PlayerLine;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

public class JdbcGameStatsSink implements GameStatsSink {

    private static final String CREATE_TABLE = """
            CREATE TABLE IF NOT EXISTS player_game_stats (
                game_id    TEXT        NOT NULL,
                player_id  INTEGER     NOT NULL,
                points     INTEGER     NOT NULL,
                rebounds   INTEGER     NOT NULL,
                assists    INTEGER     NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (game_id, player_id)
            )
            """;

    private static final String UPSERT = """
            INSERT INTO player_game_stats (game_id, player_id, points, rebounds, assists, updated_at)
            VALUES (?, ?, ?, ?, ?, now())
            ON CONFLICT (game_id, player_id) DO UPDATE SET
                points = EXCLUDED.points,
                rebounds = EXCLUDED.rebounds,
                assists = EXCLUDED.assists,
                updated_at = now()
            """;

    private final String url;
    private final String user;
    private final String password;

    public JdbcGameStatsSink(String url, String user, String password) throws SQLException {
        this.url = url;
        this.user = user;
        this.password = password;

        try (Connection c = connect();
             Statement s = c.createStatement()) {
            s.execute(CREATE_TABLE);
        }
        catch (SQLException e) {
            throw new SQLException("Failed to create table player_game_stats", e);
        }
    }

    @Override
    public void upsertGame(String gameId, List<PlayerLine> rows) throws SQLException {
        if (rows.isEmpty()) {
            return;
        }

        try (Connection c = connect()) {
            c.setAutoCommit(false);

            try (PreparedStatement ps = c.prepareStatement(UPSERT)) {
                for (PlayerLine r : rows) {
                    ps.setString(1, gameId);
                    ps.setInt(2, r.playerId());
                    ps.setInt(3, r.points());
                    ps.setInt(4, r.rebounds());
                    ps.setInt(5, r.assists());
                    ps.addBatch();
                }
                ps.executeBatch();
            }

            c.commit();
        }
    }

    private Connection connect() throws SQLException {
        return DriverManager.getConnection(url, user, password);
    }
}