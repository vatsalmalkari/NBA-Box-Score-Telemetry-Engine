package com.nba.engine.persistence;

import com.nba.engine.raft.PlayerStatsStateMachine.PlayerLine;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers(disabledWithoutDocker = true)
class JdbcGameStatsSinkIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>("postgres:16-alpine")
                    .withDatabaseName("nba_telemetry")
                    .withUsername("nba_admin")
                    .withPassword("testpass");

    private JdbcGameStatsSink sink;

    @BeforeEach
    void setUp() throws Exception {
        try (Connection conn = DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
             Statement stmt = conn.createStatement()) {
            stmt.execute("DROP TABLE IF EXISTS player_game_stats;");
        }

        // Constructor creates player_game_stats automatically
        sink = new JdbcGameStatsSink(
                POSTGRES.getJdbcUrl(),
                POSTGRES.getUsername(),
                POSTGRES.getPassword()
        );
    }

    @Test
    void upsertsSeparateRowsPerGameAndOverwritesOnConflict() throws Exception {
        sink.upsertGame("game-1", List.of(
                new PlayerLine(23, 2, 0, 0)
        ));

        sink.upsertGame("game-2", List.of(
                new PlayerLine(23, 3, 1, 0),
                new PlayerLine(6, 10, 4, 5)
        ));

        // Re-upserting game-2 for player 23 updates the existing row rather than inserting a duplicate
        sink.upsertGame("game-2", List.of(
                new PlayerLine(23, 5, 2, 1)
        ));

        // Empty list should be a safe no-op
        sink.upsertGame("game-3", List.of());

        try (Connection conn = DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT game_id, player_id, points, rebounds, assists " +
                     "FROM player_game_stats ORDER BY game_id, player_id");
             ResultSet rs = ps.executeQuery()) {

            assertTrue(rs.next(), "Expected row for game-1, player 23");
            assertEquals("game-1", rs.getString("game_id"));
            assertEquals(23, rs.getInt("player_id"));
            assertEquals(2, rs.getInt("points"));
            assertEquals(0, rs.getInt("rebounds"));
            assertEquals(0, rs.getInt("assists"));

            assertTrue(rs.next(), "Expected row for game-2, player 6");
            assertEquals("game-2", rs.getString("game_id"));
            assertEquals(6, rs.getInt("player_id"));
            assertEquals(10, rs.getInt("points"));
            assertEquals(4, rs.getInt("rebounds"));
            assertEquals(5, rs.getInt("assists"));

            assertTrue(rs.next(), "Expected updated row for game-2, player 23");
            assertEquals("game-2", rs.getString("game_id"));
            assertEquals(23, rs.getInt("player_id"));
            assertEquals(5, rs.getInt("points"));
            assertEquals(2, rs.getInt("rebounds"));
            assertEquals(1, rs.getInt("assists"));

            assertFalse(rs.next(), "Expected exactly 3 rows total (and none for empty game-3)");
        }
    }
}
