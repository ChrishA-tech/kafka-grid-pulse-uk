package gridpulse;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class PulseConsumerTest {
    private static final String START = "2026-12-08T12:00:00+00:00";
    @TempDir Path temp;

    private ConsumerRecord<byte[], byte[]> reading(long offset, int minute, int forecast, String actual) {
        return record(offset, """
            {"version":1,"source":"https://api.carbonintensity.org.uk/intensity",
             "from":"%s","to":"2026-12-08T12:30:00+00:00",
             "fetched_at":"2026-12-08T13:%02d:00+00:00","forecast":%d,"actual":%s}
            """.formatted(START, minute, forecast, actual));
    }

    private ConsumerRecord<byte[], byte[]> record(long offset, String value) {
        return new ConsumerRecord<>("test", 0, offset, START.getBytes(StandardCharsets.UTF_8),
                value.getBytes(StandardCharsets.UTF_8));
    }

    @Test void replayAndOlderReadingsDoNotUndoTheLatestValues() throws SQLException {
        try (var db = PulseConsumer.open(":memory:")) {
            PulseConsumer.persistThenCommit(db, reading(0, 2, 140, "150"), () -> {});
            PulseConsumer.persistThenCommit(db, reading(1, 3, 151, "null"), () -> {});
            PulseConsumer.persistThenCommit(db, reading(0, 2, 140, "150"), () -> {});
            try (var sql = db.createStatement(); var row = sql.executeQuery("SELECT forecast, actual FROM intervals")) {
                assertTrue(row.next());
                assertEquals(151, row.getInt("forecast"));
                assertEquals(150, row.getInt("actual"));
                assertFalse(row.next());
            }
        }
    }

    @Test void malformedReplayIsQuarantinedOnce() throws SQLException {
        AtomicInteger commits = new AtomicInteger();
        try (var db = PulseConsumer.open(":memory:")) {
            assertFalse(PulseConsumer.persistThenCommit(db, record(8, "not-json"), commits::incrementAndGet));
            assertFalse(PulseConsumer.persistThenCommit(db, record(8, "not-json"), commits::incrementAndGet));
            try (var sql = db.createStatement(); var row = sql.executeQuery("SELECT count(*) FROM quarantine")) {
                assertTrue(row.next());
                assertEquals(1, row.getInt(1));
            }
            assertEquals(2, commits.get());
        }
    }

    @Test void writeIsVisibleToAnotherConnectionBeforeOffsetCallback() throws SQLException {
        String path = temp.resolve("readings.sqlite").toString();
        try (var db = PulseConsumer.open(path)) {
            assertTrue(PulseConsumer.persistThenCommit(db, reading(0, 2, 140, "150"), () -> {
                try (var other = DriverManager.getConnection("jdbc:sqlite:" + path);
                     var statement = other.createStatement();
                     var row = statement.executeQuery("SELECT actual FROM intervals")) {
                    assertTrue(row.next());
                    assertEquals(150, row.getInt(1));
                } catch (SQLException e) {
                    fail(e);
                }
            }));
        }
    }

    @Test void databaseFailureLeavesValidAndMalformedOffsetsUncommitted() throws SQLException {
        try (var db = PulseConsumer.open(":memory:"); var statement = db.createStatement()) {
            statement.execute("DROP TABLE intervals");
            statement.execute("DROP TABLE quarantine");
            assertThrows(SQLException.class, () -> PulseConsumer.persistThenCommit(db, reading(0, 2, 140, "150"),
                    () -> fail("Offset committed after failed reading write")));
            assertThrows(SQLException.class, () -> PulseConsumer.persistThenCommit(db, record(1, "not-json"),
                    () -> fail("Offset committed after failed quarantine write")));
        }
    }
}
