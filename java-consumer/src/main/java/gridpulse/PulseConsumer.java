package gridpulse;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

public final class PulseConsumer {
    private static final ObjectMapper JSON = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final String SOURCE = "https://api.carbonintensity.org.uk/intensity";
    private static final DateTimeFormatter UTC_TEXT = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss'+00:00'");
    private record Reading(String start, String end, String fetched, int forecast, Integer actual) {}

    private PulseConsumer() {}

    static Connection open(String path) throws SQLException {
        Connection db = DriverManager.getConnection("jdbc:sqlite:" + path);
        try (var sql = db.createStatement()) {
            sql.execute("PRAGMA busy_timeout = 5000");
            sql.execute("""
                CREATE TABLE IF NOT EXISTS intervals(
                    starts TEXT PRIMARY KEY, ends TEXT NOT NULL, fetched_at TEXT NOT NULL,
                    forecast INTEGER NOT NULL, actual INTEGER)
                """);
            sql.execute("""
                CREATE TABLE IF NOT EXISTS quarantine(
                    topic TEXT NOT NULL, partition_id INTEGER NOT NULL, offset_id INTEGER NOT NULL,
                    reason TEXT NOT NULL, payload_hash TEXT NOT NULL,
                    PRIMARY KEY(topic, partition_id, offset_id))
                """);
            return db;
        } catch (SQLException e) {
            try { db.close(); } catch (SQLException closeError) { e.addSuppressed(closeError); }
            throw e;
        }
    }

    static boolean persistThenCommit(Connection db, ConsumerRecord<byte[], byte[]> record, Runnable commit)
            throws SQLException {
        Reading reading;
        try {
            reading = decode(record);
        } catch (IOException | IllegalArgumentException | DateTimeParseException e) {
            quarantine(db, record, e.getClass().getSimpleName());
            commit.run();
            return false;
        }
        try (var sql = db.prepareStatement("""
            INSERT INTO intervals VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(starts) DO UPDATE SET fetched_at=excluded.fetched_at,
                forecast=excluded.forecast, actual=coalesce(excluded.actual, intervals.actual)
            WHERE excluded.fetched_at >= intervals.fetched_at
            """)) {
            sql.setString(1, reading.start());
            sql.setString(2, reading.end());
            sql.setString(3, reading.fetched());
            sql.setInt(4, reading.forecast());
            if (reading.actual() == null) sql.setNull(5, Types.INTEGER);
            else sql.setInt(5, reading.actual());
            sql.executeUpdate();
        }
        // JDBC autocommit ends the SQLite transaction before Kafka is acknowledged.
        commit.run();
        return true;
    }

    private static Reading decode(ConsumerRecord<byte[], byte[]> record) throws IOException {
        if (record.value() == null || record.key() == null) throw new IllegalArgumentException("Missing Kafka value or key");
        JsonNode json = JSON.readTree(record.value());
        if (json == null || !json.path("version").isIntegralNumber() ||
                !json.path("version").canConvertToInt() || json.path("version").intValue() != 1 ||
                !SOURCE.equals(json.path("source").asText())) throw new IllegalArgumentException("Unsupported message");
        OffsetDateTime start = time(json, "from");
        OffsetDateTime end = time(json, "to");
        if (!end.equals(start.plusMinutes(30)) || start.getMinute() % 30 != 0 ||
                start.getSecond() != 0 || start.getNano() != 0) throw new IllegalArgumentException("Invalid interval");
        String key = start.format(UTC_TEXT);
        if (!key.equals(new String(record.key(), StandardCharsets.UTF_8))) {
            throw new IllegalArgumentException("Kafka key does not match the interval");
        }
        JsonNode actual = json.path("actual");
        return new Reading(key, end.format(UTC_TEXT), time(json, "fetched_at").format(UTC_TEXT),
                intensity(json.path("forecast")), actual.isNull() ? null : intensity(actual));
    }

    private static OffsetDateTime time(JsonNode json, String field) {
        return OffsetDateTime.parse(json.path(field).asText()).withOffsetSameInstant(ZoneOffset.UTC);
    }

    private static int intensity(JsonNode field) {
        if (!field.isIntegralNumber() || !field.canConvertToInt() || field.intValue() < 0) {
            throw new IllegalArgumentException("Invalid intensity");
        }
        return field.intValue();
    }

    private static void quarantine(Connection db, ConsumerRecord<byte[], byte[]> record, String reason)
            throws SQLException {
        try (var sql = db.prepareStatement("INSERT OR IGNORE INTO quarantine VALUES (?, ?, ?, ?, ?)")) {
            sql.setString(1, record.topic());
            sql.setInt(2, record.partition());
            sql.setLong(3, record.offset());
            sql.setString(4, reason);
            byte[] value = record.value();
            sql.setString(5, digest(value == null ? new byte[0] : value));
            sql.executeUpdate();
        }
    }

    private static String digest(byte[] value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public static void main(String[] arguments) throws SQLException {
        if (arguments.length != 0 && !(arguments.length == 1 && "--once".equals(arguments[0]))) {
            throw new IllegalArgumentException("Usage: PulseConsumer [--once]");
        }
        String topic = env("GRID_PULSE_TOPIC", "gb.carbon.intensity.v1");
        Properties config = new Properties();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, env("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092"));
        config.put(ConsumerConfig.GROUP_ID_CONFIG, env("GRID_PULSE_GROUP", "grid-pulse-java"));
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 20);
        AtomicBoolean stopping = new AtomicBoolean();
        try (Connection db = open(env("GRID_PULSE_DB", "grid-pulse-java.sqlite"));
             var consumer = new KafkaConsumer<>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            Thread shutdown = new Thread(() -> {
                stopping.set(true);
                consumer.wakeup();
            });
            Runtime.getRuntime().addShutdownHook(shutdown);
            int valid = 0;
            int invalid = 0;
            try {
                consumer.subscribe(List.of(topic));
                long lastRecord = System.nanoTime();
                while (!stopping.get()) {
                    var records = consumer.poll(Duration.ofMillis(500));
                    for (var record : records) {
                        var partition = new TopicPartition(record.topic(), record.partition());
                        if (persistThenCommit(db, record, () -> consumer.commitSync(
                                Map.of(partition, new OffsetAndMetadata(record.offset() + 1))))) {
                            valid++;
                        } else {
                            invalid++;
                            System.err.printf("Quarantined record at %s:%d%n", partition, record.offset());
                        }
                        lastRecord = System.nanoTime();
                    }
                    if (arguments.length == 1 && System.nanoTime() - lastRecord >= Duration.ofSeconds(10).toNanos()) {
                        if (consumer.assignment().isEmpty()) {
                            throw new IllegalStateException("No Kafka partitions assigned; check the broker and topic");
                        }
                        break;
                    }
                }
            } catch (WakeupException e) {
                if (!stopping.get()) throw e;
            } finally {
                if (!stopping.get()) {
                    try { Runtime.getRuntime().removeShutdownHook(shutdown); }
                    catch (IllegalStateException ignored) { /* JVM shutdown already started. */ }
                }
                System.out.printf("Acknowledged %d valid and %d quarantined records%n", valid, invalid);
            }
        }
    }

    private static String env(String key, String fallback) {
        return System.getenv().getOrDefault(key, fallback);
    }
}
