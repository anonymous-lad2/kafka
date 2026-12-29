package io.happysat.kafkalab.raw;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import tools.jackson.databind.json.JsonMapper;

import java.sql.*;
import java.time.Duration;
import java.util.List;
import java.util.Properties;

/**
 * Lab 4.1 — Demonstrates why external DB sinks need idempotency even with manual Kafka commits.
 *
 * Modes (pass as first CLI arg):
 *   seed                Produce evt-1..evt-5 (+100 each for user-A) into wallet-events
 *   naive-crash         Phase 1: non-idempotent sink, hard-halts after evt-3 before commitSync
 *   naive-recover       Phase 1: restarts without crash -> duplicates evt-1..evt-3 (SUM = 800)
 *   idempotent-crash    Phase 2: idempotent sink, hard-halts after evt-3 before commitSync
 *   idempotent-recover  Phase 2: restarts without crash -> skips duplicates (SUM = 500)
 *   status              Print current SQLite rows & sums for both DBs
 */
public class IdempotentWalletConsumer {

    private static final String BOOTSTRAP = "localhost:19092";
    private static final String TOPIC = "wallet-events";
    private static final String NAIVE_DB = "jdbc:sqlite:target/wallet-naive.db";
    private static final String IDEMPOTENT_DB = "jdbc:sqlite:target/wallet-idempotent.db";
    private static final JsonMapper JSON = JsonMapper.shared();

    record WalletDepositEvent(String eventId, String userId, int amount) {}

    void main(String[] args) throws Exception {
        if (args.length == 0) {
            printUsage();
            return;
        }

        switch (args[0]) {
            case "seed" -> seedEvents();
            case "naive-crash" -> runConsumer("wallet-naive-group", NAIVE_DB, false, true);
            case "naive-recover" -> runConsumer("wallet-naive-group", NAIVE_DB, false, false);
            case "idempotent-crash" -> runConsumer("wallet-idempotent-group", IDEMPOTENT_DB, true, true);
            case "idempotent-recover" -> runConsumer("wallet-idempotent-group", IDEMPOTENT_DB, true, false);
            case "status" -> {
                printLedgerSummary("Phase 1 (non-idempotent)", NAIVE_DB, false);
                printLedgerSummary("Phase 2 (idempotent)", IDEMPOTENT_DB, true);
            }
            default -> printUsage();
        }
    }

    private static void seedEvents() {
        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.ACKS_CONFIG, "all");
        producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {
            for (int i = 1; i <= 5; i++) {
                WalletDepositEvent evt = new WalletDepositEvent("evt-" + i, "user-A", 100);
                String payload = JSON.writeValueAsString(evt);
                // Key by userId so evt-1..evt-5 land on the SAME partition in strict order
                producer.send(new ProducerRecord<>(TOPIC, evt.userId(), payload), (meta, ex) -> {
                    if (ex != null) {
                        System.err.println("Send failed: " + ex.getMessage());
                    } else {
                        System.out.printf("Seeded %s -> topic=%s p=%d offset=%d%n",
                                evt.eventId(), meta.topic(), meta.partition(), meta.offset());
                    }
                });
            }
            producer.flush();
        }
    }

    private static void runConsumer(
            String groupId,
            String jdbcUrl,
            boolean idempotent,
            boolean crashOnEvt3) throws SQLException {

        initSchema(jdbcUrl, idempotent);

        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Static membership lets a restarted worker take over immediately after halt(1) instead of waiting 45s
        consumerProps.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, groupId + "-worker");

        Thread mainThread = Thread.currentThread();

        try (Connection db = DriverManager.getConnection(jdbcUrl);
             KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                consumer.wakeup();
                try {
                    mainThread.join();
                } catch (InterruptedException ignored) {}
            }));

            consumer.subscribe(List.of(TOPIC));
            System.out.printf("Listening [group=%s, idempotent=%s, crashOnEvt3=%s]... (Ctrl+C to stop)%n",
                    groupId, idempotent, crashOnEvt3);

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                if (records.isEmpty()) continue;

                for (ConsumerRecord<String, String> rec : records) {
                    WalletDepositEvent event = JSON.readValue(rec.value(), WalletDepositEvent.class);

                    if (idempotent) {
                        applyIdempotent(db, event);
                    } else {
                        applyNaive(db, event);
                    }

                    if ("evt-3".equals(event.eventId()) && crashOnEvt3) {
                        System.out.println("Simulating crash AFTER DB write, BEFORE Kafka commitSync()!");
                        Runtime.getRuntime().halt(1);
                    }
                }

                // Only reached if no crash occurred during batch processing
                consumer.commitSync();
                printLedgerSummary(idempotent ? "Phase 2 (idempotent)" : "Phase 1 (non-idempotent)", jdbcUrl, idempotent);
            }
        } catch (WakeupException ignored) {
            // Clean exit on Ctrl+C
        }
    }

    private static void initSchema(String jdbcUrl, boolean idempotent) throws SQLException {
        try (Connection conn = DriverManager.getConnection(jdbcUrl);
             Statement st = conn.createStatement()) {
            if (idempotent) {
                st.execute("""
                        CREATE TABLE IF NOT EXISTS processed_events (
                            event_id TEXT PRIMARY KEY,
                            processed_at TEXT NOT NULL
                        )
                        """);
                st.execute("""
                        CREATE TABLE IF NOT EXISTS wallets (
                            user_id TEXT PRIMARY KEY,
                            balance INTEGER NOT NULL
                        )
                        """);
                st.execute("""
                        CREATE TABLE IF NOT EXISTS wallet_ledger (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            event_id TEXT NOT NULL UNIQUE,
                            user_id TEXT NOT NULL,
                            amount INTEGER NOT NULL
                        )
                        """);
            } else {
                st.execute("""
                        CREATE TABLE IF NOT EXISTS wallet_ledger (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            event_id TEXT NOT NULL,
                            user_id TEXT NOT NULL,
                            amount INTEGER NOT NULL
                        )
                        """);
            }
        }
    }

    private static void applyNaive(Connection conn, WalletDepositEvent event) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO wallet_ledger (event_id, user_id, amount) VALUES (?, ?, ?)")) {
            ps.setString(1, event.eventId());
            ps.setString(2, event.userId());
            ps.setInt(3, event.amount());
            ps.executeUpdate();
            System.out.printf("[NAIVE] Inserted %s (+%d for %s)%n", event.eventId(), event.amount(), event.userId());
        }
    }

    private static void applyIdempotent(Connection conn, WalletDepositEvent event) throws SQLException {
        boolean previousAutoCommit = conn.getAutoCommit();
        conn.setAutoCommit(false);
        try {
            int inserted;
            try (PreparedStatement dedup = conn.prepareStatement(
                    "INSERT INTO processed_events (event_id, processed_at) VALUES (?, datetime('now')) ON CONFLICT (event_id) DO NOTHING")) {
                dedup.setString(1, event.eventId());
                inserted = dedup.executeUpdate();
            }

            if (inserted == 0) {
                conn.rollback();
                System.out.printf("[IDEMPOTENT] Duplicate skipped -> %s%n", event.eventId());
                return;
            }

            try (PreparedStatement ledger = conn.prepareStatement(
                    "INSERT INTO wallet_ledger (event_id, user_id, amount) VALUES (?, ?, ?)")) {
                ledger.setString(1, event.eventId());
                ledger.setString(2, event.userId());
                ledger.setInt(3, event.amount());
                ledger.executeUpdate();
            }

            try (PreparedStatement wallet = conn.prepareStatement("""
                    INSERT INTO wallets (user_id, balance) VALUES (?, ?)
                    ON CONFLICT (user_id) DO UPDATE SET balance = wallets.balance + excluded.balance
                    """)) {
                wallet.setString(1, event.userId());
                wallet.setInt(2, event.amount());
                wallet.executeUpdate();
            }

            conn.commit();
            System.out.printf("[IDEMPOTENT] Applied %s (+%d for %s)%n", event.eventId(), event.amount(), event.userId());
        } catch (SQLException e) {
            conn.rollback();
            throw e;
        } finally {
            conn.setAutoCommit(previousAutoCommit);
        }
    }

    private static void printLedgerSummary(String label, String jdbcUrl, boolean hasWalletsTable) throws SQLException {
        System.out.println("\n=== " + label + " (" + jdbcUrl + ") ===");
        try (Connection conn = DriverManager.getConnection(jdbcUrl);
             Statement st = conn.createStatement()) {
            try (ResultSet rs = st.executeQuery(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name='wallet_ledger'")) {
                if (!rs.next()) {
                    System.out.println("(no data yet)");
                    return;
                }
            }

            try (ResultSet rs = st.executeQuery("SELECT id, event_id, user_id, amount FROM wallet_ledger ORDER BY id")) {
                while (rs.next()) {
                    System.out.printf("  row #%d: event_id=%s user_id=%s amount=%d%n",
                            rs.getInt("id"), rs.getString("event_id"),
                            rs.getString("user_id"), rs.getInt("amount"));
                }
            }

            try (ResultSet rs = st.executeQuery("SELECT COUNT(*) AS cnt, COALESCE(SUM(amount), 0) AS total FROM wallet_ledger")) {
                if (rs.next()) {
                    System.out.printf("  wallet_ledger rows=%d, SUM(amount)=%d%n",
                            rs.getInt("cnt"), rs.getInt("total"));
                }
            }

            if (hasWalletsTable) {
                try (ResultSet rs = st.executeQuery("SELECT user_id, balance FROM wallets")) {
                    while (rs.next()) {
                        System.out.printf("  wallets[%s].balance = %d%n",
                                rs.getString("user_id"), rs.getInt("balance"));
                    }
                }
            }
        }
        System.out.println();
    }

    private static void printUsage() {
        System.out.println("""
                Usage: IdempotentWalletConsumer <mode>
                  seed                Produce evt-1..evt-5 (+100 each) to wallet-events
                  naive-crash         Phase 1: process without dedup, crash on evt-3 before commitSync
                  naive-recover       Phase 1: restart and observe duplicate rows (SUM = 800)
                  idempotent-crash    Phase 2: process with dedup + SQL tx, crash on evt-3 before commitSync
                  idempotent-recover  Phase 2: restart and observe duplicates ignored (SUM = 500)
                  status              Show both SQLite databases
                """);
    }
}
