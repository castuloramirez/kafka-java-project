package com.example.kafka.config;

/**
 * Central place for all Kafka and Schema Registry configuration constants.
 *
 * <p>In a real application these would come from environment variables or a
 * config file (e.g. application.properties).  Hardcoded defaults here match
 * the {@code docker-compose.yml} bundled with this project.
 *
 * <h2>Topic layout</h2>
 * <pre>
 *   orders          3 partitions — raw order events (keyed by orderId)
 *   payments        3 partitions — payment decisions  (keyed by orderId)
 *   enriched-orders 2 partitions — joined result from Kafka Streams
 * </pre>
 */
public final class KafkaConfig {

    private KafkaConfig() {}   // utility class — no instances

    // ── Connectivity ──────────────────────────────────────────────────────────

    /** Kafka bootstrap server (matches docker-compose service name + port). */
    public static final String BOOTSTRAP_SERVERS =
            System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");

    /** Schema Registry URL (Confluent). */
    public static final String SCHEMA_REGISTRY_URL =
            System.getenv().getOrDefault("SCHEMA_REGISTRY_URL", "http://localhost:8081");

    // ── Topics ────────────────────────────────────────────────────────────────

    /** Raw order events — produced by the Order API. */
    public static final String TOPIC_ORDERS          = "orders";

    /** Payment decisions — produced by the Payment Service. */
    public static final String TOPIC_PAYMENTS        = "payments";

    /** Enriched orders — output of the Kafka Streams join topology. */
    public static final String TOPIC_ENRICHED_ORDERS = "enriched-orders";

    // ── Partitioning ──────────────────────────────────────────────────────────

    /**
     * Number of partitions for {@code orders} and {@code payments}.
     *
     * <p>Three partitions allow up to three consumers to work in parallel
     * within a single consumer group without sitting idle.
     */
    public static final int ORDERS_PARTITIONS   = 3;
    public static final int PAYMENTS_PARTITIONS = 3;
    public static final int ENRICHED_PARTITIONS = 2;

    /** Replication factor — 1 is fine for local dev, use ≥3 in production. */
    public static final short REPLICATION_FACTOR = 1;

    // ── Consumer Groups ───────────────────────────────────────────────────────

    /** Consumer group ID for the fulfillment service. */
    public static final String GROUP_FULFILLMENT   = "fulfillment-group";

    /** Consumer group ID for the analytics service. */
    public static final String GROUP_ANALYTICS     = "analytics-group";

    /** Consumer group ID for the notification service. */
    public static final String GROUP_NOTIFICATIONS = "notification-group";

    // ── Streams ───────────────────────────────────────────────────────────────

    /** Application ID for the Kafka Streams order-enrichment topology. */
    public static final String STREAMS_APP_ID = "order-enricher";

    /** State store name used by the Streams join. */
    public static final String STORE_ORDERS = "orders-store";
}
