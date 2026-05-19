package com.example.kafka;

import com.example.kafka.config.KafkaConfig;
import com.example.kafka.config.TopicAdmin;
import com.example.kafka.consumer.EnrichedOrderConsumer;
import com.example.kafka.producer.OrderProducer;
import com.example.kafka.producer.PaymentProducer;
import com.example.kafka.streams.OrderEnrichmentTopology;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;

/**
 * Application entry point.
 *
 * <p>Demonstrates the full Kafka pipeline end-to-end:
 * <ol>
 *   <li><b>Topic creation</b> — ensures all required topics exist.</li>
 *   <li><b>Kafka Streams</b> — starts the enrichment topology before any
 *       messages are produced.</li>
 *   <li><b>Consumer groups</b> — two independent consumer groups start
 *       reading from {@code enriched-orders} simultaneously.</li>
 *   <li><b>Producer / Schema Registry</b> — produces Avro-serialized
 *       {@code Order} and {@code Payment} events, which flow through the
 *       Streams topology and arrive at both consumer groups.</li>
 * </ol>
 *
 * <h2>Running</h2>
 * <pre>{@code
 *   # 1. Start infrastructure
 *   docker compose up -d
 *
 *   # 2. Build and run
 *   mvn package -q
 *   java --enable-preview -jar target/kafka-order-processing-1.0.0.jar
 * }</pre>
 *
 * <h2>Environment variables</h2>
 * <pre>{@code
 *   KAFKA_BOOTSTRAP_SERVERS  default: localhost:9092
 *   SCHEMA_REGISTRY_URL      default: http://localhost:8081
 * }</pre>
 */
public class Main {

    private static final Logger log = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) throws InterruptedException {

        log.info("═══════════════════════════════════════════════════════");
        log.info("  Kafka Order Processing Demo  (Java 25)               ");
        log.info("  Bootstrap : {}", KafkaConfig.BOOTSTRAP_SERVERS);
        log.info("  Schema Reg: {}", KafkaConfig.SCHEMA_REGISTRY_URL);
        log.info("═══════════════════════════════════════════════════════");

        // ── 1. Create topics ──────────────────────────────────────────────────
        log.info("\n[Step 1] Creating topics…");
        TopicAdmin.createTopics();

        // ── 2. Start Kafka Streams topology ───────────────────────────────────
        log.info("\n[Step 2] Starting Kafka Streams enrichment topology…");
        var topology = new OrderEnrichmentTopology();
        topology.start();

        // Give Streams time to reach RUNNING state before we produce messages
        Thread.sleep(3_000);

        // ── 3. Start consumer groups ──────────────────────────────────────────
        log.info("\n[Step 3] Starting consumer groups…");

        // fulfillment-group: two workers that split the 2 partitions between them
        var fulfillment1 = new EnrichedOrderConsumer(KafkaConfig.GROUP_FULFILLMENT, 1);
        var fulfillment2 = new EnrichedOrderConsumer(KafkaConfig.GROUP_FULFILLMENT, 2);

        // analytics-group: independent group — receives every message too
        var analytics = new EnrichedOrderConsumer(KafkaConfig.GROUP_ANALYTICS, 1);

        var executor = Executors.newVirtualThreadPerTaskExecutor(); // Java 21+ virtual threads
        var consumers = List.of(fulfillment1, fulfillment2, analytics);
        consumers.forEach(executor::submit);

        // ── 4. Produce orders + payments ──────────────────────────────────────
        log.info("\n[Step 4] Producing orders and payments…");

        List<String> orderIds = new ArrayList<>();

        try (var orderProducer   = new OrderProducer();
             var paymentProducer = new PaymentProducer()) {

            // Produce 9 orders spread across 3 users
            for (int i = 0; i < 9; i++) {
                String userId    = "user_" + (i % 3);
                String productId = "sku_" + i;
                double amount    = Math.round((10.0 + i * 9.99) * 100.0) / 100.0;

                String orderId = orderProducer.sendOrder(userId, productId, amount);
                orderIds.add(orderId);

                log.info("Produced order #{}: orderId={} userId={} amount=${}",
                        i + 1, orderId.substring(0, 8) + "…", userId, amount);
            }

            orderProducer.flush();
            log.info("All orders flushed to broker.");

            // Short pause so Streams can ingest orders before payments arrive
            Thread.sleep(1_000);

            // Produce a matching payment for each order (alternating approved/declined)
            for (int i = 0; i < orderIds.size(); i++) {
                paymentProducer.sendPayment(orderIds.get(i), i % 4 != 3); // every 4th declined
            }

            paymentProducer.flush();
            log.info("All payments flushed to broker.");
        }

        // ── 5. Wait for consumers to process everything ────────────────────────
        log.info("\n[Step 5] Waiting 15 s for enriched-orders to be consumed…");
        Thread.sleep(15_000);

        // ── 6. Graceful shutdown ───────────────────────────────────────────────
        log.info("\n[Step 6] Shutting down…");
        consumers.forEach(EnrichedOrderConsumer::stop);
        executor.shutdown();
        executor.awaitTermination(10, TimeUnit.SECONDS);

        topology.stop();
        log.info("Demo complete. Goodbye!");
    }
}
