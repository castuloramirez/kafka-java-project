package com.example.kafka.config;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.errors.TopicExistsException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ExecutionException;

/**
 * Utility that ensures all required Kafka topics exist before the application
 * starts producing or consuming messages.
 *
 * <p>Each topic is created with an explicit partition count and replication
 * factor.  If the topic already exists the error is silently ignored so the
 * class is safe to call on every startup.
 *
 * <h2>Why partition counts matter</h2>
 * <ul>
 *   <li>{@code orders} and {@code payments} use 3 partitions so up to three
 *       consumers in the same group can read in parallel.</li>
 *   <li>Messages are routed to a partition by hashing the {@code orderId} key,
 *       which guarantees that all events for the same order always land in
 *       the same partition — preserving per-order ordering.</li>
 * </ul>
 */
public final class TopicAdmin {

    private static final Logger log = LoggerFactory.getLogger(TopicAdmin.class);

    private TopicAdmin() {}

    /**
     * Creates the three application topics if they do not already exist.
     *
     * @throws RuntimeException if a topic cannot be created for a reason
     *                          other than it already existing
     */
    public static void createTopics() {
        var props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.BOOTSTRAP_SERVERS);

        try (AdminClient admin = AdminClient.create(props)) {

            var topicsToCreate = List.of(
                    new NewTopic(
                            KafkaConfig.TOPIC_ORDERS,
                            KafkaConfig.ORDERS_PARTITIONS,
                            KafkaConfig.REPLICATION_FACTOR),

                    new NewTopic(
                            KafkaConfig.TOPIC_PAYMENTS,
                            KafkaConfig.PAYMENTS_PARTITIONS,
                            KafkaConfig.REPLICATION_FACTOR),

                    new NewTopic(
                            KafkaConfig.TOPIC_ENRICHED_ORDERS,
                            KafkaConfig.ENRICHED_PARTITIONS,
                            KafkaConfig.REPLICATION_FACTOR)
            );

            var results = admin.createTopics(topicsToCreate);

            for (var entry : results.values().entrySet()) {
                String topicName = entry.getKey();
                try {
                    entry.getValue().get();
                    log.info("✔ Topic created: {} ", topicName);
                } catch (ExecutionException e) {
                    if (e.getCause() instanceof TopicExistsException) {
                        log.info("→ Topic already exists (skipping): {}", topicName);
                    } else {
                        throw new RuntimeException(
                                "Failed to create topic: " + topicName, e);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Interrupted while creating topic: " + topicName, e);
                }
            }
        }
    }
}
