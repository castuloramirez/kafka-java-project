package com.example.kafka.consumer;

import com.example.kafka.config.KafkaConfig;
import com.example.kafka.model.EnrichedOrder;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Kafka consumer that reads enriched orders from the {@code enriched-orders}
 * topic produced by the Kafka Streams topology.
 *
 * <h2>Consumer groups and partitioning</h2>
 * <p>Multiple instances of this class running with the same {@code groupId}
 * form a <em>consumer group</em>.  Kafka assigns each partition to exactly
 * one member of the group:
 * <ul>
 *   <li>If there are 2 consumers and 2 partitions → each consumer owns 1 partition.</li>
 *   <li>If a consumer crashes, Kafka triggers a <em>rebalance</em> and
 *       redistributes its partitions to the remaining members.</li>
 *   <li>A second group (e.g. analytics vs fulfillment) reads the same
 *       partitions independently — groups never compete for messages.</li>
 * </ul>
 *
 * <h2>Offset management</h2>
 * {@code enable.auto.commit=false} gives us manual control.  We commit after
 * successfully processing each batch, so a crash before commit will re-deliver
 * those messages — at-least-once semantics.
 *
 * <h2>Thread safety</h2>
 * Each {@code EnrichedOrderConsumer} instance must run on a single thread.
 * Use the {@link #stop()} method to initiate a clean shutdown from another thread.
 */
public class EnrichedOrderConsumer implements Runnable, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(EnrichedOrderConsumer.class);

    private final String groupId;
    private final int    workerId;
    private final KafkaConsumer<String, EnrichedOrder> consumer;
    private final AtomicBoolean running = new AtomicBoolean(true);

    /**
     * @param groupId  Kafka consumer group ID (e.g. {@code fulfillment-group})
     * @param workerId human-readable worker index for log output
     */
    public EnrichedOrderConsumer(String groupId, int workerId) {
        this.groupId  = groupId;
        this.workerId = workerId;

        var props = new Properties();

        // ── Connection ────────────────────────────────────────────────────────
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG,          groupId);

        // ── Deserializers ─────────────────────────────────────────────────────
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                KafkaAvroDeserializer.class.getName());
        // Tell the Avro deserializer to return the generated Avro class (not GenericRecord)
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG,
                KafkaConfig.SCHEMA_REGISTRY_URL);

        // ── Offset management ─────────────────────────────────────────────────
        // Start from the earliest available message if no committed offset exists
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Manual commit — we commit only after successfully processing each batch
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        // ── Poll tuning ───────────────────────────────────────────────────────
        // Maximum records returned per poll() call
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);

        this.consumer = new KafkaConsumer<>(props);
    }

    @Override
    public void run() {
        consumer.subscribe(
                List.of(KafkaConfig.TOPIC_ENRICHED_ORDERS),
                new ConsumerRebalanceListener() {

                    /**
                     * Called just before partitions are revoked (e.g. consumer leaving the group).
                     * A good place to commit offsets for the partitions being taken away.
                     */
                    @Override
                    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                        log.info("[Worker {}] Partitions revoked: {} — committing offsets",
                                workerId, partitions);
                        consumer.commitSync();
                    }

                    /**
                     * Called after new partitions are assigned to this consumer.
                     */
                    @Override
                    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                        log.info("[Worker {}][Group: {}] Assigned partitions: {}",
                                workerId, groupId, partitions);
                    }
                });

        log.info("[Worker {}] Started — listening on {}", workerId, KafkaConfig.TOPIC_ENRICHED_ORDERS);

        try {
            while (running.get()) {
                ConsumerRecords<String, EnrichedOrder> records =
                        consumer.poll(Duration.ofMillis(500));

                if (records.isEmpty()) continue;

                for (ConsumerRecord<String, EnrichedOrder> record : records) {
                    processRecord(record);
                }

                // Commit after the entire batch is processed (at-least-once)
                consumer.commitSync();
                log.debug("[Worker {}] Committed offsets for {} records",
                        workerId, records.count());
            }
        } finally {
            consumer.close();
            log.info("[Worker {}] Consumer closed.", workerId);
        }
    }

    /**
     * Processes a single enriched order record.
     *
     * <p>This is where your domain logic lives — write to a database, call a
     * downstream API, send an email, etc.
     *
     * <p>Uses Java 25 pattern matching in a switch expression to branch on
     * payment status without casting.
     */
    private void processRecord(ConsumerRecord<String, EnrichedOrder> record) {
        EnrichedOrder order = record.value();

        // Java 25: switch expression with pattern matching on the status string
        String action = switch (order.getPaymentStatus().toString()) {
            case "APPROVED" -> "→ Triggering fulfillment pipeline";
            case "DECLINED" -> "→ Notifying customer of declined payment";
            case "PENDING"  -> "→ Scheduled re-check in 5 minutes";
            default         -> "→ Unknown status — routing to manual review";
        };

        log.info("[Worker {}][Group: {}] partition={} offset={} | orderId={} userId={} " +
                        "amount={} status={} psp={} | {}",
                workerId, groupId,
                record.partition(), record.offset(),
                order.getOrderId(), order.getUserId(),
                order.getAmount(), order.getPaymentStatus(),
                order.getPspReference(),
                action);
    }

    /**
     * Signals the poll loop to exit cleanly.  Thread-safe.
     */
    public void stop() {
        running.set(false);
        consumer.wakeup();   // unblocks poll() immediately
    }

    @Override
    public void close() {
        stop();
    }
}
