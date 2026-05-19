package com.example.kafka.producer;

import com.example.kafka.config.KafkaConfig;
import com.example.kafka.model.Order;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Future;

/**
 * Kafka producer that publishes {@link Order} events to the {@code orders} topic.
 *
 * <h2>Partitioning strategy</h2>
 * Each message is keyed by {@code orderId} (a UUID).  Kafka's default
 * partitioner hashes the key to a partition number, guaranteeing that
 * <em>all events for the same order always go to the same partition</em>.
 * This preserves per-order ordering across retries and enrichment steps.
 *
 * <h2>Schema Registry integration</h2>
 * The {@link KafkaAvroSerializer} serializes the Avro-generated {@link Order}
 * record into the Confluent wire format:
 * <pre>
 *   [0x00] [4-byte schema ID] [Avro binary payload]
 * </pre>
 * The schema is registered under the subject {@code orders-value} the first
 * time a message is produced.  Subsequent calls reuse the cached schema ID.
 *
 * <h2>Delivery guarantees</h2>
 * {@code acks=all} + {@code enable.idempotence=true} gives exactly-once
 * delivery to the broker's log (no duplicate entries on producer retry).
 */
public class OrderProducer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(OrderProducer.class);

    private final KafkaProducer<String, Order> producer;

    public OrderProducer() {
        var props = new Properties();

        // ── Connection ────────────────────────────────────────────────────────
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.BOOTSTRAP_SERVERS);

        // ── Serializers ───────────────────────────────────────────────────────
        // Key is a plain String (the orderId UUID)
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());
        // Value is an Avro record validated against the Schema Registry
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                KafkaAvroSerializer.class.getName());
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG,
                KafkaConfig.SCHEMA_REGISTRY_URL);

        // ── Reliability ───────────────────────────────────────────────────────
        // acks=all: leader waits for all in-sync replicas before acknowledging
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        // Idempotent producer: retries will not create duplicate log entries
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        // Retry up to 3 times on transient network errors
        props.put(ProducerConfig.RETRIES_CONFIG, 3);

        // ── Throughput tuning ─────────────────────────────────────────────────
        // Batch messages for up to 5 ms to increase throughput
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        // Compress batches with Snappy (good CPU/ratio trade-off)
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");

        this.producer = new KafkaProducer<>(props);
    }

    /**
     * Builds an {@link Order} record and publishes it asynchronously.
     *
     * @param userId    ID of the customer placing the order
     * @param productId product SKU
     * @param amount    order total in USD
     * @return the generated {@code orderId} (UUID string)
     */
    public String sendOrder(String userId, String productId, double amount) {

        // Use Java 25 record pattern to build the Avro model
        var orderId = UUID.randomUUID().toString();

        var order = Order.newBuilder()
                .setOrderId(orderId)
                .setUserId(userId)
                .setProductId(productId)
                .setAmount(amount)
                .setTimestamp(Instant.now().toEpochMilli())
                .build();

        var record = new ProducerRecord<>(
                KafkaConfig.TOPIC_ORDERS,
                orderId,   // ← partition key
                order
        );

        // Async send — callback fires on delivery confirmation or error
        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                log.error("Failed to send order {}: {}", orderId, exception.getMessage());
            } else {
                log.info("Order {} → topic={} partition={} offset={}",
                        orderId,
                        metadata.topic(),
                        metadata.partition(),
                        metadata.offset());
            }
        });

        return orderId;
    }

    /**
     * Flushes all buffered messages and waits for broker acknowledgement.
     * Call this before shutting down to avoid message loss.
     */
    public void flush() {
        producer.flush();
    }

    @Override
    public void close() {
        producer.close();
        log.info("OrderProducer closed.");
    }
}
