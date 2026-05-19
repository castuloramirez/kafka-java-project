package com.example.kafka.producer;

import com.example.kafka.config.KafkaConfig;
import com.example.kafka.model.Payment;
import com.example.kafka.model.PaymentStatus;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Properties;
import java.util.UUID;

/**
 * Kafka producer that publishes {@link Payment} decision events to the
 * {@code payments} topic.
 *
 * <p>Messages are keyed by {@code orderId} — the same key used by
 * {@link OrderProducer} — so the Streams join processor can co-locate order
 * and payment events in the same partition.
 *
 * <h2>Schema evolution</h2>
 * The {@link PaymentStatus} enum is defined in the Avro schema.  Adding new
 * symbols (e.g. {@code REFUNDED}) is a backwards-compatible change and does
 * not require a consumer restart.
 */
public class PaymentProducer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(PaymentProducer.class);

    private final KafkaProducer<String, Payment> producer;

    public PaymentProducer() {
        var props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,    KafkaConfig.BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG,
                KafkaConfig.SCHEMA_REGISTRY_URL);
        props.put(ProducerConfig.ACKS_CONFIG,            "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG,          3);
        props.put(ProducerConfig.LINGER_MS_CONFIG,        5);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");

        this.producer = new KafkaProducer<>(props);
    }

    /**
     * Sends a payment approval for the given order.
     *
     * @param orderId   the order being paid
     * @param approved  {@code true} → APPROVED, {@code false} → DECLINED
     */
    public void sendPayment(String orderId, boolean approved) {
        var payment = Payment.newBuilder()
                .setOrderId(orderId)
                .setStatus(approved ? PaymentStatus.APPROVED : PaymentStatus.DECLINED)
                .setPspReference("PSP-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase())
                .setTimestamp(Instant.now().toEpochMilli())
                .build();

        var record = new ProducerRecord<>(
                KafkaConfig.TOPIC_PAYMENTS,
                orderId,   // ← same key as the order so Streams can co-partition
                payment
        );

        producer.send(record, (meta, ex) -> {
            if (ex != null) {
                log.error("Payment send failed for order {}: {}", orderId, ex.getMessage());
            } else {
                log.info("Payment {} → partition={} offset={} status={}",
                        orderId, meta.partition(), meta.offset(), payment.getStatus());
            }
        });
    }

    public void flush() { producer.flush(); }

    @Override
    public void close() {
        producer.close();
        log.info("PaymentProducer closed.");
    }
}
