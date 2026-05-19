package com.example.kafka.streams;

import com.example.kafka.config.KafkaConfig;
import com.example.kafka.model.EnrichedOrder;
import com.example.kafka.model.Order;
import com.example.kafka.model.Payment;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;

/**
 * Kafka Streams topology that joins {@code orders} and {@code payments}
 * into {@code enriched-orders}.
 *
 * <h2>Topology overview</h2>
 * <pre>
 *   orders  ──┐
 *             ├─► stream-stream JOIN (5-min window, keyed by orderId)
 *   payments ─┘
 *             └─► enriched-orders
 * </pre>
 *
 * <h2>Stream-stream join</h2>
 * Both {@code orders} and {@code payments} are {@link KStream}s.  Kafka Streams
 * performs a <em>windowed inner join</em>: a payment matches an order if the
 * two events have the same key ({@code orderId}) AND arrive within the same
 * 5-minute window.  Events outside the window are silently dropped.
 *
 * <p>To guarantee that matching events land in the same partition (required
 * for joins), both topics must have the same number of partitions and must
 * use the same key ({@code orderId}).  This is handled in {@link
 * com.example.kafka.config.TopicAdmin}.
 *
 * <h2>Exactly-once semantics</h2>
 * {@code processing.guarantee=exactly_once_v2} instructs Streams to use
 * Kafka transactions so each input record is processed and its output written
 * atomically — no duplicates even after a crash and restart.
 *
 * <h2>Windowed aggregation (bonus)</h2>
 * A second branch counts orders per user in 1-minute tumbling windows and
 * logs the running total.  In a real system you would sink this to a KTable
 * or an external analytics store.
 */
public class OrderEnrichmentTopology {

    private static final Logger log = LoggerFactory.getLogger(OrderEnrichmentTopology.class);

    private KafkaStreams streams;

    /**
     * Builds the {@link Topology}, creates the {@link KafkaStreams} instance,
     * and registers a state-change listener.
     */
    public void start() {

        // ── Serde setup ───────────────────────────────────────────────────────
        // SpecificAvroSerde uses the Schema Registry and the generated Avro classes
        var srConfig = Map.of(
                AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG,
                KafkaConfig.SCHEMA_REGISTRY_URL
        );

        SpecificAvroSerde<Order>         orderSerde   = new SpecificAvroSerde<>();
        SpecificAvroSerde<Payment>       paymentSerde = new SpecificAvroSerde<>();
        SpecificAvroSerde<EnrichedOrder> enrichedSerde = new SpecificAvroSerde<>();

        orderSerde.configure(srConfig, false);
        paymentSerde.configure(srConfig, false);
        enrichedSerde.configure(srConfig, false);

        // ── Topology definition ───────────────────────────────────────────────
        var builder = new StreamsBuilder();

        // Source streams — keyed by orderId (String)
        KStream<String, Order> ordersStream =
                builder.stream(KafkaConfig.TOPIC_ORDERS,
                        Consumed.with(Serdes.String(), orderSerde));

        KStream<String, Payment> paymentsStream =
                builder.stream(KafkaConfig.TOPIC_PAYMENTS,
                        Consumed.with(Serdes.String(), paymentSerde));

        // ── 5-minute stream-stream inner join ─────────────────────────────────
        // JoinWindows: both sides must arrive within 5 minutes of each other
        JoinWindows joinWindow = JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(5));

        StreamJoined<String, Order, Payment> joinConfig =
                StreamJoined.with(Serdes.String(), orderSerde, paymentSerde);

        KStream<String, EnrichedOrder> enrichedStream = ordersStream.join(
                paymentsStream,
                /*
                 * ValueJoiner: called once per matched pair.
                 * Produces an EnrichedOrder combining fields from both sides.
                 */
                (order, payment) -> {
                    log.info("Joining order {} with payment {}", order.getOrderId(),
                            payment.getOrderId());
                    return EnrichedOrder.newBuilder()
                            .setOrderId(order.getOrderId())
                            .setUserId(order.getUserId())
                            .setProductId(order.getProductId())
                            .setAmount(order.getAmount())
                            .setPaymentStatus(payment.getStatus().toString())
                            .setPspReference(payment.getPspReference().toString())
                            .setEnrichedAt(Instant.now().toEpochMilli())
                            .build();
                },
                joinWindow,
                joinConfig
        );

        // Sink: write enriched orders to the output topic
        enrichedStream.to(
                KafkaConfig.TOPIC_ENRICHED_ORDERS,
                Produced.with(Serdes.String(), enrichedSerde)
        );

        // ── Windowed order count per user (1-minute tumbling window) ──────────
        ordersStream
                .groupBy(
                        (key, order) -> order.getUserId().toString(),
                        Grouped.with(Serdes.String(), orderSerde)
                )
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1)))
                .count()
                .toStream()
                .foreach((windowedKey, count) ->
                        log.info("Window [{}–{}] user={} orderCount={}",
                                windowedKey.window().startTime(),
                                windowedKey.window().endTime(),
                                windowedKey.key(),
                                count)
                );

        // ── Streams configuration ─────────────────────────────────────────────
        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG,     KafkaConfig.STREAMS_APP_ID);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,  KafkaConfig.BOOTSTRAP_SERVERS);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,
                Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,
                SpecificAvroSerde.class.getName());
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG,
                KafkaConfig.SCHEMA_REGISTRY_URL);
        // Exactly-once processing: output and offset commits are atomic
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG,
                StreamsConfig.EXACTLY_ONCE_V2);
        // Local state store directory (RocksDB in production, in-memory acceptable for dev)
        props.put(StreamsConfig.STATE_DIR_CONFIG, "/tmp/kafka-streams");

        // ── Build and start ───────────────────────────────────────────────────
        var topology = builder.build();
        log.info("Topology description:\n{}", topology.describe());

        streams = new KafkaStreams(topology, props);

        // Log state transitions for observability
        streams.setStateListener((newState, oldState) ->
                log.info("Kafka Streams state: {} → {}", oldState, newState));

        streams.setUncaughtExceptionHandler(exception -> {
            log.error("Uncaught Streams exception — replacing thread: {}", exception.getMessage());
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD;
        });

        streams.start();
        log.info("Kafka Streams started (application.id={})", KafkaConfig.STREAMS_APP_ID);
    }

    /**
     * Initiates a graceful shutdown, waiting up to 10 seconds for the Streams
     * threads to finish their current processing cycle.
     */
    public void stop() {
        if (streams != null) {
            streams.close(Duration.ofSeconds(10));
            log.info("Kafka Streams stopped.");
        }
    }
}
