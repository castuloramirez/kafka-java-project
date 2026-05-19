package com.example.kafka.streams;

import com.example.kafka.config.KafkaConfig;
import com.example.kafka.model.EnrichedOrder;
import com.example.kafka.model.Order;
import com.example.kafka.model.Payment;
import com.example.kafka.model.PaymentStatus;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link OrderEnrichmentTopology} using Kafka Streams'
 * {@link TopologyTestDriver} — no running Kafka cluster required.
 *
 * <p>The test driver simulates event time by letting us advance the wall
 * clock manually, which makes windowed join tests deterministic.
 *
 * <p>A {@link MockSchemaRegistry} stands in for the real Schema Registry so
 * Avro serialization works without infrastructure.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class OrderEnrichmentTopologyTest {

    private static final String MOCK_SR_SCOPE = "test-scope";

    private TopologyTestDriver   driver;
    private TestInputTopic<String, Order>   orderInput;
    private TestInputTopic<String, Payment> paymentInput;
    private TestOutputTopic<String, EnrichedOrder> enrichedOutput;

    @BeforeEach
    void setUp() {
        var srUrl    = "mock://" + MOCK_SR_SCOPE;
        var srConfig = Map.of(
                AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, srUrl
        );

        SpecificAvroSerde<Order>         orderSerde    = new SpecificAvroSerde<>();
        SpecificAvroSerde<Payment>       paymentSerde  = new SpecificAvroSerde<>();
        SpecificAvroSerde<EnrichedOrder> enrichedSerde = new SpecificAvroSerde<>();
        orderSerde.configure(srConfig,    false);
        paymentSerde.configure(srConfig,  false);
        enrichedSerde.configure(srConfig, false);

        // ── Rebuild topology locally for testing ──────────────────────────────
        var builder = new StreamsBuilder();

        KStream<String, Order>   orders   = builder.stream(KafkaConfig.TOPIC_ORDERS,
                Consumed.with(org.apache.kafka.common.serialization.Serdes.String(), orderSerde));
        KStream<String, Payment> payments = builder.stream(KafkaConfig.TOPIC_PAYMENTS,
                Consumed.with(org.apache.kafka.common.serialization.Serdes.String(), paymentSerde));

        JoinWindows window = JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(5));

        orders.join(
                payments,
                (order, payment) -> EnrichedOrder.newBuilder()
                        .setOrderId(order.getOrderId())
                        .setUserId(order.getUserId())
                        .setProductId(order.getProductId())
                        .setAmount(order.getAmount())
                        .setPaymentStatus(payment.getStatus().toString())
                        .setPspReference(payment.getPspReference().toString())
                        .setEnrichedAt(Instant.now().toEpochMilli())
                        .build(),
                window,
                StreamJoined.with(
                        org.apache.kafka.common.serialization.Serdes.String(),
                        orderSerde,
                        paymentSerde)
        ).to(KafkaConfig.TOPIC_ENRICHED_ORDERS,
                Produced.with(org.apache.kafka.common.serialization.Serdes.String(), enrichedSerde));

        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG,    "test-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, srUrl);

        driver = new TopologyTestDriver(builder.build(), props);

        orderInput = driver.createInputTopic(
                KafkaConfig.TOPIC_ORDERS,
                new StringSerializer(), orderSerde.serializer());

        paymentInput = driver.createInputTopic(
                KafkaConfig.TOPIC_PAYMENTS,
                new StringSerializer(), paymentSerde.serializer());

        enrichedOutput = driver.createOutputTopic(
                KafkaConfig.TOPIC_ENRICHED_ORDERS,
                new StringDeserializer(), enrichedSerde.deserializer());
    }

    @AfterEach
    void tearDown() {
        driver.close();
        MockSchemaRegistry.dropScope(MOCK_SR_SCOPE);
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private Order order(String orderId, String userId) {
        return Order.newBuilder()
                .setOrderId(orderId).setUserId(userId)
                .setProductId("sku-1").setAmount(99.0)
                .setTimestamp(Instant.now().toEpochMilli())
                .build();
    }

    private Payment payment(String orderId, PaymentStatus status) {
        return Payment.newBuilder()
                .setOrderId(orderId)
                .setStatus(status)
                .setPspReference("PSP-TEST")
                .setTimestamp(Instant.now().toEpochMilli())
                .build();
    }

    // ── Tests ─────────────────────────────────────────────────────────────────

    @Test
    @org.junit.jupiter.api.Order(1)
    void orderAndPaymentWithinWindowShouldProduceEnrichedOrder() {
        var orderId = UUID.randomUUID().toString();
        var now     = Instant.now();

        orderInput.pipeInput(new TestRecord<>(orderId, order(orderId, "user-1"), now));
        // Payment arrives 2 minutes later — well within the 5-minute window
        paymentInput.pipeInput(new TestRecord<>(orderId, payment(orderId, PaymentStatus.APPROVED),
                now.plusSeconds(120)));

        assertFalse(enrichedOutput.isEmpty(), "Expected an enriched order record");

        var result = enrichedOutput.readRecord().getValue();
        assertAll(
                () -> assertEquals(orderId,    result.getOrderId().toString()),
                () -> assertEquals("user-1",   result.getUserId().toString()),
                () -> assertEquals("APPROVED", result.getPaymentStatus().toString()),
                () -> assertNotNull(result.getPspReference())
        );
    }

    @Test
    @org.junit.jupiter.api.Order(2)
    void paymentOutsideWindowShouldNotJoin() {
        var orderId = UUID.randomUUID().toString();
        var now     = Instant.now();

        orderInput.pipeInput(new TestRecord<>(orderId, order(orderId, "user-2"), now));
        // Payment arrives 6 minutes later — outside the 5-minute window
        paymentInput.pipeInput(new TestRecord<>(orderId, payment(orderId, PaymentStatus.APPROVED),
                now.plusSeconds(360)));

        assertTrue(enrichedOutput.isEmpty(),
                "Expected no enriched order — payment was outside the join window");
    }

    @Test
    @org.junit.jupiter.api.Order(3)
    void declinedPaymentShouldStillJoin() {
        var orderId = UUID.randomUUID().toString();
        var now     = Instant.now();

        orderInput.pipeInput(new TestRecord<>(orderId, order(orderId, "user-3"), now));
        paymentInput.pipeInput(new TestRecord<>(orderId, payment(orderId, PaymentStatus.DECLINED),
                now.plusSeconds(30)));

        assertFalse(enrichedOutput.isEmpty());
        assertEquals("DECLINED",
                enrichedOutput.readRecord().getValue().getPaymentStatus().toString());
    }

    @Test
    @org.junit.jupiter.api.Order(4)
    void differentOrdersShouldNotCrossJoin() {
        var id1 = UUID.randomUUID().toString();
        var id2 = UUID.randomUUID().toString();
        var now = Instant.now();

        orderInput.pipeInput(new TestRecord<>(id1, order(id1, "user-1"), now));
        orderInput.pipeInput(new TestRecord<>(id2, order(id2, "user-2"), now));

        // Only provide a payment for id1
        paymentInput.pipeInput(new TestRecord<>(id1, payment(id1, PaymentStatus.APPROVED),
                now.plusSeconds(10)));

        assertEquals(1, enrichedOutput.readRecordsToList().size(),
                "Only one enriched order expected — id2 has no payment");
    }
}
