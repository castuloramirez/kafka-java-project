# Kafka Order Processing System

A complete, production-flavoured Apache Kafka demo using **Java 25**.
Covers every core concept: **Producer/Consumer**, **Topics**, **Partitioning**,
**Kafka Streams**, and **Schema Registry** — wired together as a realistic
order-processing pipeline.

---

## Table of contents

1. [Architecture](#architecture)
2. [Prerequisites](#prerequisites)
3. [Project layout](#project-layout)
4. [Running with Docker](#running-with-docker)
5. [Opening in IntelliJ IDEA](#opening-in-intellij-idea)
6. [Running from IntelliJ](#running-from-intellij)
7. [Running from the terminal](#running-from-the-terminal)
8. [Key concepts explained](#key-concepts-explained)
9. [Observing the pipeline](#observing-the-pipeline)
10. [Troubleshooting](#troubleshooting)

---

## Architecture

```
  ┌───────────────────────────────────────────────────────────────────────┐
  │  Schema Registry  (localhost:8081)                                    │
  │  Validates Avro schemas for Order, Payment, EnrichedOrder             │
  └───────────────────┬───────────────────────────────────────────────────┘
                      │ schema check (produce/consume)
  ┌────────────┐      ▼       ┌─────────────────────────────────────────┐
  │ Order API  │──────────►  │  Topic: orders   (3 partitions)          │
  │ (Producer) │             │  Key: orderId → consistent partition      │
  └────────────┘             └───────────────────────┬─────────────────┘
                                                     │
  ┌────────────┐             ┌─────────────────────────────────────────┐  │
  │ Payment Svc│──────────►  │  Topic: payments (3 partitions)          │  │
  │ (Producer) │             │  Key: orderId → same partition as order  │  │
  └────────────┘             └───────────────────────┬─────────────────┘  │
                                                     │                    │
                             ┌───────────────────────▼────────────────────┘
                             │  Kafka Streams: OrderEnrichmentTopology     │
                             │  • 5-min windowed inner join (orderId key)  │
                             │  • 1-min tumbling count per user            │
                             │  • Exactly-once semantics                   │
                             └───────────────────────┬─────────────────────┘
                                                     │
                             ┌─────────────────────────────────────────┐
                             │  Topic: enriched-orders (2 partitions)   │
                             └──────────┬─────────────┬────────────────┘
                                        │             │
                             ┌──────────▼───┐  ┌──────▼──────────────────┐
                             │ fulfillment-  │  │  analytics-group        │
                             │ group         │  │  (independent copy)     │
                             │ Worker 1 + 2  │  │  Worker 1               │
                             └──────────────┘  └─────────────────────────┘
```

### Data flow

1. `OrderProducer` publishes Avro `Order` events keyed by `orderId`.
2. `PaymentProducer` publishes Avro `Payment` events with the same key.
3. `OrderEnrichmentTopology` (Kafka Streams) joins them in a 5-minute window
   and writes `EnrichedOrder` events to `enriched-orders`.
4. `EnrichedOrderConsumer` instances in two independent consumer groups
   consume the enriched events and apply business logic.

---

## Prerequisites

| Tool | Version | Notes |
|------|---------|-------|
| Java | 25 | Enable preview features with `--enable-preview` |
| Maven | 3.9+ | Or use the `./mvnw` wrapper if you add one |
| Docker | 24+ | Docker Desktop or Rancher Desktop |
| Docker Compose | 2.20+ | Bundled with Docker Desktop |
| IntelliJ IDEA | 2024.1+ | Community or Ultimate |

> **Java 25 on macOS/Linux**
> ```bash
> sdk install java 25-open   # via SDKMAN
> # or download from https://jdk.java.net/25/
> ```

---

## Project layout

```
kafka-java/
├── docker/
│   └── docker-compose.yml          ← Kafka, ZooKeeper, Schema Registry, UI
├── src/
│   └── main/
│       ├── java/com/example/kafka/
│       │   ├── Main.java                       ← Entry point
│       │   ├── config/
│       │   │   ├── KafkaConfig.java            ← All constants
│       │   │   └── TopicAdmin.java             ← Creates topics
│       │   ├── producer/
│       │   │   ├── OrderProducer.java          ← Avro + Schema Registry
│       │   │   └── PaymentProducer.java
│       │   ├── consumer/
│       │   │   └── EnrichedOrderConsumer.java  ← Consumer group demo
│       │   └── streams/
│       │       └── OrderEnrichmentTopology.java ← Streams join + windowing
│       └── resources/
│           ├── avro/
│           │   ├── Order.avsc
│           │   ├── Payment.avsc
│           │   └── EnrichedOrder.avsc
│           └── logback.xml
└── pom.xml
```

---

## Running with Docker

### Step 1 — Start infrastructure

```bash
cd kafka-java/docker
docker compose up -d
```

Wait until all services are healthy (≈ 30 seconds):

```bash
docker compose ps
# NAME              STATUS
# zookeeper         Up (healthy)
# broker            Up (healthy)
# schema-registry   Up (healthy)
# kafka-ui          Up
```

You can also watch the broker logs:

```bash
docker compose logs -f broker
```

### Step 2 — Verify connectivity (optional)

```bash
# List topics (should be empty before the app runs)
docker exec broker kafka-topics --list --bootstrap-server localhost:9092

# Open the UI dashboard
open http://localhost:8080
```

### Step 3 — Build the application

```bash
cd kafka-java          # project root
mvn clean package -q
```

The fat JAR lands at `target/kafka-order-processing-1.0.0.jar`.

### Step 4 — Run the application

```bash
java --enable-preview \
     -jar target/kafka-order-processing-1.0.0.jar
```

You should see log output like:

```
09:12:01.042 [main] INFO  c.e.kafka.Main - [Step 1] Creating topics…
09:12:01.318 [main] INFO  c.e.kafka.config.TopicAdmin - ✔ Topic created: orders
09:12:01.321 [main] INFO  c.e.kafka.config.TopicAdmin - ✔ Topic created: payments
09:12:01.323 [main] INFO  c.e.kafka.config.TopicAdmin - ✔ Topic created: enriched-orders
09:12:01.330 [main] INFO  c.e.kafka.Main - [Step 2] Starting Kafka Streams…
09:12:04.210 [main] INFO  c.e.kafka.Main - [Step 3] Starting consumer groups…
09:12:04.310 [Thread-1] INFO  c.e.kafka.consumer.EnrichedOrderConsumer - [Worker 1][Group: fulfillment-group] Assigned partitions: [enriched-orders-0]
09:12:04.311 [Thread-2] INFO  c.e.kafka.consumer.EnrichedOrderConsumer - [Worker 2][Group: fulfillment-group] Assigned partitions: [enriched-orders-1]
09:12:04.312 [Thread-3] INFO  c.e.kafka.consumer.EnrichedOrderConsumer - [Worker 1][Group: analytics-group] Assigned partitions: [enriched-orders-0, enriched-orders-1]
09:12:04.400 [main] INFO  c.e.kafka.Main - [Step 4] Producing orders and payments…
```

### Step 5 — Tear down

```bash
# Stop everything, keep volumes (data survives)
docker compose stop

# Stop and remove volumes (clean slate)
docker compose down -v
```

---

## Opening in IntelliJ IDEA

### 1. Open the project

- **File → Open** → select the `kafka-java/` directory (the one containing `pom.xml`).
- IntelliJ detects the Maven project and imports dependencies automatically.
  This may take a minute on first open.

### 2. Set Java 25 SDK

1. **File → Project Structure** (`⌘;` on macOS / `Ctrl+Alt+Shift+S` on Windows/Linux)
2. **Project → SDK** → click **Add SDK → Download JDK**
3. Choose **Version 25**, vendor **OpenJDK** → **Download**
4. Set **Language level** to `25 (Preview)`
5. Click **OK**

### 3. Enable Maven Avro code generation

The Avro Maven plugin generates Java classes from `.avsc` schemas during
the `generate-sources` phase.  Trigger it once so IntelliJ sees the classes:

```bash
mvn generate-sources
```

Then in IntelliJ: **right-click `pom.xml` → Maven → Reload Project**

The generated classes appear under `target/generated-sources/avro/`.
Mark the folder as a source root if IntelliJ doesn't do it automatically:
**right-click the folder → Mark Directory as → Generated Sources Root**.

### 4. Load run configurations

The file `.idea/runConfigurations/Run_All.xml` is already committed.
IntelliJ loads it automatically.  You will see three configurations in the
**Run/Debug Configurations** dropdown:

| Name | What it runs |
|------|--------------|
| `▶ Run Full Demo` | `Main.main()` — full end-to-end pipeline |
| `📤 Producer Only` | Only the producer step |
| `📥 Consumer Only` | Only the consumer step |

---

## Running from IntelliJ

1. Make sure Docker services are running (`docker compose up -d`).
2. Select **`▶ Run Full Demo`** from the run configuration dropdown.
3. Click the green **Run** button (or press `Shift+F10`).
4. Watch the **Run** tool window for the pipeline output.

> **Tip:** Open the Kafka UI at [http://localhost:8080](http://localhost:8080)
> in a browser while the app runs.  You can inspect topics, partitions,
> consumer group offsets, and registered schemas in real time.

---

## Running from the terminal

```bash
# Build
mvn clean package -q

# Run
java --enable-preview \
     -jar target/kafka-order-processing-1.0.0.jar

# Override infrastructure URLs if needed
KAFKA_BOOTSTRAP_SERVERS=my-broker:9092 \
SCHEMA_REGISTRY_URL=http://my-registry:8081 \
java --enable-preview -jar target/kafka-order-processing-1.0.0.jar
```

---

## Key concepts explained

### Topics and partitions

```
Topic: orders   [P0] [P1] [P2]
                 ↑    ↑    ↑
                 hash(orderId) % 3 → deterministic routing
```

Each partition is an ordered, immutable log.  Messages in the same partition
are always consumed in order.  Keying by `orderId` guarantees that all events
for one order land in the same partition — critical for the Streams join.

### Consumer groups

```
fulfillment-group:
  Worker 1 → reads P0
  Worker 2 → reads P1

analytics-group:
  Worker 1 → reads P0 + P1   (independent — gets its own copy)
```

Each consumer group maintains its own committed offsets.  Adding a consumer
to a group triggers a rebalance; Kafka redistributes partitions so no two
workers in the same group read the same partition.

### Schema Registry

The Avro serializer registers schemas under subjects named `<topic>-value`.
The wire format is:

```
[0x00][schema_id: 4 bytes][avro binary payload]
```

Consumers look up the schema ID to deserialize correctly.  Schema
compatibility (BACKWARD by default) ensures old consumers can still read
messages produced with a new schema.

### Kafka Streams join

The windowed join works as follows:

```
orders  stream:   A(t=0)  B(t=1)  C(t=2)
payments stream:  A(t=2)  C(t=3)  B(t=6)

Window = 5 min:
  A joins at t=2  (|2-0| = 2 min  ✔ within window)
  C joins at t=3  (|3-2| = 1 min  ✔)
  B joins at t=6  (|6-1| = 5 min  ✔ — right on the boundary)
```

Result events flow to `enriched-orders`.

---

## Observing the pipeline

| URL | What you see |
|-----|-------------|
| http://localhost:8080 | Kafka UI — topics, messages, consumer groups, schemas |
| http://localhost:8081/subjects | Schema Registry REST API — registered subjects |
| http://localhost:8081/subjects/orders-value/versions/latest | Schema JSON |

Useful CLI commands:

```bash
# Consume from enriched-orders (raw bytes — use UI for Avro)
docker exec broker kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic enriched-orders \
  --from-beginning

# Show consumer group lag
docker exec broker kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe --group fulfillment-group

# List registered schemas
curl http://localhost:8081/subjects
```

---

## Troubleshooting

| Symptom | Fix |
|---------|-----|
| `Connection refused localhost:9092` | Run `docker compose up -d` and wait for `broker` to be healthy |
| `Schema Registry connection refused` | The `schema-registry` container may still be starting; retry after 15 s |
| `ClassNotFoundException: Order` | Run `mvn generate-sources` to generate Avro classes |
| `--enable-preview required` | Add `--enable-preview` to VM options in the run configuration |
| Topics not created | Check `TopicAdmin` logs; ensure `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` hasn't been overridden |
| Streams stuck in REBALANCING | Previous run left zombie consumer; run `docker compose down -v && docker compose up -d` |

---

## License

MIT — free to use, modify, and distribute.
