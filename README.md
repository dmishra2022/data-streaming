# Real-Time Fraud Detection with Apache Spark / Flink & Kafka

A real-time fraud detection pipeline built using **Apache Spark Structured Streaming** *or* **Apache Flink DataStream API**, **Apache Kafka (KRaft mode)**, and **Docker Compose**.

The system simulates high-throughput financial transactions, streams them into Kafka, analyzes patterns using the streaming engine of your choice, flags suspicious behavior based on rule-based heuristics, and streams enriched fraud alerts downstream to consumers and monitoring dashboards.

Both engines are drop-in interchangeable: the producer, Kafka topics, alert schema, and consumer are shared, so switching engines requires no changes anywhere else in the stack.

---

## 🏛 Architecture Overview

```mermaid
graph TD
    subgraph ingestion [1 - Ingestion Layer]
        P["Transaction Producer<br/>producer/transaction_producer.py"]
        IK["Init Kafka<br/>init-kafka/init-topics.sh"]
    end

    subgraph messaging [2 - Message Broker - Apache Kafka KRaft]
        K1["Topic: transactions<br/>3 partitions"]
        K2["Topic: fraud-alerts<br/>2 partitions"]
        KUI["Kafka UI<br/>localhost:8080"]
    end

    subgraph sparkEngine [3a - Spark Engine - profile spark]
        SM["Spark Master<br/>port 7077, UI 8081"]
        SW["Spark Worker<br/>2 cores / 2GB"]
        SFD["Spark Streaming Job<br/>spark-streaming/fraud_detector.py"]
    end

    subgraph flinkEngine [3b - Flink Engine - profile flink]
        FJM["Flink JobManager<br/>UI 8083"]
        FTM["Flink TaskManager<br/>2 slots / 2GB"]
        FFD["Flink DataStream Job<br/>flink-streaming/FraudDetector.java"]
    end

    subgraph consumption [4 - Alert and Downstream Layer]
        C["Alert Consumer<br/>consumer/alert_consumer.py"]
        CONSOLE["Console Logs<br/>stdout"]
    end

    IK -->|Creates Topics| K1
    IK -->|Creates Topics| K2
    P -->|Produces JSON Transactions| K1

    K1 -->|readStream| SFD
    K1 -->|KafkaSource| FFD

    SM <-->|Coordinates Tasks| SW
    SFD <-->|Runs On| SM
    SFD -->|Publishes Fraud Events| K2
    SFD -->|Outputs Microbatches| CONSOLE

    FJM <-->|Schedules Tasks| FTM
    FFD <-->|Submits To| FJM
    FFD -->|KafkaSink| K2
    FFD -->|print sink| CONSOLE

    K2 -->|Consumes Alerts| C

    KUI -.->|Monitors| K1
    KUI -.->|Monitors| K2
```

> Only ONE of the Spark or Flink engine subgraphs is active at a time, controlled by the Docker Compose profile you start (`make start-spark` or `make start-flink`).

---

## 🔄 End-to-End Sequence Flow

```mermaid
sequenceDiagram
    autonumber
    participant Init as Init-Kafka
    participant KB as Kafka Broker
    participant TP as Transaction Producer
    participant SJ as Streaming Job
    participant EC as Engine Cluster
    participant AC as Alert Consumer

    Note over Init,KB: Step 1 - Topic Provisioning
    Init->>KB: Create topics transactions and fraud-alerts

    Note over TP,KB: Step 2 - Transaction Ingestion
    loop Every 0.5 seconds
        TP->>TP: Generate transaction (amount, user, merchant, geo, device)
        TP->>KB: Produce JSON to transactions topic
    end

    Note over SJ,EC: Step 3 - Stream Processing (Spark microbatch OR Flink per-event)
    SJ->>EC: Register streaming job / DAG
    loop Continuous - Spark 5 to 10 sec / Flink per record
        SJ->>KB: Read from transactions topic
        KB-->>SJ: Deliver records
        SJ->>SJ: Parse JSON and assign event_time
        SJ->>SJ: Apply fraud rules (Amount, Location, Velocity, Explicit)
        SJ->>SJ: Filter where fraud_score is at least 0.5
        SJ->>SJ: Emit debug summary to console
        SJ->>KB: Write alerts to fraud-alerts topic
        SJ->>SJ: Checkpoint offsets and state
    end

    Note over KB,AC: Step 4 - Alert Consumption
    loop Continuous polling
        AC->>KB: Poll fraud-alerts (group alert-group)
        KB-->>AC: Deliver alert records
        AC->>AC: Determine severity - HIGH or MEDIUM
        AC->>AC: Log formatted security alert banner
    end
```

---

## 🧩 Component Breakdown

| Component | Technology | Description |
| :--- | :--- | :--- |
| **Kafka Broker** | Apache Kafka (KRaft) | High-throughput distributed event broker operating without ZooKeeper. |
| **Kafka UI** | `provectuslabs/kafka-ui` | Web-based management console for Kafka topics, consumer lag, and payload inspection. |
| **Init Kafka** | Bash / Kafka CLI | One-shot initialization script to ensure required topics and partitions exist. |
| **Transaction Producer** | Python (`kafka-python`, `faker`) | Simulates 100 realistic user profiles and continuously produces transactions with ~3% injected fraud anomalies. |
| **Spark Master & Worker** | Apache Spark 3.4.0 | Standalone distributed cluster manager and compute worker nodes. |
| **Spark Streaming Job** | PySpark Structured Streaming | Microbatch stream processor applying real-time fraud heuristics and Kafka dual-sinking. |
| **Alert Consumer** | Python (`kafka-python`) | Consumes detected fraud alerts from `fraud-alerts` and formats them by alert severity (`HIGH` / `MEDIUM`). |

---

## 🛡️ Fraud Detection Rules

Incoming transactions are evaluated in real-time across multiple risk factors:

| Rule | Detection Trigger | Risk Score | Flag Applied |
| :--- | :--- | :--- | :--- |
| **Amount Spike** | `amount > $1,000` | `0.85` | `AMOUNT_SPIKE` |
| **High-Risk Location** | Transaction origin in high-risk list (`RU`, `CN`, `NG`, `VN`, `KP`, `IR`) | `0.75` | `LOCATION_MISMATCH` |
| **High Velocity** | `velocity_flag == True` (burst of transactions in milliseconds) | `0.70` | `HIGH_VELOCITY` |
| **Pre-Flagged Anomalies** | Explicit `fraud_type` simulation injected | `0.80` | Assigned `fraud_type` |

Transactions with **`fraud_score >= 0.5`** are flagged as fraudulent and sent downstream.

---

## 📦 Data Schemas

### 1. Raw Ingested Transaction (`transactions` topic)
```json
{
  "transaction_id": "1d0e9029-b9fe-44a0-b37d-5f3aaaa58c92",
  "user_id": "user_45c1f477",
  "timestamp": "2026-08-16T17:41:47.123Z",
  "event_time": 1786902107123,
  "amount": 1420.50,
  "currency": "USD",
  "merchant": "Apple Store",
  "location": "US",
  "payment_method": "credit_card",
  "card_last4": "4821",
  "device_id": "device_24",
  "ip_address": "194.226.54.12",
  "fraud_type": "amount_spike",
  "fraud_score": 0.85,
  "velocity_flag": false
}
```

### 2. Enriched Fraud Alert (`fraud-alerts` topic)
```json
{
  "transaction_id": "1d0e9029-b9fe-44a0-b37d-5f3aaaa58c92",
  "user_id": "user_45c1f477",
  "event_timestamp": "2026-08-16 17:41:47",
  "amount": 1420.50,
  "merchant": "Apple Store",
  "location": "US",
  "fraud_score": 0.85,
  "fraud_flags": "AMOUNT_SPIKE",
  "device_id": "device_24",
  "detection_time": "2026-08-16 17:41:48.512"
}
```

---

## 🚀 Getting Started

### Prerequisites
- [Docker](https://docs.docker.com/get-docker/) & [Docker Compose](https://docs.docker.com/compose/)
- `make` (optional, for convenience commands)

### Running the Application

Pick ONE engine to run (they share Kafka + producer + consumer, so running both at the same time would duplicate alerts).

1. **Build Docker images for the engine you want:**
   ```bash
   make build-spark   # or: make build-flink   (or: make build for both)
   ```

2. **Start the shared stack + the engine of your choice:**
   ```bash
   make start-spark   # OR
   make start-flink
   ```

3. **View live streaming logs:**
   ```bash
   make logs           # everything
   make logs-spark     # just the Spark streaming job
   make logs-flink     # Flink TaskManager (job stdout) + submitter
   ```
   *To inspect a specific service, run:* `docker-compose logs -f <service>` (e.g. `spark-streaming`, `flink-taskmanager`, `consumer`).

4. **Stop all services (both profiles):**
   ```bash
   make stop
   ```

5. **Clean containers, volumes, and dangling images:**
   ```bash
   make clean
   ```

---

## 🌐 Web Dashboards

Once started, access the web dashboards locally:

- **Kafka UI** (always): [http://localhost:8080](http://localhost:8080)
  - View real-time message flow on `transactions` and `fraud-alerts`.
  - Monitor consumer group offsets and partitions.
- **Spark Master UI** (when running `make start-spark`): [http://localhost:8081](http://localhost:8081)
  - View active Structured Streaming microbatches.
  - Monitor throughput, memory, and worker allocation.
- **Spark Worker UI** (when running `make start-spark`): [http://localhost:8082](http://localhost:8082)
- **Flink JobManager UI** (when running `make start-flink`): [http://localhost:8083](http://localhost:8083)
  - Inspect the running job graph, per-operator backpressure, and watermarks.
  - Trigger savepoints or inspect checkpoint history.

---

## 📁 Repository Structure

```
├── docker-compose.yml            # Kafka, Spark (profile: spark), Flink (profile: flink), Producer, Consumer, UI
├── Makefile                      # Helper targets: build[-spark|-flink], start-spark, start-flink, stop, logs, clean
├── README.md                     # Project documentation and architecture guide
├── consumer/
│   ├── alert_consumer.py         # Kafka consumer formatting and processing fraud alerts
│   ├── Dockerfile
│   └── requirements.txt
├── init-kafka/
│   ├── init-topics.sh            # Auto-creates 'transactions' and 'fraud-alerts' topics
│   └── Dockerfile
├── producer/
│   ├── transaction_producer.py   # Generates continuous transactions and injects fraud
│   ├── Dockerfile
│   └── requirements.txt
├── spark-streaming/
│   ├── fraud_detector.py         # Spark Structured Streaming fraud detection engine (PySpark)
│   ├── Dockerfile
│   └── requirements.txt
└── flink-streaming/
    ├── pom.xml                   # Maven build (Flink 1.20, Java 11, shaded fat JAR)
    ├── Dockerfile                # Multi-stage: maven build + flink:1.20.0-java11 runtime
    ├── submit-job.sh             # Waits for JobManager, submits the fat JAR
    └── src/main/
        ├── java/com/frauddetection/
        │   ├── FraudDetector.java                     # Job DAG: KafkaSource -> keyBy -> process -> KafkaSink
        │   ├── model/Transaction.java                 # Input POJO (mirrors producer schema)
        │   ├── model/FraudAlert.java                  # Output POJO (matches Spark alert layout)
        │   ├── serde/TransactionDeserializer.java     # Jackson JSON -> Transaction
        │   ├── serde/FraudAlertSerializer.java        # FraudAlert -> JSON, keyed by user_id
        │   └── function/FraudDetectionProcessFunction.java  # Rules + stateful per-user velocity
        └── resources/log4j2.properties
```

---

## 🔀 Choosing an Engine: Spark vs Flink

This project ships **two interchangeable stream processing implementations** against the same Kafka topics and the same alert schema. Pick whichever engine you want to run:

```bash
make start-spark   # PySpark Structured Streaming
make start-flink   # Java Flink DataStream API
```

Both consume from `transactions`, apply the same fraud rules (amount spike, high-risk location, velocity, explicit fraud type, `fraud_score >= 0.5`), and publish alerts to `fraud-alerts` in an identical JSON layout, so the existing consumer works unchanged.

### How the Flink implementation differs from Spark

| Dimension | Spark Structured Streaming ([`spark-streaming/fraud_detector.py`](spark-streaming/fraud_detector.py)) | Flink DataStream API ([`flink-streaming/src/main/java/com/frauddetection/FraudDetector.java`](flink-streaming/src/main/java/com/frauddetection/FraudDetector.java)) |
| :--- | :--- | :--- |
| **Execution model** | Micro-batch: plans + runs a small job every 5–10 s trigger. | Long-running dataflow graph; each record streams through operators one at a time. |
| **Latency** | Bounded by the trigger interval (seconds). | Sub-second, per-event. |
| **Time semantics** | Uses processing time by default here. | Event-time watermarks on `event_time`, bounded out-of-orderness = 30 s, handles the producer's 5% late events natively. |
| **State** | Stateless per row; per-user aggregates require windowed shuffles and checkpoints. | First-class keyed state (`ValueState`, `ListState`, `MapState`) local to each task slot. This job uses `ValueState<Long>` + event-time timers for a per-user 10 s velocity counter. |
| **Consistency** | At-least-once against Kafka in this config; exactly-once needs idempotent sinks. | End-to-end exactly-once available via checkpointed transactional Kafka sink (configured `AT_LEAST_ONCE` here for simplicity — flip `DeliveryGuarantee` to enable EOS). |
| **Backpressure** | Handled at trigger boundaries. | Credit-based, fine-grained, propagated through every operator. |
| **API** | Declarative DataFrame + SQL, Python. | Imperative `KeyedProcessFunction` + typed operators, Java. |
| **Deployment unit** | Single `.py` submitted via `spark-submit`. | Fat JAR submitted via `flink run` to a persistent JobManager + TaskManagers. |
| **Cluster shape** | `spark-master` + `spark-worker` (2 cores / 2 GB). | `flink-jobmanager` + `flink-taskmanager` (2 slots / 2 GB). |

### Advantages of Flink for this workload

- **Lower and more predictable latency.** Per-event processing beats a 5–10 s micro-batch trigger when you actually need to block fraudulent transactions in real time.
- **Rich, cheap per-key state.** The velocity rule (5+ transactions per user in a 10 s event-time window) is a single `ValueState<Long>` plus a timer, sitting locally on the operator — no repeated shuffles or aggregation joins.
- **Native event-time + watermarks.** The producer already emits ~5% late events (see [`producer/transaction_producer.py`](producer/transaction_producer.py) lines 94–96); Flink treats them correctly out of the box with `WatermarkStrategy.forBoundedOutOfOrderness(30s)` and can route late data to side outputs.
- **True exactly-once end-to-end** with Kafka via transactional sinks + checkpoint barriers, without requiring the sink to be idempotent.
- **Backpressure and observability** propagate through the whole pipeline, visible per-operator in the Flink UI ([http://localhost:8083](http://localhost:8083)).

### Disadvantages / trade-offs

- **Higher operational complexity.** JobManager + TaskManager + checkpoints + savepoints (vs. a single `spark-submit`).
- **JVM build step.** Maven + fat JAR + shaded dependencies — PySpark's single `.py` file is objectively simpler for iteration.
- **Smaller ad-hoc SQL / ML ecosystem.** Spark MLlib, Delta Lake, and interactive DataFrame exploration are more mature.
- **Overkill for batch or infrequent micro-batch workloads.** If your SLA is minutes rather than seconds, Spark's cost/complexity envelope is lower.
- **More cognitive load.** Keyed state, watermarks, checkpoint config, and Java types raise the barrier to a first successful job compared to a few lines of PySpark.
