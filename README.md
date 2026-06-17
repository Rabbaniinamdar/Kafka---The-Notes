# 📨 Kafka — Complete Interview Preparation Guide
> Targeted at **2.5+ Years of Experience** | Spring Boot + Java focus | Real CitiCore project examples

---

## 📋 Table of Contents

1. [What is Kafka?](#1-what-is-kafka)
2. [Kafka Cluster & Broker](#2-kafka-cluster--broker)
3. [Topic](#3-topic)
4. [Partitions](#4-partitions)
5. [Replication — Leader & Follower](#5-replication--leader--follower)
6. [Producer](#6-producer)
7. [Consumer](#7-consumer)
8. [Consumer Group](#8-consumer-group)
9. [Offset](#9-offset)
10. [Acknowledgement Modes](#10-acknowledgement-modes)
11. [Serialization & Deserialization](#11-serialization--deserialization)
12. [Idempotency](#12-idempotency)
13. [Retry Mechanism](#13-retry-mechanism)
14. [Dead Letter Queue (DLQ)](#14-dead-letter-queue-dlq)
15. [Transactional Outbox Pattern](#t`5-ransactional-outbox-pattern)
16. [Kafka vs RabbitMQ](#15-kafka-vs-rabbitmq)
17. [Common Interview Questions](#16-common-interview-questions)

---

## 1. What is Kafka?

Apache Kafka is a **distributed, fault-tolerant, high-throughput event streaming platform**. It was originally built at LinkedIn and later open-sourced under the Apache Software Foundation. At its core, Kafka acts as a **distributed commit log** — a system that durably stores a sequence of records (called events or messages) and allows multiple consumers to read them independently at their own pace.

The key mental model to carry into any interview is this: Kafka is **not a traditional message queue**. In a traditional queue like RabbitMQ, once a consumer reads a message it is deleted. In Kafka, messages are **retained on disk** for a configurable period (default 7 days), and any number of consumers can read the same message at different times. This fundamentally changes how you design systems around it.

Kafka is built on three core guarantees:

- **Durability** — messages are written to disk and replicated across multiple brokers
- **Ordering** — messages within a single partition are always delivered in the order they were written
- **Scalability** — topics are split into partitions that can be distributed across brokers and consumed in parallel

In the **CitiCore Banking Platform**, Kafka serves as the backbone of the entire saga pattern. Every step of a fund transfer — debit, credit, reversal, notification — is coordinated through Kafka topics. No service directly calls another service for these operations; they only emit and react to events. This keeps every service independently deployable and loosely coupled.

```
Traditional REST (tight coupling):
TransactionService ──HTTP──▶ AccountService ──HTTP──▶ NotificationService
   (if AccountService is down, entire flow breaks)

Kafka Event-Driven (loose coupling):
TransactionService ──▶ [Kafka Topic] ◀── AccountService
                                     ◀── NotificationService
   (each service operates independently, at its own pace)
```

---

## 2. Kafka Cluster & Broker

### Broker

A **Kafka broker** is simply a server — a JVM process running the Kafka software — that stores topic partitions and handles producer and consumer requests. Think of it as one node in the Kafka cluster. Each broker has a unique numeric ID (e.g., broker 1, broker 2, broker 3).

When a producer sends a message to a topic, it lands on one of the brokers. When a consumer polls for messages, it connects to the broker that holds the partition it's assigned to. Brokers handle:

- **Receiving messages** from producers
- **Storing messages** on disk in partition log files
- **Serving messages** to consumers
- **Replicating partitions** to other brokers for fault tolerance

### Kafka Cluster

A **Kafka cluster** is a group of brokers working together. The cluster provides horizontal scalability — you add more brokers to handle more traffic — and fault tolerance — if one broker dies, the others take over its leadership responsibilities.

```
┌──────────────────────────────────────────────────────────┐
│                     Kafka Cluster                        │
│                                                          │
│   ┌──────────┐    ┌──────────┐    ┌──────────┐          │
│   │ Broker 1 │    │ Broker 2 │    │ Broker 3 │          │
│   │          │    │          │    │          │          │
│   │ P0(Lead) │    │ P0(Rep)  │    │ P1(Lead) │          │
│   │ P1(Rep)  │    │ P2(Lead) │    │ P2(Rep)  │          │
│   │ P2(Rep)  │    │ P1(Rep)  │    │ P0(Rep)  │          │
│   └──────────┘    └──────────┘    └──────────┘          │
│                                                          │
│   ┌──────────────────────────────────────────────┐      │
│   │  ZooKeeper / KRaft (cluster coordination)    │      │
│   │  - tracks broker health                      │      │
│   │  - manages leader election                   │      │
│   │  - stores metadata                           │      │
│   └──────────────────────────────────────────────┘      │
└──────────────────────────────────────────────────────────┘
```

### ZooKeeper vs KRaft

Historically, Kafka depended on **Apache ZooKeeper** to manage cluster metadata, leader elections, and broker health tracking. As of Kafka 3.3+, Kafka introduced **KRaft mode** (Kafka Raft), which eliminates the ZooKeeper dependency entirely. The cluster controller responsibilities are now handled by a subset of Kafka brokers themselves using the Raft consensus protocol. This simplifies deployment significantly — one less moving part to manage and monitor.

In your local `docker-compose.yml` for CitiCore, you still use ZooKeeper because it's the most commonly seen configuration in enterprise setups running Kafka 2.x or early 3.x.

### Bootstrap Servers

When a producer or consumer starts, it needs to know the address of at least one broker to connect to. This is configured via `bootstrap.servers`. The client connects to this initial broker, downloads the full cluster metadata (all brokers, all topic-partition-to-broker mappings), and then communicates with the appropriate brokers directly.

```java
// In KafkaConfig.java — CitiCore
config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
```

This means even if you have 10 brokers, you only need to list one or two as bootstrap servers. The client discovers the rest automatically.

---

## 3. Topic

A **Kafka topic** is a named, ordered, and durable stream of records. It is the fundamental unit of data organisation in Kafka — similar to a table in a database, or a folder on a filesystem. Producers write records to a topic; consumers read records from a topic.

Topics are **append-only logs**. New records are always added to the end. Records are never deleted by consumers — they persist based on a retention policy (either time-based, like 7 days, or size-based, like 1 GB per partition). This is the foundational difference from a traditional queue.

### Topic Naming Convention

Topic names should be descriptive, kebab-case, and reflect the domain event they carry. In CitiCore:

```
transfer-requested-topic       ← a transfer has been requested
debit-success-topic            ← a debit completed successfully
debit-failed-topic             ← a debit failed
credit-success-topic           ← a credit completed successfully
credit-failed-topic            ← a credit failed
reversal-topic                 ← a reversal has been triggered
reversal-success-topic         ← a reversal completed
account-events-topic           ← account lifecycle events (created, debited, credited)
otp-topic                      ← OTP events for notifications
kyc-topic                      ← KYC status change events
transfer-requested-topic.DLT   ← dead letter topic (auto-created by Spring Kafka)
```

### Creating Topics

Topics are auto-created when a producer first writes to them if `auto.create.topics.enable=true` (the default). In production, you should disable auto-creation and create topics explicitly to control partition count and replication factor:

```bash
# Create topic with 3 partitions and replication factor 3
kafka-topics.sh --bootstrap-server localhost:9092 \
  --create \
  --topic transfer-requested-topic \
  --partitions 3 \
  --replication-factor 3

# List all topics
kafka-topics.sh --bootstrap-server localhost:9092 --list

# Describe a topic
kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe \
  --topic transfer-requested-topic
```

### Log Retention

```bash
# Keep messages for 7 days (default)
log.retention.hours=168

# Or configure per-topic
kafka-configs.sh --bootstrap-server localhost:9092 \
  --alter --entity-type topics \
  --entity-name transfer-requested-topic \
  --add-config retention.ms=604800000
```

---

## 4. Partitions

Partitions are the mechanism by which Kafka achieves **scalability and parallelism**. Every topic is divided into one or more partitions. Each partition is an ordered, immutable sequence of records stored as a log file on disk. Records within a partition are assigned a monotonically increasing integer called an **offset**.

```
Topic: transfer-requested-topic (3 partitions)

Partition 0:  [msg0] [msg1] [msg4] [msg7] ...
Partition 1:  [msg2] [msg5] [msg8] ...
Partition 2:  [msg3] [msg6] [msg9] ...
              offset:  0     1     2
```

### Why Partitions Matter

- **Parallelism**: Multiple consumers in a consumer group can read from different partitions simultaneously, multiplying throughput
- **Scalability**: Partitions can be distributed across different brokers in the cluster
- **Ordering**: Ordering is guaranteed **within** a partition, not across partitions

This last point is critically important. If you need all events for a particular account to be processed in order, you must ensure they all go to the same partition. You achieve this through the **partition key**.

### Partition Key

When a producer sends a message, it can specify a key. Kafka hashes the key and uses that hash to determine which partition the message goes to. All messages with the same key always go to the same partition, and therefore are always processed in order by the same consumer.

In CitiCore, we use `txnRef` as the partition key:

```java
// OutboxPublisher — transaction-service
kafkaTemplate.send(
    event.getTopic(),
    event.getAggregateId(),  // ← txnRef as key → same partition for same transaction
    event.getPayload()
);
```

This guarantees that all events for `CITI-TXN-001` — the debit, credit, reversal — always land on the same partition and are consumed in order. If we didn't specify a key, messages would be distributed in round-robin fashion and ordering would be lost.

### How Many Partitions?

The rule of thumb:

```
partitions = max(target throughput / producer throughput per partition,
                 target throughput / consumer throughput per partition)
```

In practice for most banking applications: **3 to 12 partitions** per topic is sufficient. More partitions = more parallelism, but also more overhead (more open file handles, more ZooKeeper znodes, more rebalancing time). Don't over-partition prematurely.

---

## 5. Replication — Leader & Follower

Replication is how Kafka achieves **fault tolerance**. If a broker dies and all your data was only on that broker, you lose everything. Replication ensures each partition is copied to multiple brokers.

### Replication Factor

The **replication factor** specifies how many total copies of each partition exist across the cluster. A replication factor of 3 means one leader + two followers.

```
Topic: transfer-requested-topic
Partitions: 3, Replication Factor: 3

Partition 0:  Leader on Broker 1 | Follower on Broker 2 | Follower on Broker 3
Partition 1:  Leader on Broker 3 | Follower on Broker 1 | Follower on Broker 2
Partition 2:  Leader on Broker 2 | Follower on Broker 3 | Follower on Broker 1
```

### Leader

Each partition has exactly **one leader** at any given time. The leader handles **all reads and writes** for that partition. Producers always write to the leader. Consumers (by default) always read from the leader. The leader is the single source of truth for that partition.

### Follower

Followers are **passive replicas**. They continuously fetch new records from their partition leader and store them locally. Followers never serve read or write requests directly — they exist only to be promoted to leader if the current leader fails.

### In-Sync Replicas (ISR)

The **ISR (In-Sync Replicas)** is the set of replicas that are fully caught up with the leader. If a follower falls too far behind (configurable via `replica.lag.time.max.ms`), it is removed from the ISR. Only replicas in the ISR are eligible to be elected as the new leader.

```
ISR = { Broker1(leader), Broker2(follower), Broker3(follower) }

Broker2 falls behind → ISR = { Broker1, Broker3 }
Broker1 dies → Broker3 is elected as new leader
ISR = { Broker3(leader) }
Broker1 comes back → catches up → ISR = { Broker3, Broker1 }
```

### Leader Election

When a leader broker crashes, the Kafka controller (another broker elected to manage the cluster) detects the failure via ZooKeeper/KRaft and promotes one of the ISR followers to be the new leader. This happens automatically and typically within seconds. Clients transparently reconnect to the new leader.

### `acks` Setting — Producer Durability

The producer's `acks` setting controls how many replicas must acknowledge a write before the producer considers it successful:

```java
// In CitiCore KafkaConfig.java
config.put(ProducerConfig.ACKS_CONFIG, "all");
```

| `acks` value | Meaning | Risk |
|---|---|---|
| `0` | Fire and forget — no ack waited for | Highest throughput, data loss possible |
| `1` | Leader writes to disk, sends ack | Leader dies before replication → data loss |
| `all` / `-1` | All ISR replicas must acknowledge | Strongest guarantee, no data loss |

In banking, you always use `acks=all`. The throughput overhead is acceptable compared to the cost of losing a financial transaction.

---

## 6. Producer

A **Kafka producer** is any application that publishes (writes) records to Kafka topics. In Spring Boot, this is abstracted through `KafkaTemplate`. Internally, the producer handles:

- **Serialization** of the key and value
- **Partitioning** — deciding which partition to send to
- **Batching** — grouping multiple records to send together for efficiency
- **Compression** — optionally compressing batches
- **Retries** — automatically retrying failed sends

### Producer Configuration in CitiCore

```java
// account-service / KafkaConfig.java
@Bean("stringProducerFactory")
public ProducerFactory<String, String> stringProducerFactory() {
    Map<String, Object> config = new HashMap<>();

    config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");

    // StringSerializer for outbox publisher — avoids double JSON encoding
    config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

    // Strongest durability — all ISR replicas must ack
    config.put(ProducerConfig.ACKS_CONFIG, "all");

    // Enable exactly-once producer semantics
    config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

    // Retry up to 10 times on transient failures
    config.put(ProducerConfig.RETRIES_CONFIG, 10);

    // Wait 1 second between retries
    config.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 1000);

    return new DefaultKafkaProducerFactory<>(config);
}

@Bean("stringKafkaTemplate")
public KafkaTemplate<String, String> stringKafkaTemplate() {
    return new KafkaTemplate<>(stringProducerFactory());
}
```

### Two KafkaTemplates — Why?

This is a question you will get asked. CitiCore has two separate `KafkaTemplate` beans:

```java
// 1. jsonKafkaTemplate — KafkaTemplate<String, Object>
//    Used by: DeadLetterPublishingRecoverer
//    Sends POJOs directly (e.g. DLQ recoverer sends error headers as Object)

// 2. stringKafkaTemplate — KafkaTemplate<String, String>
//    Used by: OutboxPublisher, DLQReplayService
//    Sends raw JSON strings from outbox table — no re-serialization
```

The critical reason for this split is the **outbox pattern**: the outbox stores the payload as a JSON string in the database. If you use `JsonSerializer` to send that string, Jackson sees it as a `String` type and wraps it in extra double quotes, producing `"\"{ ... }\""` instead of `{ ... }`. The consumer then receives a double-encoded value it cannot deserialise. Using `StringSerializer` sends the bytes of the string as-is — no extra wrapping.

```
JsonSerializer sends String "hello":  "\"hello\""  ← wrapped in quotes ❌
StringSerializer sends String "hello": "hello"      ← bytes as-is       ✅

JsonSerializer sends String '{"a":1}': '"{\\"a\\":1}"'  ← double encoded ❌
StringSerializer sends String '{"a":1}': '{"a":1}'      ← clean JSON     ✅
```

### Producer Internals — Batching and `linger.ms`

Producers don't send each message immediately. They buffer records in a **RecordAccumulator** and send them in batches for efficiency. `linger.ms` controls how long the producer waits for more records to accumulate before sending the batch (default 0 = send immediately). In high-throughput scenarios you'd set this to 5-20ms to allow bigger batches.

---

## 7. Consumer

A **Kafka consumer** is any application that reads records from Kafka topics. Unlike traditional message queues where the broker pushes messages to consumers, Kafka consumers **pull** records from brokers by polling. This pull model gives consumers full control over their read rate.

### Consumer Configuration in CitiCore

```java
// account-service / KafkaConfig.java
@Bean
public ConsumerFactory<String, String> stringConsumerFactory() {
    Map<String, Object> config = new HashMap<>();

    config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    config.put(ConsumerConfig.GROUP_ID_CONFIG, "account-group");

    // If this consumer group has never read this topic before,
    // start from the beginning (not just new messages)
    config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

    // We manage commits ourselves (MANUAL ack mode)
    config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

    // StringDeserializer — outbox sends raw JSON strings
    config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

    return new DefaultKafkaConsumerFactory<>(config);
}
```

### `@KafkaListener` — Consuming in Spring Boot

```java
// DebitConsumer.java — account-service
@KafkaListener(
    topics = "transfer-requested-topic",
    groupId = "account-debit-group"
)
public void onTransfer(String payload) {
    // ✅ Accept String — outbox sends raw JSON, not serialized POJO
    TransactionRequestedEvent event;
    try {
        event = objectMapper.readValue(payload, TransactionRequestedEvent.class);
    } catch (Exception e) {
        // Poison pill — log and return, don't rethrow
        // Rethrowing causes infinite retry of unparseable message
        System.out.println("❌ Failed to parse payload: " + e.getMessage());
        return;
    }

    try {
        accountService.debit(
            event.getFromAccount(),
            event.getAmount(),
            event.getTxnRef() + "_DEBIT",
            event.getAuthUserId(),
            ""
        );
        // Save success event to outbox
        saveToOutbox(new DebitSuccessEvent(...), event.getTxnRef(), "debit-success-topic");

    } catch (Exception ex) {
        // Business failure — save failure event to outbox
        saveToOutbox(new DebitFailedEvent(...), event.getTxnRef(), "debit-failed-topic");
    }
}
```

### Why Consumers Accept `String` Not POJO

This is a critical insight from CitiCore's real bug history. The outbox pattern stores events as JSON strings in the database. The `AccountOutboxPublisher` uses `StringSerializer` to send them. So on the wire, the value bytes represent a plain JSON string.

If the consumer is configured with `JsonDeserializer` expecting `TransactionRequestedEvent`, it tries to deserialise the JSON bytes into the POJO. But the bytes represent a JSON string (the value is `"{ ... }"` — a JSON string containing JSON), not a JSON object, so deserialisation fails with:

```
Cannot convert from [java.lang.String] to [TransactionRequestedEvent]
```

The fix is `StringDeserializer` on the consumer side, receiving the raw string, then manually calling `objectMapper.readValue(payload, TargetClass.class)` inside the listener. This gives you full control and clean error handling.

### `auto.offset.reset`

| Value | Behaviour |
|---|---|
| `earliest` | Start reading from the very first available record (offset 0) if no committed offset exists for this group |
| `latest` | Start reading only new records (skip all existing) if no committed offset exists |
| `none` | Throw exception if no committed offset exists |

In CitiCore, we use `earliest` to ensure no events are missed if the service was down when they were produced.

---

## 8. Consumer Group

A **consumer group** is a logical grouping of consumers that collectively consume a topic. Each partition is assigned to exactly one consumer within a group at any given time. This is Kafka's mechanism for parallel processing.

### How It Works

```
Topic: transfer-requested-topic (3 partitions)
Consumer Group: account-debit-group (3 consumers)

Consumer 1 → reads Partition 0
Consumer 2 → reads Partition 1
Consumer 3 → reads Partition 2

Each consumer independently reads its assigned partitions.
No two consumers in the same group read the same partition.
```

### Scaling Up and Down

```
3 partitions, 1 consumer:
Consumer 1 → reads Partition 0, 1, 2 (all partitions)

3 partitions, 2 consumers:
Consumer 1 → reads Partition 0, 1
Consumer 2 → reads Partition 2

3 partitions, 3 consumers (optimal):
Consumer 1 → Partition 0
Consumer 2 → Partition 1
Consumer 3 → Partition 2

3 partitions, 4 consumers (one idle):
Consumer 1 → Partition 0
Consumer 2 → Partition 1
Consumer 3 → Partition 2
Consumer 4 → idle ← cannot exceed partition count
```

This is the key rule: **you can never have more active consumers in a group than partitions in the topic**. Adding a 4th consumer when there are only 3 partitions results in that consumer sitting idle.

### Group Rebalancing

When a consumer joins or leaves a group (due to a crash, scale-up, or deployment), Kafka triggers a **rebalance** — it reassigns partitions among the remaining consumers. During a rebalance, no consumer in the group reads any messages (the entire group pauses). This is why minimising unnecessary consumer restarts matters in production.

### Multiple Groups = Multiple Independent Readers

Different consumer groups maintain completely independent offsets. The same message can be read by multiple groups, each processing it independently.

```
Topic: credit-success-topic

Group: transaction-status-group    → TransactionEventConsumer (txn-service)
                                      updates transaction status to CREDIT_SUCCESS

Group: notification-group          → TransactionEventConsumer (notification-service)
                                      sends success email

Both groups read the same message independently.
Neither group knows about the other.
```

This is the heart of Kafka's **pub-sub** capability — one event, many independent consumers, each doing different things.

### Why Group ID Must Be Explicit and Stable

In CitiCore, early code was missing `groupId` on `@KafkaListener`. Without it, Spring Kafka generates a random UUID group ID each time the application starts. This means:

- Every restart = new group = Kafka thinks it's a brand-new consumer
- Kafka resets to `earliest` → **replays every message from the beginning**
- Every debit gets processed again → double debit 💀

```java
// ❌ WRONG — no groupId, generates random UUID on every startup
@KafkaListener(topics = "credit-success-topic")

// ✅ CORRECT — stable, explicit groupId
@KafkaListener(topics = "credit-success-topic", groupId = "transaction-status-group")
```

---

## 9. Offset

The **offset** is a monotonically increasing integer that uniquely identifies the position of a record within a partition. Offsets start at 0 and increase by 1 for every new record added to the partition. They are partition-scoped — offset 5 on Partition 0 is a different record than offset 5 on Partition 1.

```
Partition 0 of transfer-requested-topic:

Offset:   0          1          2          3          4
        [txn-001]  [txn-002]  [txn-003]  [txn-004]  [txn-005]
                    ↑
          Consumer Group A has read up to here
          (committed offset = 1, next fetch starts at 2)
```

### Committed Offset

Kafka tracks where each consumer group has read up to by **committing offsets** — storing a record in a special internal topic called `__consumer_offsets`. When a consumer restarts, it reads its last committed offset from this topic and resumes from there.

### Manual vs Automatic Offset Commit

**Auto-commit** (default): Kafka commits the offset periodically based on `auto.commit.interval.ms`. This is dangerous for banking — if the consumer crashes after auto-commit but before processing, the message is lost. If it processes but crashes before auto-commit, the message is processed twice.

**Manual commit** (CitiCore): You explicitly control when the offset is committed — only after the message has been fully and successfully processed.

```java
// KafkaConfig.java — notification-service
factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);

// OtpEventConsumer.java
@KafkaListener(topics = "otp-topic", groupId = "notification-group")
public void handleOtp(String payload, Acknowledgment ack) {
    try {
        VerificationOtpEvent event = objectMapper.readValue(payload, VerificationOtpEvent.class);
        emailService.sendHtml(event.getEmail(), "Your OTP", OtpEmailTemplate.otpTemplate(...));

        ack.acknowledge(); // ✅ Only commit offset AFTER email successfully sent
    } catch (Exception e) {
        // Do NOT call ack.acknowledge()
        // Kafka will redeliver this message
        System.out.println("Failed: " + e.getMessage());
    }
}
```

### `auto.offset.reset` — What Happens When No Committed Offset Exists

```
earliest → consumer reads from offset 0 (all historical messages)
latest   → consumer reads only new messages (skips existing)
none     → throws NoOffsetForPartitionException
```

### Offset Lag

**Consumer lag** is the difference between the latest produced offset and the last committed offset for a consumer group. High lag means consumers are falling behind producers — a sign you need more consumers or faster processing.

```bash
# Check consumer lag
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group account-debit-group
```

---

## 10. Acknowledgement Modes

Acknowledgement modes in Spring Kafka control **when the consumer commits its offset** back to Kafka. This is one of the most practically important settings because it directly determines your at-least-once vs at-most-once delivery behaviour.

| Mode | Behaviour | Use Case |
|---|---|---|
| `RECORD` | Offset committed after each record processed | Simple consumers, account/txn service |
| `BATCH` | Offset committed after all records in a poll batch processed | High-throughput, batch processing |
| `MANUAL` | Offset committed only when `ack.acknowledge()` called | Notification service (after email sent) |
| `MANUAL_IMMEDIATE` | Same as MANUAL but commits synchronously | Critical operations requiring sync confirmation |
| `COUNT` | Commit after N records | Custom throughput/reliability balance |
| `TIME` | Commit on time interval | Time-based batching |

In CitiCore:

```java
// account-service and transaction-service — RECORD mode
// commit after each message, simple and safe for DB operations
factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);

// notification-service — MANUAL mode
// only ack after email is actually sent
// if email sending fails, message is redelivered and email is retried
factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
```

---

## 11. Serialization & Deserialization

**Serialization** is converting a Java object into bytes for transmission over the network to Kafka. **Deserialization** is converting those bytes back into a Java object on the consumer side.

### The Double-Encoding Problem (Real CitiCore Bug)

This is the most important serialization insight from the CitiCore project. It's something 90% of developers get wrong when combining the outbox pattern with Kafka.

```
SCENARIO:
Outbox table stores payload as a JSON string:
  payload = '{"txnRef":"CITI-001","fromAccount":"ACC01",...}'

OutboxPublisher uses KafkaTemplate<String, Object> with JsonSerializer:

  JsonSerializer.serialize(String payload) is called
  Jackson sees the value is of type String
  It serializes the String as a JSON string value
  Result on wire: '"{\\"txnRef\\":\\"CITI-001\\",...}"'
                   ↑                                 ↑
                   outer quotes added by Jackson

Consumer uses StringDeserializer:
  Gets: '"{\\"txnRef\\":\\"CITI-001\\",...}"'
  Passes to objectMapper.readValue()
  Jackson tries to construct TransactionRequestedEvent from a String value
  FAILS: "no String-argument constructor/factory method" ❌
```

The fix is using `StringSerializer` for the outbox publisher:

```
OutboxPublisher uses KafkaTemplate<String, String> with StringSerializer:

  StringSerializer.serialize(String payload) is called
  It converts the String directly to bytes: payload.getBytes(StandardCharsets.UTF_8)
  No wrapping, no quoting
  Result on wire: '{"txnRef":"CITI-001","fromAccount":"ACC01",...}'  ✅

Consumer uses StringDeserializer:
  Gets: '{"txnRef":"CITI-001",...}'
  objectMapper.readValue(payload, TransactionRequestedEvent.class) → ✅ works
```

### Full Serialization Configuration

```java
// Producer — OutboxPublisher path
@Bean("stringProducerFactory")
public ProducerFactory<String, String> stringProducerFactory() {
    Map<String, Object> config = new HashMap<>();
    config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    return new DefaultKafkaProducerFactory<>(config);
}

// Consumer — all services
@Bean
public ConsumerFactory<String, String> stringConsumerFactory() {
    Map<String, Object> config = new HashMap<>();
    config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    return new DefaultKafkaConsumerFactory<>(config);
}

// Inside listener — manual deserialisation
@KafkaListener(topics = "transfer-requested-topic", groupId = "account-debit-group")
public void onTransfer(String payload) {
    TransactionRequestedEvent event = objectMapper.readValue(payload, TransactionRequestedEvent.class);
    // process...
}
```

---

## 12. Idempotency

Idempotency means that processing the same message multiple times produces the same result as processing it once. This is essential in Kafka because it provides **at-least-once delivery** — in failure scenarios, the same message can be delivered more than once.

### Why Kafka Delivers Messages More Than Once

```
Scenario: Consumer reads message, processes it, then crashes
          before committing the offset.

On restart:
  Consumer reads last committed offset → which is BEFORE the message
  Consumer receives the same message again
  Without idempotency: double debit 💀
  With idempotency: detects duplicate → safe skip ✅
```

### Application-Level Idempotency in CitiCore

The strategy: every debit and credit writes a record to `account_statements` with a unique `txnRef`. Before processing, check if that `txnRef` already exists.

```java
// AccountService.java
@Transactional
public void debit(String accNo, BigDecimal amount, String txnRef,
                  Long authUserId, String email) {

    // ✅ Idempotency check — if this txnRef already has a statement entry,
    // we already processed it. Safe to skip.
    if (statementRepository.existsByTxnRef(txnRef)) {
        System.out.println("⚠️ Duplicate debit detected for txnRef=" + txnRef + " — skipping");
        return;
    }

    Account account = accountRepository
        .findByAccountNumberWithLock(accNo)  // pessimistic lock
        .orElseThrow(() -> new AccountNotFoundException("Account not found: " + accNo));

    // ... validate balance, subtract, save ...

    // Save statement with the unique txnRef
    statementRepository.save(new AccountStatement.Builder()
        .txnRef(txnRef)           // ← this is the idempotency key
        .accountNumber(accNo)
        .transactionType(TransactionType.DEBIT)
        .amount(amount)
        .balanceAfterTxn(newBalance)
        .description("Debit Transaction")
        .build());
}
```

Unique txnRef suffixes per operation:
```
Transfer initiated:  CITI-TXN-20260615-000007
Debit operation:     CITI-TXN-20260615-000007_DEBIT
Credit operation:    CITI-TXN-20260615-000007_CREDIT
Reversal operation:  CITI-TXN-20260615-000007_REVERSAL
```

### Status-Based Idempotency in TransactionEventConsumer

```java
// TransactionEventConsumer.java
@KafkaListener(topics = "credit-success-topic", groupId = "transaction-status-group")
public void handleSuccess(String payload) {
    CreditSuccessEvent event = objectMapper.readValue(payload, CreditSuccessEvent.class);

    repository.findByTxnRef(event.getTxnRef())
        .ifPresentOrElse(txn -> {

            // ✅ Idempotency guard — if already CREDIT_SUCCESS, skip
            if (txn.getStatus() == TransactionStatus.CREDIT_SUCCESS) {
                System.out.println("⚠️ Already processed — skipping");
                return;
            }

            txn.setStatus(TransactionStatus.CREDIT_SUCCESS);
            repository.save(txn);

        }, () -> System.out.println("⚠️ Txn not found: " + event.getTxnRef()));
}
```

### Producer-Level Idempotency

Beyond application-level idempotency, Kafka also provides **producer-level idempotency** via `enable.idempotence=true`. This prevents the producer itself from writing the same record twice if it retries after a network timeout.

```java
// Kafka assigns each producer a PID (Producer ID) and a sequence number per partition
// If the broker receives a message with a sequence number it already has, it deduplicates
config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
// Requires acks=all, retries > 0, max.in.flight.requests.per.connection <= 5
```

---

## 13. Retry Mechanism

Retries are the mechanism to handle **transient failures** — database temporarily unavailable, downstream service timing out, network blip. The idea is: don't give up on the first failure; wait a bit and try again. But you must be careful: retrying a **permanent failure** (like a malformed message) wastes resources and blocks the partition.

### Spring Kafka's `DefaultErrorHandler` with `ExponentialBackOff`

```java
// KafkaConfig.java — account-service, transaction-service, notification-service
@Bean
public DefaultErrorHandler errorHandler(
        @Qualifier("jsonKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate) {

    // After all retries exhausted, send to DLQ (topic.DLT)
    DeadLetterPublishingRecoverer recoverer =
            new DeadLetterPublishingRecoverer(kafkaTemplate);

    // Exponential backoff: 2s → 4s → 8s (3 attempts total before DLQ)
    ExponentialBackOff backOff = new ExponentialBackOff(2000L, 2.0);
    backOff.setMaxAttempts(3);

    return new DefaultErrorHandler(recoverer, backOff);
}

@Bean
public ConcurrentKafkaListenerContainerFactory<String, String>
kafkaListenerContainerFactory(DefaultErrorHandler errorHandler) {
    ConcurrentKafkaListenerContainerFactory<String, String> factory =
            new ConcurrentKafkaListenerContainerFactory<>();
    factory.setConsumerFactory(stringConsumerFactory());
    factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
    factory.setConcurrency(1);
    factory.setCommonErrorHandler(errorHandler); // ✅ Attach retry + DLQ handler
    return factory;
}
```

### Retry Timeline

```
Message received by DebitConsumer
        │
        ▼ throws Exception
Attempt 1 fails → wait 2 seconds
        │
        ▼ throws Exception
Attempt 2 fails → wait 4 seconds
        │
        ▼ throws Exception
Attempt 3 fails → wait 8 seconds
        │
        ▼ throws Exception
All retries exhausted
        │
        ▼
DeadLetterPublishingRecoverer → publishes to transfer-requested-topic.DLT
```

### Transient vs Permanent Failures

Not all exceptions should be retried. You should **not** retry poison pill messages (messages that can never be successfully processed regardless of how many times you try).

```java
// DebitConsumer.java — handling permanent failure (parse error) vs transient
@KafkaListener(topics = "transfer-requested-topic", groupId = "account-debit-group")
public void onTransfer(String payload) {

    TransactionRequestedEvent event;
    try {
        event = objectMapper.readValue(payload, TransactionRequestedEvent.class);
    } catch (Exception e) {
        // ❌ Permanent failure — malformed JSON will never parse correctly
        // Don't rethrow — retrying is pointless, just log and move on
        System.out.println("❌ Poison pill — cannot parse payload: " + e.getMessage());
        return; // offset will be committed, message skipped
    }

    try {
        accountService.debit(...);
        // ✅ Transient failure would be: DB connection timeout, lock timeout, etc.
        // These should be rethrown so Spring Kafka can retry

    } catch (InsufficientBalanceException ex) {
        // ❌ Permanent failure — balance won't magically appear on retry
        // Route to DLQ via outbox, don't rethrow
        saveToOutbox(new DebitFailedEvent(...), event.getTxnRef(), "debit-failed-topic");

    } catch (Exception ex) {
        // ✅ Could be transient (DB down, lock contention) — rethrow for retry
        throw ex;
    }
}
```

### Outbox Publisher Retry

The outbox pattern adds another layer of resilience. Even if Kafka is down when the `OutboxPublisher` runs, the event remains `PENDING` in the database. Five seconds later, it tries again. And again. Until Kafka comes back up.

```java
// OutboxPublisher.java
@Scheduled(fixedDelay = 5000) // polls every 5 seconds
public void publishPendingEvents() {
    List<OutboxEvent> events = outboxRepository.findByStatus(OutboxStatus.PENDING);

    for (OutboxEvent event : events) {
        try {
            stringKafkaTemplate.send(event.getTopic(), event.getAggregateId(), event.getPayload());
            event.setStatus(OutboxStatus.SENT); // ✅ mark as sent
        } catch (Exception ex) {
            event.setStatus(OutboxStatus.FAILED); // ❌ will retry next poll
        }
        outboxRepository.save(event);
    }
}
```

---

## 14. Dead Letter Queue (DLQ)

A **Dead Letter Queue** (DLQ) — called a **Dead Letter Topic** (DLT) in Kafka — is where messages go when they cannot be successfully processed after all retry attempts are exhausted. It's a safety net that prevents bad messages from blocking the consumer and ensures no message is silently dropped.

Spring Kafka automatically appends `.DLT` to create the dead letter topic name:
```
transfer-requested-topic  →  transfer-requested-topic.DLT
credit-success-topic      →  credit-success-topic.DLT
```

### Full DLQ Flow

```java
// 1. Configure DLQ in KafkaConfig.java
@Bean
public DefaultErrorHandler errorHandler(KafkaTemplate<String, Object> kafkaTemplate) {
    // DeadLetterPublishingRecoverer automatically sends failed messages to <topic>.DLT
    DeadLetterPublishingRecoverer recoverer =
            new DeadLetterPublishingRecoverer(kafkaTemplate);

    ExponentialBackOff backOff = new ExponentialBackOff(2000L, 2.0);
    backOff.setMaxAttempts(3);

    return new DefaultErrorHandler(recoverer, backOff);
}
```

```java
// 2. DLQ Consumer — saves failed messages to DB for inspection
// AccountDLQConsumer.java
@KafkaListener(
    topics = {
        "transfer-requested-topic.DLT",
        "debit-success-topic.DLT",
        "debit-failed-topic.DLT",
        "credit-failed-topic.DLT",
        "reversal-topic.DLT"
    },
    groupId = "account-dlq-group"
)
public void handleDLQ(
    ConsumerRecord<String, String> record,
    @Header(name = "kafka_dlt-exception-message", required = false) byte[] exceptionMessageBytes,
    @Header(name = "kafka_dlt-exception-fqcn",    required = false) byte[] exceptionClassBytes
) {
    // Spring Kafka adds error details as message headers
    String errorMessage = exceptionMessageBytes != null
            ? new String(exceptionMessageBytes, StandardCharsets.UTF_8)
            : "Unknown error";

    String exceptionClass = exceptionClassBytes != null
            ? new String(exceptionClassBytes, StandardCharsets.UTF_8)
            : "Unknown";

    System.out.println("💀 [DLQ] topic=" + record.topic()
            + " partition=" + record.partition()
            + " offset=" + record.offset()
            + " error=" + errorMessage);

    // Persist to DB — admin can inspect and decide to replay or ignore
    deadLetterEventRepository.save(new DeadLetterEvent(
            record.topic(),
            record.partition(),
            record.offset(),
            record.value(),      // original payload
            errorMessage,
            exceptionClass
    ));
}
```

```java
// 3. DLQ Replay Service — admin can replay failed events
// DLQReplayService.java
public void replay(Long dlqEventId) {
    DeadLetterEvent event = repository.findById(dlqEventId)
            .orElseThrow(() -> new RuntimeException("DLQ event not found"));

    if (event.getStatus() == DLQStatus.REPLAYED) {
        throw new IllegalStateException("Already replayed");
    }

    // Strip .DLT suffix to get original topic name
    String originalTopic = event.getTopic().replace(".DLT", "");

    // Republish original payload back to original topic
    stringKafkaTemplate.send(originalTopic, event.getPayload());

    event.setStatus(DLQStatus.REPLAYED);
    event.setResolvedAt(LocalDateTime.now());
    repository.save(event);
}
```

### DLQ Admin REST API

```java
// DLQController.java
GET  /api/v1/admin/dlq/pending       → list all PENDING DLQ events
POST /api/v1/admin/dlq/replay/{id}   → replay single event to original topic
POST /api/v1/admin/dlq/replay/all    → replay all pending events
POST /api/v1/admin/dlq/ignore/{id}   → mark as IGNORED (bad data, don't retry)
```

### DLQ Headers Added by Spring Kafka

When `DeadLetterPublishingRecoverer` routes a message to DLT, it adds these headers:

| Header | Content |
|---|---|
| `kafka_dlt-exception-message` | Exception message text |
| `kafka_dlt-exception-fqcn` | Fully qualified exception class name |
| `kafka_dlt-original-topic` | Original topic name |
| `kafka_dlt-original-partition` | Original partition |
| `kafka_dlt-original-offset` | Original offset |
| `kafka_dlt-original-timestamp` | Original message timestamp |
| `kafka_dlt-exception-stacktrace` | Full stack trace |

### DLQ Event States in CitiCore

```
PENDING  → message is in DLQ, awaiting admin action
REPLAYED → admin replayed it to original topic, successfully reprocessed
IGNORED  → admin reviewed it and decided it's bad data, discarded intentionally
```

---
## 15. Transactional Outbox Pattern

The Transactional Outbox Pattern solves one of the most fundamental problems in distributed systems — the **dual-write problem**. Any time you need to both save data to a database AND publish an event to Kafka in response to that save, you face a race condition where one operation can succeed and the other can fail, leaving your system in an inconsistent state.

### The Problem It Solves

```
❌ WITHOUT OUTBOX — naive approach

@Transactional
public ApiResponse<String> transfer(TransactionRequest req) {
    transactionRepository.save(txn);        // Step 1: DB write ✅
    kafkaTemplate.send("topic", event);     // Step 2: Kafka publish
    // What if Kafka is down here?          //         ❌ event lost forever
    // What if the service crashes here?    //         ❌ DB saved, no event
}

Result: Transaction saved as INITIATED in DB,
        but DebitConsumer never receives the event,
        saga never progresses,
        money never moves,
        user sees transfer "stuck" forever 💀
```

The core issue is that **a database transaction and a Kafka publish are two separate operations** — there is no way to wrap them in a single atomic unit natively. The outbox pattern solves this by making the database itself the source of truth for pending events.

### How It Works

```
✅ WITH OUTBOX — atomic guarantee

@Transactional   ← single DB transaction wraps BOTH writes
public ApiResponse<String> transfer(TransactionRequest req) {

    // Write 1: business data
    Transaction txn = Transaction.builder()
            .txnId(txnRef)
            .status(TransactionStatus.INITIATED)
            .build();
    transactionRepository.save(txn);

    // Write 2: event data (same transaction)
    String payload = objectMapper.writeValueAsString(
            new TransactionRequestedEvent(txnRef, fromAccount, toAccount, amount, userId)
    );
    outboxRepository.save(new OutboxEvent(
            UUID.randomUUID().toString(),   // outbox event id
            txnRef,                         // aggregate id (partition key)
            "transfer-requested-topic",     // target kafka topic
            payload,                        // JSON string payload
            OutboxStatus.PENDING,           // initial status
            LocalDateTime.now()
    ));

    // If ANYTHING fails above, both writes rollback together ✅
    // If both succeed, the outbox record guarantees eventual delivery ✅
}
```

The magic is in the database's ACID guarantee: both the `Transaction` record and the `OutboxEvent` record are written in **a single transaction**. They either both commit or both rollback. There is no in-between state where one exists without the other.

### The Outbox Publisher — Polling Relay

The second half of the pattern is a background scheduler that polls the outbox table and publishes pending events to Kafka. This is the relay from database to Kafka.

```java
// OutboxPublisher.java — transaction-service
@Service
public class OutboxPublisher {

    private final OutboxRepository outboxRepository;

    // ✅ MUST be KafkaTemplate<String, String> with StringSerializer
    // Payload is already a JSON string stored in DB.
    // JsonSerializer would wrap it in extra quotes → double encoding ❌
    private final KafkaTemplate<String, String> stringKafkaTemplate;

    public OutboxPublisher(OutboxRepository outboxRepository,
                           @Qualifier("stringKafkaTemplate")
                           KafkaTemplate<String, String> stringKafkaTemplate) {
        this.outboxRepository = outboxRepository;
        this.stringKafkaTemplate = stringKafkaTemplate;
    }

    @Scheduled(fixedDelay = 5000) // polls every 5 seconds
    public void publishPendingEvents() {
        List<OutboxEvent> events = outboxRepository.findByStatus(OutboxStatus.PENDING);

        for (OutboxEvent event : events) {
            try {
                stringKafkaTemplate.send(
                        event.getTopic(),         // e.g. "transfer-requested-topic"
                        event.getAggregateId(),   // txnRef → used as partition key
                        event.getPayload()        // raw JSON string → no re-serialization
                );
                event.setStatus(OutboxStatus.SENT); // ✅ mark as delivered
            } catch (Exception ex) {
                event.setStatus(OutboxStatus.FAILED); // ❌ will retry on next poll
                System.out.println("❌ [OUTBOX] Failed to publish: " + ex.getMessage());
            }
            outboxRepository.save(event);
        }
    }
}
```

If Kafka is down when the publisher runs, the event stays `PENDING` in the database. Five seconds later it tries again. And again. Until Kafka comes back up. **No event is ever lost** as long as the database is running.

### Outbox Table Structure

```sql
-- transaction-service
CREATE TABLE outbox_events (
    id           BIGSERIAL    PRIMARY KEY,
    aggregate_id VARCHAR(100) NOT NULL,    -- txnRef (also used as Kafka partition key)
    topic        VARCHAR(200) NOT NULL,    -- target Kafka topic
    payload      TEXT         NOT NULL,    -- JSON string of the event
    status       VARCHAR(20)  NOT NULL,    -- PENDING / SENT / FAILED
    created_at   TIMESTAMP    NOT NULL
);

-- account-service
CREATE TABLE account_outbox (
    id             BIGSERIAL    PRIMARY KEY,
    event_id       VARCHAR(100) UNIQUE NOT NULL,   -- UUID, prevents duplicate inserts
    account_number VARCHAR(100) NOT NULL,           -- used as Kafka partition key
    topic          VARCHAR(200) NOT NULL,
    payload        TEXT         NOT NULL,
    status         VARCHAR(20)  NOT NULL,
    created_at     TIMESTAMP    NOT NULL
);
```

### Outbox Status Lifecycle

```
PENDING  →  SENT     (OutboxPublisher successfully published to Kafka)
PENDING  →  FAILED   (Kafka unavailable — will retry on next poll cycle)
FAILED   →  SENT     (Kafka came back up, next poll succeeds)
```

### The Double-Encoding Trap — Most Common Outbox Bug

This is the most important implementation detail and the real bug we hit in CitiCore. It is something almost every developer gets wrong the first time.

```
WHAT HAPPENS WITH JsonSerializer (WRONG):

DB stores payload as:
  {"txnRef":"CITI-001","fromAccount":"ACC01","amount":1000}

OutboxPublisher calls:
  kafkaTemplate.send(topic, key, payload)
  where payload is a Java String object

KafkaTemplate<String, Object> uses JsonSerializer for the value.
JsonSerializer sees: "I have a String value to serialize"
Jackson serializes a String as a JSON string literal → wraps in quotes + escapes
Kafka broker stores bytes of:
  "{\"txnRef\":\"CITI-001\",\"fromAccount\":\"ACC01\",\"amount\":1000}"
   ↑                                                                   ↑
   outer quotes added by JsonSerializer — the value IS the string

Consumer uses StringDeserializer → gets:
  "{\"txnRef\":\"CITI-001\",...}"   ← a Java String containing escaped JSON

objectMapper.readValue(payload, TransactionRequestedEvent.class)
  → Jackson sees: value is a JSON string (not a JSON object)
  → Tries to construct TransactionRequestedEvent from a String value
  → FAILS: "no String-argument constructor/factory method" ❌

Error in logs:
Cannot construct instance of TransactionRequestedEvent:
no String-argument constructor/factory method to deserialize
from String value ('{"txnRef":"CITI-001",...}')
at [Source: (byte[])"\"{\\\"txnRef\\\"...}\""]
                      ↑ outer quotes visible here
```

```
WHAT HAPPENS WITH StringSerializer (CORRECT):

DB stores payload as:
  {"txnRef":"CITI-001","fromAccount":"ACC01","amount":1000}

OutboxPublisher calls:
  kafkaTemplate.send(topic, key, payload)
  where payload is a Java String object

KafkaTemplate<String, String> uses StringSerializer for the value.
StringSerializer converts String to bytes as-is:
  payload.getBytes(StandardCharsets.UTF_8)
  No quoting. No escaping. Just raw bytes.

Kafka broker stores bytes of:
  {"txnRef":"CITI-001","fromAccount":"ACC01","amount":1000}
  ← clean, valid JSON object

Consumer uses StringDeserializer → gets:
  {"txnRef":"CITI-001","fromAccount":"ACC01","amount":1000}

objectMapper.readValue(payload, TransactionRequestedEvent.class)
  → Jackson sees: valid JSON object
  → Maps fields to TransactionRequestedEvent
  → ✅ SUCCESS
```

The fix requires two beans — one `KafkaTemplate` for POJO sends (used by error handlers and DLQ recoverer), and one for outbox string sends:

```java
// KafkaConfig.java — account-service & transaction-service

// ✅ For OutboxPublisher — sends raw JSON strings from outbox table
@Bean("stringProducerFactory")
public ProducerFactory<String, String> stringProducerFactory() {
    Map<String, Object> config = new HashMap<>();
    config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class); // ← key
    config.put(ProducerConfig.ACKS_CONFIG, "all");
    config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    return new DefaultKafkaProducerFactory<>(config);
}

// ✅ For DLQ recoverer — sends Object payloads with error headers
@Bean("jsonProducerFactory")
public ProducerFactory<String, Object> jsonProducerFactory() {
    Map<String, Object> config = new HashMap<>();
    config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
    config.put(ProducerConfig.ACKS_CONFIG, "all");
    config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    return new DefaultKafkaProducerFactory<>(config);
}

@Bean("stringKafkaTemplate")
public KafkaTemplate<String, String> stringKafkaTemplate() {
    return new KafkaTemplate<>(stringProducerFactory()); // ← OutboxPublisher uses this
}

@Bean("jsonKafkaTemplate")
public KafkaTemplate<String, Object> kafkaTemplate() {
    return new KafkaTemplate<>(jsonProducerFactory()); // ← DLQ recoverer uses this
}
```

And consumers must match — `StringDeserializer` on the consumer side, manual parse inside the listener:

```java
// ✅ Consumer — always accepts String, parses manually
@KafkaListener(topics = "transfer-requested-topic", groupId = "account-debit-group")
public void onTransfer(String payload) {
    TransactionRequestedEvent event =
            objectMapper.readValue(payload, TransactionRequestedEvent.class);
    // process...
}
```

### Outbox vs Direct Kafka Publish — Decision Summary

| Scenario | Use Outbox | Use Direct Publish |
|---|---|---|
| Business data save + event must be atomic | ✅ Yes | ❌ No |
| Event is part of a saga step | ✅ Yes | ❌ No |
| At-least-once delivery required | ✅ Yes | ❌ No |
| Kafka temporarily unavailable is acceptable | ✅ Yes (retries) | ❌ No |
| Simple fire-and-forget notification, loss acceptable | ❌ Overkill | ✅ Yes |

In CitiCore, **every saga event goes through the outbox**. Only OTP and KYC events from auth-service and user-service use direct publish — these are best-effort notifications where occasional loss is acceptable.

### Interview Answer — "Explain the Outbox Pattern"

> The Transactional Outbox Pattern solves the dual-write problem. Without it, if you save to the database and then publish to Kafka, a crash between those two operations leaves you inconsistent — the DB is updated but the event never fires. The outbox pattern solves this by writing the event payload to an outbox table in the same database transaction as the business data. The database's ACID guarantee ensures both writes are atomic. A background scheduler then polls for pending outbox records and publishes them to Kafka. If Kafka is down, records stay PENDING and are retried on the next poll. Nothing is ever lost as long as the database is up. The most important implementation detail is using `StringSerializer` in the outbox publisher — because the payload is already stored as a JSON string in the database, using `JsonSerializer` would double-encode it, wrapping the string in extra quotes and breaking deserialisation on the consumer side.

---
## 16. Kafka vs RabbitMQ

| Aspect | Kafka | RabbitMQ |
|---|---|---|
| **Model** | Pull-based (consumers poll) | Push-based (broker pushes) |
| **Message retention** | Retained on disk (configurable, e.g. 7 days) | Deleted after consumer acknowledges |
| **Replay** | Any consumer can re-read old messages | Not possible once consumed |
| **Throughput** | Extremely high (millions/sec) | High but lower than Kafka |
| **Ordering** | Guaranteed within partition | Per-queue ordering |
| **Consumer groups** | Multiple independent groups read same topic | Competing consumers split messages |
| **Use case** | Event streaming, audit logs, saga, analytics | Task queues, RPC, request-reply |
| **Scaling** | Scale by adding partitions + consumers | Scale by adding queue consumers |
| **Protocol** | Custom binary protocol | AMQP |

In CitiCore, Kafka was chosen because:
1. We need **multiple independent consumers** reading the same event (txn-service AND notification-service both read `credit-success-topic`)
2. We need **message replay** for DLQ recovery
3. We need **ordered processing** per transaction (partition key = txnRef)
4. The **outbox pattern** works naturally with Kafka's at-least-once delivery + our idempotency guards

---

## 17. Common Interview Questions

### Q: What is the difference between a topic and a partition?

> A topic is a logical name for a stream of events — it's what producers publish to and consumers subscribe to. A partition is the physical implementation of that topic. Every topic is split into one or more partitions, each of which is an ordered, append-only log stored on a broker's disk. Parallelism comes from partitions — multiple consumers in a group can read different partitions simultaneously. Ordering is guaranteed within a partition, not across partitions. The topic is the concept; the partition is the execution unit.

---

### Q: How does Kafka guarantee message ordering?

> Kafka guarantees message ordering only **within a single partition**. Records in a partition are always read in the exact order they were written. Across partitions, there is no ordering guarantee. To ensure all related events are processed in order — for example, all events for a particular bank transfer — you must route them to the same partition using a consistent partition key. In CitiCore, we use the `txnRef` as the key, which guarantees all saga events for the same transfer always land on the same partition.

---

### Q: What happens when a Kafka broker goes down?

> When a broker goes down, any partitions it was the leader for need a new leader. Kafka's controller (another broker) detects the failure via ZooKeeper or KRaft and triggers a **leader election**. One of the in-sync replicas (followers that were fully caught up) is promoted to leader. Producers and consumers transparently reconnect to the new leader, typically within a few seconds. No data is lost as long as the failed broker's partitions had at least one in-sync replica on another broker. This is why a replication factor of 3 and `acks=all` are the standard production settings.

---

### Q: What is a consumer group and why does it matter?

> A consumer group is a set of consumers that collectively read a topic, with each partition assigned to exactly one consumer in the group. This enables parallel consumption — if a topic has 3 partitions and the group has 3 consumers, each consumer handles one partition simultaneously. The group also provides fault tolerance: if one consumer dies, Kafka rebalances and assigns its partitions to the remaining consumers. From a design perspective, consumer groups enable **multiple independent readers** — different groups maintain separate offsets, so you can have one group updating the database and another sending emails, both reading the same Kafka topic independently.

---

### Q: What is the difference between at-most-once, at-least-once, and exactly-once delivery?

> **At-most-once**: offset is committed before processing. If the consumer crashes during processing, the message is lost — it won't be redelivered. Use when losing a message is acceptable and duplicates are worse (e.g. metrics). **At-least-once**: offset is committed after processing. If the consumer crashes after processing but before commit, the message is redelivered and processed again — duplicates are possible. This is Kafka's default and what CitiCore uses. We handle duplicates through idempotency guards (txnRef uniqueness checks). **Exactly-once**: Kafka supports this via transactions (enable.idempotence=true + transactional producer + read-process-write in single transaction), but it's complex to implement correctly, has performance overhead, and in practice at-least-once + idempotency achieves the same outcome with less complexity.

---

### Q: How does the Outbox Pattern work and why did you implement it?

> Without the outbox, the typical pattern is: save to database, then publish to Kafka. If Kafka is unavailable or the service crashes between those two operations, you have a split-brain scenario — the database change is committed but the event was never published. The outbox pattern solves this by making the database the single source of truth for pending events. In the same database transaction that saves the business data, we also save the event payload to an `outbox_events` table. A background scheduler (OutboxPublisher) then polls for PENDING outbox records and publishes them to Kafka, marking them SENT on success. Since the DB write is atomic, either both the business record and the outbox event are saved, or neither is. The scheduler retries indefinitely until Kafka accepts the message, guaranteeing eventual delivery. The critical implementation detail in our setup is using `KafkaTemplate<String, String>` with `StringSerializer` in the publisher, because the payload is already a JSON string — using `JsonSerializer` would double-encode it.

---

### Q: Why did you use Choreography Saga over Orchestration Saga?

> In an orchestration saga, a central orchestrator service tells each participant what to do and waits for responses. This gives clear visibility into the flow but creates a single point of failure and tight coupling — every new step requires updating the orchestrator. In a choreography saga, there is no central brain. Each service reacts to events and emits the next event in the chain. Services are completely decoupled — they only know about event types, not about each other. In CitiCore, this means the notification service can subscribe to `credit-success-topic` without any other service knowing or caring about it. Adding new behaviours (like sending an SMS instead of email) requires no changes to existing services. The tradeoff is that the end-to-end flow is harder to visualise — you have to trace it across multiple services and topics. We compensate for this with comprehensive logging, meaningful topic names that describe what happened, and the DLQ audit trail.

---

### Q: How do you prevent a consumer from processing the same message twice?

> We use application-level idempotency. Every financial operation is assigned a unique reference (txnRef) with a suffix that identifies the step — for example, `CITI-TXN-001_DEBIT` for the debit step. Before executing the debit, we check if a statement record with that txnRef already exists in the database. If it does, we skip processing and return immediately. The database has a unique constraint on txnRef in the `account_statements` table, which also protects against race conditions. For status updates in the transaction service, we check if the transaction is already in the target status before updating. This combination of database uniqueness constraint and pre-check guard makes our consumers idempotent regardless of how many times Kafka delivers the same message.

---

### Q: What is exponential backoff and why use it over fixed backoff?

> Fixed backoff retries after the same interval every time — e.g., retry after 2 seconds, 2 seconds, 2 seconds. Exponential backoff multiplies the wait time after each failure — e.g., 2 seconds, 4 seconds, 8 seconds. The rationale is that if a failure persists, it's likely something more serious than a momentary blip — a database is overloaded, a downstream service is down — and hammering it every 2 seconds will make recovery harder. Exponential backoff gives the system time to recover. In CitiCore we use `ExponentialBackOff(2000L, 2.0)` with 3 max attempts before routing to DLQ. This means we wait 14 seconds total before giving up on transient retries, which is enough time for a momentary network blip or lock contention to resolve, without blocking the partition for too long if it's a permanent failure.

---

*Built with real-world bugs, debugging sessions, and production-grade thinking.*
*CitiCore Banking Platform — Mahammad Rabbani, 2026*
