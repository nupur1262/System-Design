# Distributed Messaging Queue

## What it is

A distributed messaging queue is a system that lets services exchange messages asynchronously. A producer publishes a message to a broker; the broker stores it until a consumer can process it.

Queues help decouple producers and consumers, absorb traffic bursts, and let each side scale independently. They add buffering and resilience, but also introduce delivery and ordering tradeoffs.

## Basic flow

```text
Producer ──publish──▶ Broker / Queue ──deliver──▶ Consumer
                           ▲                         │
                           └──────── ack ────────────┘
```

1. A producer creates a message and sends it to the broker.
2. The broker stores the message (often durably) and makes it available to consumers.
3. A consumer receives and processes the message.
4. After successful processing, the consumer acknowledges it. The broker can then remove it or mark it complete, depending on the product.

If a consumer crashes before acknowledging, the message may be delivered again. Consumers should therefore be safe to run more than once.

## Why use a queue?

- **Asynchronous work:** the producer does not wait for the consumer to finish.
- **Traffic buffering:** the queue absorbs bursts when incoming traffic exceeds processing capacity.
- **Decoupling:** producers and consumers can be deployed and scaled independently.
- **Reliability:** durable storage and retries can help work survive process failures.
- **Load leveling:** consumers process backlog at a sustainable rate.

Queues add latency and operational complexity. They do not make a slow downstream dependency faster; they let the system buffer work and manage the backlog.

## Core concepts

### Acknowledgements and redelivery

An acknowledgement (ack) tells the broker that processing succeeded. If the consumer fails or the ack is not received, the broker can redeliver the message. This protects against message loss but can cause duplicates, including when processing succeeds and the consumer crashes before the ack.

Use an **idempotency key** or a deduplication record so repeating the same operation does not repeat its side effect. For example, store a processed message ID with the business update in one transaction where possible.

### Delivery guarantees

| Guarantee | Meaning | Practical tradeoff |
|---|---|---|
| At-most-once | A message is delivered zero or one time | No duplicates, but a failure can lose work |
| At-least-once | A message is delivered one or more times until acknowledged | Better protection from loss; consumers must handle duplicates |
| Exactly-once | The intended effect occurs once | Usually requires coordinated transactions or idempotent processing; end-to-end exactly-once across arbitrary external systems is difficult |

In interviews, at-least-once delivery plus idempotent consumers is a common, practical design. Be explicit about what “exactly once” means: broker delivery, database update, and external side effect are different boundaries.

### Ordering

Strict global ordering limits parallelism. Many systems instead guarantee order only within a queue, message group, or partition.

With a partitioned log such as Kafka, messages with the same partition key go to the same partition and retain order within that partition. Other keys can be processed in parallel. Choose a key that matches the ordering requirement, such as `account_id` for account events.

### Retries and dead-letter queues

Retry transient failures with bounded attempts and exponential backoff (often with jitter). Avoid tight retry loops, which can overload a failing dependency. Send repeatedly failing or invalid messages to a **dead-letter queue (DLQ)** for inspection, alerting, and controlled replay. Keep enough metadata to identify the original message and failure reason.

### Backpressure

If producers publish faster than consumers process, backlog grows. Monitor queue depth, oldest-message age, publish and consume rates, and failure/retry rates. Apply producer rate limits or load shedding when needed, and scale consumers only when downstream systems can handle the extra load.

## Scaling and partitioning

- Add partitions or shards to spread storage and throughput across brokers.
- Add consumers in a consumer group to process partitions in parallel; generally, one partition is assigned to at most one consumer in that group at a time.
- More consumers than partitions do not increase parallelism for that group.
- A hot partition key can bottleneck one partition even when the others are idle.
- Replicate partitions across brokers for availability; replication and acknowledgements affect durability and latency.
- Size capacity around message rate, average message size, retention period, replication factor, and peak backlog.


## Push vs. pull delivery

| Model | How delivery works | Strengths | Tradeoffs / examples |
|---|---|---|---|
| Push | Broker sends or dispatches messages when they are available | Low delivery latency; no polling delay | Consumer may be overwhelmed unless there is flow control; common with RabbitMQ and Google Cloud Pub/Sub push subscriptions |
| Pull | Consumer asks the broker for messages when it is ready | Consumer controls its processing rate and can batch reads | Polling can add latency and creates polling overhead; common with Kafka consumers and Amazon SQS polling |

The exact model can vary by product and API. Pull is useful when consumers need explicit control over fetch size and pace. Push can be near real time, but still needs limits and backpressure so a slow consumer does not accumulate unbounded in-flight work.

## Kafka fundamentals

Apache Kafka is an open-source distributed event streaming platform. It can support queue-like work distribution as well as retained event streams that consumers can replay.

| Term | Meaning |
|---|---|
| Broker | A server in a Kafka cluster that stores and serves partitions |
| Topic | A logical stream, split into one or more partitions |
| Partition | An append-only ordered log. Messages in a partition receive increasing offsets |
| Offset | A message's position in one partition; consumers track the next position to read |
| Consumer group | Consumers cooperating to read a topic. Each partition is assigned to at most one group member at a time |

A topic’s partitions can be spread across brokers. Producers publish records to a topic, and Kafka routes each record to a partition (often using a key). Consumers in separate groups each maintain their own progress and can independently read the same topic. Within one group, adding consumers helps only up to the number of partitions.

### Kafka cluster diagram

```mermaid
flowchart LR
    P1[Producer A] -->|key: account-42| T[Topic: account-events]
    P2[Producer B] -->|key: account-87| T

    subgraph Cluster[Kafka cluster]
      subgraph B1[Broker 1]
        P0L[Partition 0 · Leader]
        P1F[Partition 1 · Follower]
      end
      subgraph B2[Broker 2]
        P0F[Partition 0 · Follower]
        P1L[Partition 1 · Leader]
      end
      P0L -. replica data .-> P0F
      P1L -. replica data .-> P1F
    end

    T -->|partition by key| P0L
    T -->|partition by key| P1L
    P0L -->|read partition 0| C1[Consumer 1]
    P1L -->|read partition 1| C2[Consumer 2]
```

Each partition has one leader that serves writes and typically reads, plus zero or more follower replicas that copy its log. A topic is the logical grouping of these partitions. Consumers in the same group divide partitions between them; another consumer group can independently read the same topic.

### Partitioning and hot keys

Partitioning spreads data and work across brokers. A keyed record is commonly mapped so the same key reaches the same partition, preserving per-key order. Without a stable key, related messages may land in different partitions and lose that ordering guarantee.

For a partition count `N`, a simplified keyed mapping is:

```text
partition = hash(key) % N
```

If one key receives a disproportionate share of traffic, its partition can become hot. Options include choosing a better-distributed key, increasing partitions where appropriate, or salting/sharding a hot key. Salting spreads load but breaks single-key ordering unless the consumer reassembles it. A compound key can distribute traffic while retaining the ordering scope the application actually needs.

Using no key or a random key can spread records more evenly, but may sacrifice ordering for related records. Choose partition strategy based on both load and ordering requirements.

### Leader and follower replicas

Each Kafka partition has a leader replica and may have follower replicas on other brokers. Producers write to the leader; followers replicate the partition log. The leader role is per partition, so one broker can lead some partitions and follow others. Kafka’s cluster control plane manages replica placement and leader changes.

If a broker fails, an eligible in-sync follower can be elected leader. Replication improves availability and durability, but does not remove every failure window. A common production setup uses a replication factor of 3, though the right value depends on cost and fault tolerance needs.

Producer acknowledgements trade latency for durability:

| Setting | Meaning |
|---|---|
| `acks=0` | Producer does not wait for broker acknowledgement; weakest delivery confidence |
| `acks=1` | Leader acknowledges after the local write; a leader failure before replication may lose the record |
| `acks=all` | Leader waits for the in-sync replicas required by the broker’s replication policy; stronger durability, with higher latency |

`acks=all` is not necessarily “every configured replica” in all cases; `min.insync.replicas` and the current in-sync replica set affect the guarantee. Configure these together and understand the availability tradeoff.

## Kafka consumer progress and failures

Kafka consumers commit offsets to record how far they have processed each partition. Commit after processing if at-least-once behavior is wanted: a crash before commit can cause records to be processed again, so handlers should be idempotent. Committing before processing can result in lost work if the consumer then crashes. Kafka offset commits do not automatically make an external database update atomic with Kafka; use idempotency or an appropriate transaction/outbox design for that boundary.

When a consumer joins, leaves, or fails, Kafka rebalances partition assignments within its consumer group. Rebalancing restores work across remaining consumers but can pause or disrupt processing briefly. Keep consumer membership stable and processing times bounded where possible.

### Producer and consumer retries

- Kafka producer clients can retry transient send failures. Bound retries and use idempotent producer support where available to prevent retry duplicates within the producer-to-Kafka boundary. A producer retry setting alone does not make downstream side effects exactly once.
- Consumer retry behavior is usually implemented by the application or framework. A common pattern is: process the main topic, send transient failures to a retry topic with a delay/backoff, and send exhausted or non-retryable failures to a DLQ.
- Preserve the original message ID, attempt count, error details, and timestamp when moving a message. Alert on DLQ growth and provide a controlled replay path.
- Avoid immediately retrying a poison message in a tight loop; it can block progress or overload a dependency.

```text
Main topic ──consumer failure──▶ Retry topic(s) ──attempts exhausted──▶ DLQ
     ▲                                   │
     └──────────── replay after fix ─────┘
```

## Throughput, capacity, and retention

Scale horizontally by adding brokers and partitions, then use consumer groups to process partitions in parallel. Partition count sets a ceiling on parallelism within one group, and too many partitions also increase broker and controller overhead. Benchmark with realistic record sizes and replication settings.

Performance techniques include batching records at the producer, compressing batches, and tuning linger/batch sizes to balance throughput against latency. Compression reduces network and storage use but consumes CPU. Keep messages reasonably small; for large payloads, consider storing the object elsewhere and publishing a reference.

Kafka retention controls how long records remain available for replay; it is not necessarily tied to whether a consumer has read them. Common policies include time-based retention and size-based retention. A partition may be cleaned up when its configured time or size limits are reached. Values such as seven days or one gigabyte are configuration examples, not universal defaults. Set limits based on replay needs, storage budget, and expected traffic.

For capacity estimates, start with:

```text
raw storage ≈ messages/second × average message bytes × retention seconds × replication factor
```

Then include protocol/index overhead, compression effects, uneven partition distribution, and headroom for traffic spikes and broker failures.

## Common choices

| System | Typical fit | Useful characteristics |
|---|---|---|
| RabbitMQ | Task routing and work queues | Flexible routing, acknowledgements, and queue semantics |
| Apache Kafka | High-throughput event streams | Partitioned durable log, replay, and consumer groups |
| Amazon SQS | Managed cloud work queues | Managed operations, standard and FIFO queue options |

Product behavior varies by configuration; verify the guarantees you need rather than assuming every broker works the same way.

## Design checklist

1. What is the peak message rate and average message size?
2. Is the workload a task queue, an event stream, or both?
3. What delivery guarantee is required, and where is the message considered successfully processed?
4. What key needs ordering, and what parallelism is acceptable?
5. How long should messages be retained, and is replay required?
6. How are retries bounded, and what is the DLQ replay process?
7. How will consumers be made idempotent?
8. What happens when consumers or downstream dependencies are slower than producers?
9. Which metrics and alerts reveal backlog, lag, and poison messages?
