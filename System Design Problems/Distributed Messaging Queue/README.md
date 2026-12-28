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
