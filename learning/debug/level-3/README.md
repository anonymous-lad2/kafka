# Debug Level 3 — Unlock After the Basic Slice

Do not start these until M2.2 (keys/partitions) is green. They assume you can already produce and consume a typed record.

## Planned drills

### 01 — The poison message

A malformed JSON record is consumed. The listener throws. What happens to the partition? How many retries? How does the record reach `orders.DLT`?

**Concepts:** `DefaultErrorHandler`, `FixedBackOff`, `DeadLetterPublishingRecoverer`, DLT headers, partition blocking.

### 02 — The retry storm

The listener always throws. The consumer keeps retrying the same record. Good records behind it never arrive. How do you bound the retries and move on?

**Concepts:** retry budget, non-retryable exceptions, DLT, `seek`.

### 03 — The duplicate after the crash

The listener writes to a database, then the app crashes before the offset is committed. After restart, the same record is delivered again. Why is this correct at-least-once behavior? Where should idempotency live?

**Concepts:** at-least-once, idempotent consumer, unique keys, upsert.

### 04 — The rebalance during processing

A second consumer joins while the first is processing a batch. Partitions move. What happens to the in-flight records? What is `max.poll.interval.ms`?

**Concepts:** rebalance, `ConsumerRebalanceListener`, cooperative assignor, poll loop.

### 05 — Read-process-write

Consume from `orders`, produce to `orders.enriched`, and commit both atomically.

**Concepts:** transactions, `sendOffsetsToTransaction`, `transactional.id`, exactly-once within Kafka.

## Rules

- One drill at a time.
- Write the expected behavior before running.
- Change one thing, then run the proof.
- If the partition blocks, inspect lag before restarting anything.

## Related notes

- `../../notes/05-future-topics.md`
- `../../notes/01-kafka-mental-model.md`
