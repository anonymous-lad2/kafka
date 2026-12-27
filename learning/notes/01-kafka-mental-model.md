# Kafka Mental Model

## Kafka is a log, not a queue

A queue usually removes a message when a consumer reads it. Kafka keeps records in an ordered, append-only log. Consumers read at their own position. Retention decides when old records are deleted; consumption does not.

That is why Kafka can support replay, multiple independent consumers, and very high throughput.

## Broker, controller, KRaft

- **Broker:** stores partitions and serves producers/consumers.
- **Controller:** manages cluster metadata: leaders, topic configuration, broker membership.
- **KRaft:** Kafka's built-in metadata quorum. Kafka 4 is KRaft-only; ZooKeeper is gone.

In this lab, one container is both broker and controller. That is convenient, not production-like.

## Topic, partition, offset

A **topic** is a named stream. It is split into **partitions**.

```text
orders topic
  partition 0:  [0] [1] [2] [3] ...
  partition 1:  [0] [1] ...
  partition 2:  [0] [1] [2] ...
```

- An **offset** is the position of a record **within one partition**.
- Offsets are not global across a topic. `orders:0:3` means partition 0, offset 3.
- A partition is the unit of **ordering** and **parallelism**.
- More partitions allow more consumers in a group to work in parallel.

## Record anatomy

A Kafka record has:

- key (bytes, optional)
- value (bytes)
- headers (metadata)
- timestamp
- partition
- offset (assigned by the broker after append)

The producer serializes Java objects to bytes. The consumer deserializes bytes back to Java objects. Kafka itself does not know JSON.

## Producer

A producer:

1. serializes key and value;
2. chooses a partition:
   - explicit partition, or
   - hash of the key, or
   - sticky/round-robin behavior when the key is null;
3. sends to the partition leader;
4. waits according to `acks` and retries;
5. returns metadata: topic, partition, offset.

`KafkaTemplate.send()` is asynchronous. It returns a future. Ignoring the future means you also ignore failures.

## Consumer and consumer group

A consumer:

1. subscribes to topics;
2. joins a **consumer group**;
3. is assigned partitions;
4. calls `poll()`, receives records, processes them;
5. commits offsets.

Within one group:

- each partition is assigned to **at most one** consumer;
- if there are more consumers than partitions, some consumers sit idle;
- if a consumer dies, its partitions are reassigned (a **rebalance**).

Different groups are independent. Group A can be at offset 10 while group B is at offset 3.

## Offsets and `auto-offset-reset`

`auto-offset-reset` applies only when the group has **no committed offset** for a partition:

- `earliest`: start at the beginning of the log;
- `latest`: start at the end, so only new records are seen.

Once a group has committed an offset, restarting the group resumes from that offset. `earliest` is not a rewind button.

## Retention and replication

- **Retention** deletes old records based on time or size. The `TopicConfig` bean requests 24 hours for `orders`; the init script creates the topic with broker defaults, so verify with `make describe`.
- **Compaction** is a different cleanup policy: keep the latest record per key.
- **Replication factor** is the number of copies of each partition.
  - RF=1 in this lab: one copy, no broker-failure tolerance.
  - Production usually uses RF=3 and `min.insync.replicas=2`.

## This lab's topology

```text
Host app (localhost:19092) ─┐
Kafka UI (kafka:29092) ─────┼──> kafka-lab-broker
CLI inside broker ──────────┘    single KRaft node
                                 auto-create: off
                                 broker default partitions: 3
                                 (TopicConfig currently asks for 1)
```

Two listeners exist because the advertised address must match where the client runs. A client can connect successfully and then hang if the metadata advertises an address it cannot reach.

## Useful commands

```bash
make topics
make describe TOPIC=orders
make offsets TOPIC=orders
make groups
make group GROUP=sample-consumer-group
make consume TOPIC=orders GROUP=orders-lab
```

## Common beginner assumptions

| Assumption | Reality |
|---|---|
| "Offset is global." | Offset is per partition. |
| "Earliest always replays." | A committed offset wins. |
| "More concurrency always means more throughput." | Partitions cap parallelism. |
| "No key means ordering." | Ordering is per partition, and null keys spread records. |
| "The topic will be created automatically." | Auto-create is disabled in this lab. |
| "`send()` is synchronous." | It returns a future. |
| "The consumer group is the app instance." | The group is a logical subscription; instances share it. |
| "Deleting a topic deletes consumer group offsets immediately." | Group metadata can outlive topic deletion for a while. |
