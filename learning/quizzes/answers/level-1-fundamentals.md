# Quiz Level 1 — Answers

## 1. What is a partition, and why is it the unit of parallelism?

A topic is split into partitions. Each partition is an ordered log stored on a broker. Partitions are the unit of parallelism because a consumer group assigns each partition to at most one consumer. To consume a topic with 6 partitions in parallel, you need up to 6 consumers in the group. Adding consumers beyond the partition count leaves extras idle.

## 2. What is an offset? Is it global?

An offset is the position of a record within one partition. It is not global across a topic. Partition 0 and partition 1 each start at offset 0. That is why Kafka tooling prints `topic:partition:offset`, for example `orders:1:42`.

## 3. What does a consumer group guarantee about a partition?

Within a group, a partition is assigned to at most one consumer at a time. This prevents two group members from processing the same partition concurrently. Different groups are independent and can each read the same partition.

## 4. Two consumers, 3 partitions; five consumers

With two consumers and three partitions, one consumer gets two partitions and the other gets one. With five consumers, only three can own a partition; two are idle. Kafka does not split a partition across consumers.

## 5. `earliest` vs `latest`

Both are fallbacks used when the group has **no committed offset** for a partition:

- `earliest`: start at the beginning of the partition.
- `latest`: start at the end, so only new records are read.

Once the group commits an offset, restarting resumes from the committed position. `earliest` does not rewind an existing group.

## 6. Producer key

The key influences partition selection. Kafka hashes the key to choose a partition, so the same key normally goes to the same partition. That gives per-key ordering. With a `null` key, the producer uses sticky/round-robin behavior across partitions, so records for the same entity can land on different partitions.

## 7. Ordering

Kafka guarantees order within a single partition. Across partitions there is no global order, because partitions are independent logs and consumers can read them at different speeds. If you need ordering for an entity, use that entity's id as the key so its records share a partition.

## 8. Broker vs controller; KRaft

A broker stores partitions and serves clients. The controller manages cluster metadata: leadership, topic configuration, and broker membership. KRaft is Kafka's built-in metadata quorum, so Kafka no longer needs an external ZooKeeper ensemble. Kafka 4 removed ZooKeeper support.

## 9. Retention

Retention is the rule that deletes old log segments based on time or size. After the retention period, the record can be deleted even if no consumer has read it. Retention is not "delete after consumption." The lab `orders` topic uses 24 hours.

## 10. Replication factor 1

RF=1 means one copy of each partition. If the broker dies, the data is unavailable. It is fine for a single-node lab because there is only one broker anyway. Production typically uses RF=3 with `min.insync.replicas=2` so the cluster survives a broker failure.

## Bonus 11. Consumer lag

Lag is the difference between the log-end offset (LEO) and the group's committed offset for a partition. If the LEO is 100 and the committed offset is 90, the lag is 10. Lag is per partition; tooling usually sums it.

## Bonus 12. Rebalance

A rebalance is the reassignment of partitions among consumers in a group. Triggers include a consumer joining or leaving, a subscribed topic's partition count changing, or a consumer failing to call `poll()` within `max.poll.interval.ms`. During a rebalance, consumption pauses briefly.
