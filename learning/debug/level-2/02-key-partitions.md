# Debug 06 — All Messages in One Partition

**Level:** 2  
**Related note:** `../../notes/01-kafka-mental-model.md`

## Symptom

Every message goes to the same partition. Adding consumers does not increase parallelism. You expected different orders to spread across the 3 partitions.

## Broken code

```java
template.send("orders", "orderId", message);
```

## What to inspect

1. What is the key for each record?
2. How does Kafka choose a partition from a key?
3. What happens with a `null` key?
4. How many partitions does `orders` actually have?
5. What does `TopicConfig` declare?

## Questions

- Is `"orderId"` the same as `message.getOrderId()`?
- If every record has the same key, what partition do they share?
- If every record has a different key, are they guaranteed to spread evenly?
- Why does a 1-partition topic make consumer concurrency useless?
- How can you see the partition of a record?

## Hint

<details>
<summary>Reveal hint</summary>

The key is the literal string `"orderId"` for every record. Kafka hashes the key to choose a partition, so a constant key means a constant partition. The entity id is the value you want to hash.

</details>

## Fix direction

<details>
<summary>Reveal fix direction</summary>

Use `message.getOrderId()` as the key (or accept a key parameter). Then align the topic with the lab's 3 partitions. `TopicConfig` currently declares 1 partition; `NewTopic` will not resize an existing topic.

</details>

## Experiment

1. Run `make describe TOPIC=orders`. How many partitions?
2. Send two messages with different `orderId` values.
3. Inspect partitions in Kafka UI, or run the console consumer with `print.partition=true`.
4. Run `make offsets TOPIC=orders` and compare per-partition offsets.

Useful console command:

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 \
  --topic orders \
  --from-beginning \
  --property print.key=true \
  --property print.partition=true
```

## Done when

- Different order ids can land on different partitions.
- The same order id consistently lands on the same partition.
- You can explain why a 1-partition topic cannot be consumed in parallel by a group.
