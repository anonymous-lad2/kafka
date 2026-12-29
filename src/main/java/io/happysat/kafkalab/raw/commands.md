# Raw Kafka Producer & Consumer Guide

Think of Kafka like a **notebook** divided into **3 numbered sections** (**partitions `0`, `1`, `2`**), where every message gets a line number (**offset**):

- **`RawProducer`** = the **writer** putting new notes into the notebook.
- **`RawConsumer`** = the **reader** picking up notes line by line—without Spring Boot doing any magic in the background.

---

## Before You Start

1. Make sure Docker Kafka is running (from the project root):
   ```bash
   make up
   ```
2. Compile the Java files and save the dependency classpath (re-run this whenever you edit `RawConsumer.java` or `RawProducer.java`):
   ```bash
   ./mvnw -q compile dependency:build-classpath -Dmdep.outputFile=target/cp.txt
   ```

---

## Basic Run Commands

### Terminal 1 — Start `RawConsumer`
*(You can open more terminals and run this same command to start multiple consumers.)*
```bash
java -cp "target/classes:$(cat target/cp.txt)" io.happysat.kafkalab.raw.RawConsumer
```
Press **`Ctrl + C`** to stop it cleanly (its shutdown hook calls `consumer.wakeup()`, commits offsets, and leaves the group immediately).

### Terminal 2 — Run `RawProducer`
```bash
java -cp "target/classes:$(cat target/cp.txt)" io.happysat.kafkalab.raw.RawProducer
```

---

## Experiments You Can Try

> Re-run `./mvnw -q compile` after every code change before launching `java -cp ...`.

---

### Experiment 1: Write & Read One Message (Current Default)

Right now, [RawConsumer.java](RawConsumer.java) uses `consumer.assign(...)` on partition `0` only, and [RawProducer.java](RawProducer.java) sends one message with key `"order-42"`.

**Steps:**
1. Run `RawConsumer` in Terminal 1.
2. Run `RawProducer` in Terminal 2.

**What to observe:**
- Terminal 2 prints:
  ```text
  Sent -> topic=orders partition=0 offset=<N>
  ```
- Terminal 1 prints:
  ```text
  Consumed -> p=0 offset=<N> key=order-42 val={"amount":500}
  ```

---

### Experiment 2: Split Work & Watch a Rebalance (2 Consumers in a Group)

Imagine 3 pizza boxes (`orders-0`, `orders-1`, `orders-2`). One friend carries all 3. When a second friend joins the team (`orders-raw-group`), they split the boxes!

**What to replace in [RawConsumer.java](RawConsumer.java):**
Comment out the `assign` lines and uncomment `subscribe` (keep `seekToBeginning` commented out for now):

```java
// REPLACE the consumer.assign(...) lines with this:
consumer.subscribe(List.of("orders"), new ConsumerRebalanceListener() {
    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        System.out.println("Revoked: " + partitions + " --> committing sync");
        consumer.commitSync();
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        System.out.println("Assigned: " + partitions);
    }
});

// TopicPartition p0 = new TopicPartition("orders", 0);
// consumer.assign(List.of(p0));
```

**Steps:**
1. Recompile: `./mvnw -q compile`
2. Start **Consumer 1** in Terminal 1.
3. Start **Consumer 2** in Terminal 2 (same command).
4. Press **`Ctrl + C`** in Terminal 2 to stop Consumer 2.

**What to observe:**
- **When Consumer 1 starts alone:** `Assigned: [orders-0, orders-1, orders-2]` (owns all 3).
- **When Consumer 2 joins:**
  - Consumer 1 prints `Revoked: [orders-0, orders-1, orders-2]`, then `Assigned: [orders-0, orders-1]`.
  - Consumer 2 prints `Assigned: [orders-2]`.
- **When you `Ctrl + C` Consumer 2:**
  - Consumer 2 commits and calls `consumer.close()`.
  - Consumer 1 immediately takes all 3 partitions back (`Assigned: [orders-0, orders-1, orders-2]`).

---

### Experiment 3: Time Travel With `seek` & `seekToBeginning`

Even if your consumer already read and committed messages, you can rewind (or jump!) to any line number.

#### 3A. Replay everything from the beginning
**What to add** inside `onPartitionsAssigned` in [RawConsumer.java](RawConsumer.java):
```java
@Override
public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
    System.out.println("Assigned: " + partitions);
    consumer.seekToBeginning(partitions);
}
```
**What to observe:** Every time `RawConsumer` starts or rebalances, it re-reads all retained messages in `orders` starting from the oldest available offset.

#### 3B. Jump to a specific offset (and test out-of-range!)
**What to replace** inside `onPartitionsAssigned` in [RawConsumer.java](RawConsumer.java):
```java
@Override
public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
    System.out.println("Assigned: " + partitions);
    TopicPartition p0 = new TopicPartition("orders", 0);
    if (partitions.contains(p0)) { // guard needed if 2+ consumers split partitions!
        consumer.seek(p0, 999L);   // try a valid offset first, then try 999L
    }
}
```
**Try both settings in the `RawConsumer()` constructor:**
1. Keep `AUTO_OFFSET_RESET_CONFIG` as `"earliest"` → recompile and run:
   - Look in the logs for: `Fetch position ... is out of range for partition orders-0, resetting offset`
   - Kafka ignores `999` and resets back to the earliest available offset on `orders-0`.
2. Change `AUTO_OFFSET_RESET_CONFIG` to `"none"` → recompile and run:
   ```java
   props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
   ```
   - `poll()` throws `OffsetOutOfRangeException` instead of resetting!
   *(Remember to change it back to `"earliest"` afterward.)*

---

### Experiment 4: `assign()` vs `subscribe()` — Why Group Rules Disappear

With `subscribe()`, Kafka divides partitions so **each message goes to only one consumer** in the group. With `assign()`, you bypass the group coordinator completely.

**What to replace in [RawConsumer.java](RawConsumer.java):**
Comment out `consumer.subscribe(...)` and enable:
```java
TopicPartition p0 = new TopicPartition("orders", 0);
consumer.assign(List.of(p0));
```

**Steps:**
1. Recompile: `./mvnw -q compile`
2. Start **two** terminals running `RawConsumer`.
3. Run `RawProducer` in Terminal 3 (`order-42` goes to partition `0`).

**What to observe:**
- Neither terminal prints `Assigned:` / `Revoked:` (no `ConsumerRebalanceListener`, no group rebalancing).
- **Both** terminals read only `orders-0`—and **both** print the same `order-42` message!

---

### Experiment 5: Keys Control Which Partition Gets the Message

Let's send multiple orders from [RawProducer.java](RawProducer.java) to watch Kafka hash keys onto partitions `0`, `1`, and `2`.

**What to replace** inside `main()` in [RawProducer.java](RawProducer.java):
```java
void main() {
    try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
        List<String> keys = List.of("ord-101", "ord-102", "ord-103", "ord-104", "ord-105", "ord-101");

        for (int i = 0; i < keys.size(); i++) {
            String key = keys.get(i);
            String value = "{\"orderId\":\"" + key + "\",\"seq\":" + i + "}";
            ProducerRecord<String, String> record = new ProducerRecord<>("orders", key, value);

            producer.send(record, (RecordMetadata meta, Exception ex) -> {
                if (ex != null) {
                    System.out.println("Send failed: " + ex.getMessage());
                    return;
                }
                System.out.printf("Sent key=%s -> topic=%s partition=%d offset=%d%n",
                        key, meta.topic(), meta.partition(), meta.offset());
            });
        }

        producer.flush();
    }
}
```
*(Add `import java.util.List;` at the top of `RawProducer.java`.)*

**What to observe:**
- Both `"ord-101"` records always land on the **same partition**.
- Different keys spread across partitions `0`, `1`, and `2`.
- Keep [RawConsumer.java](RawConsumer.java) on `subscribe(...)` to see all 3 partitions consumed, or on `assign(p0)` to see only partition `0` records consumed!

---

### Experiment 6: Crash Before Commit (Why Duplicates Happen)

See at-least-once delivery in action when a consumer processes a message and crashes *before* saving its offset.

**What to add** inside the `for` loop in [RawConsumer.java](RawConsumer.java) (using `subscribe(...)`, and temporarily comment out `commitAsync` below it):
```java
for (ConsumerRecord<String, String> rec : records) {
    System.out.printf("PROCESSED (saved to DB) -> p=%d offset=%d key=%s val=%s%n",
            rec.partition(), rec.offset(), rec.key(), rec.value());

    // Simulate hard crash (like kill -9) BEFORE commit runs!
    // (Note: System.exit would run the shutdown hook and commit; halt(1) simulates a real crash.)
    if (rec.value().contains("crash")) {
        System.err.println("BOOM! Crashing before commit!");
        Runtime.getRuntime().halt(1);
    }
}

// Temporarily comment out commitAsync so the crash happens before committing:
// if (!records.isEmpty()) { ... }
```

**Steps:**
1. Recompile and start `RawConsumer` (make sure it is caught up with no lag first, or send a new message with `"crash"` in the value from `RawProducer`).
2. When `RawConsumer` crashes (`BOOM!`), remove the `halt(1)` block, recompile, and start `RawConsumer` again.

**What to observe:**
- The `"crash"` record is delivered **a second time** because its offset was never committed!
- **Lesson:** Kafka guarantees **at-least-once** delivery here—avoiding duplicate side effects requires an **idempotent consumer** (deduplicating by ID/key before applying the side effect).
