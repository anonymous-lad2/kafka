# Raw Kafka Transactions Guide (`RawConsumerV2`)

Think of **`RawConsumerV2`** like an **all-or-nothing sealed envelope**:

1. Read messages from `orders`
2. Uppercase each message and write it to `enriched-orders`
3. Save the `orders` offset **inside the same transaction**
4. Either **everything succeeds together** (`commitTransaction()`), or **everything is cancelled** (`abortTransaction()`)

---

## Before You Start

1. Make sure Kafka is running and `enriched-orders` exists:
   ```bash
   make up
   ./scripts/kafka.sh create enriched-orders 3
   ```
2. Compile and build the runtime classpath (re-run `./mvnw -q compile` after any edit to `RawConsumerV2.java`):
   ```bash
   ./mvnw -q compile dependency:build-classpath -Dmdep.outputFile=target/cp.txt
   ```

---

## Run Commands

### Terminal 1 — Start `RawConsumerV2` (pass an instance ID like `0`, `1`, ...)
```bash
java -cp "target/classes:$(cat target/cp.txt)" io.happysat.kafkalab.raw.RawConsumerV2 0
```
*(If you omit the ID, it defaults to `0` → `transactional.id = order-enricher-tx-0`. Press **`Ctrl + C`** to stop cleanly.)*

### Terminal 2 — Read `enriched-orders` with `read_committed`
```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 \
  --topic enriched-orders \
  --from-beginning \
  --isolation-level read_committed \
  --property print.key=true
```

### Terminal 3 — Send a test message & check group offsets
```bash
java -cp "target/classes:$(cat target/cp.txt)" io.happysat.kafkalab.raw.RawProducer
make group GROUP=orders-enricher-group
```

---

## Experiments for `RawConsumerV2`

> Re-run `./mvnw -q compile` after editing `RawConsumerV2.java` before running `java -cp ...`.

---

### Experiment 1: Atomic Read → Transform → Write

**Steps:**
1. Start `RawConsumerV2 0` in Terminal 1.
2. Start the `read_committed` console consumer on `enriched-orders` in Terminal 2.
3. Run `RawProducer` in Terminal 3.

**What to observe:**
- Terminal 1 prints `Committed tx batch (1 records)`.
- Terminal 2 prints the uppercased message (`order-42` → `{"AMOUNT":500}`).
- `make group GROUP=orders-enricher-group` shows `CURRENT-OFFSET == LOG-END-OFFSET` (`LAG = 0`)—committed atomically via `sendOffsetsToTransaction(...)`.

---

### Experiment 2: Multi-Instance Scaling vs. Zombie Fencing

Each running instance must have its **own** `transactional.id` (`order-enricher-tx-0`, `order-enricher-tx-1`).

#### 2A. Two instances working together (no fencing)
1. Terminal 1:
   ```bash
   java -cp "target/classes:$(cat target/cp.txt)" io.happysat.kafkalab.raw.RawConsumerV2 0
   ```
2. Terminal 2:
   ```bash
   java -cp "target/classes:$(cat target/cp.txt)" io.happysat.kafkalab.raw.RawConsumerV2 1
   ```
**What to observe:** Both stay alive, split `orders`'s 3 partitions (`[orders-0, orders-1]` and `[orders-2]`), and commit transactions independently.

#### 2B. Trigger Zombie Fencing (`ProducerFencedException`)
1. Keep Terminal 1 running with ID `0`.
2. In Terminal 2, start a **second** instance with the **same** ID `0`:
   ```bash
   java -cp "target/classes:$(cat target/cp.txt)" io.happysat.kafkalab.raw.RawConsumerV2 0
   ```
**What to observe:**
- Terminal 2 bumps the epoch for `order-enricher-tx-0`.
- Terminal 1 immediately throws `ProducerFencedException: There is a newer producer with the same transactionalId which fences the current one`, closes its producer, sends `LeaveGroup`, and exits safely.

---

### Experiment 3: Watch an Aborted Transaction (`read_committed` vs. `read_uncommitted`)

See why downstream consumers **must** use `read_committed` when reading transactional topics.

**What to add** inside the `for` loop in [RawConsumerV2.java](RawConsumerV2.java) right after `producer.send(...)`:
```java
producer.send(new ProducerRecord<>("enriched-orders", rec.key(), enriched));

if (rec.value() != null && rec.value().contains("abort")) {
    producer.flush(); // ensure the uncommitted record hits the broker before aborting
    throw new KafkaException("Simulated tx failure!");
}
```

**Steps:**
1. Recompile: `./mvnw -q compile`
2. Start `RawConsumerV2 0` in Terminal 1.
3. Open two console consumers on `enriched-orders` (without `--from-beginning` so you only watch new records):
   - **Terminal 2 (`read_committed`):**
     ```bash
     docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
       --bootstrap-server kafka:29092 \
       --topic enriched-orders \
       --isolation-level read_committed \
       --property print.key=true
     ```
   - **Terminal 3 (`read_uncommitted`):**
     ```bash
     docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
       --bootstrap-server kafka:29092 \
       --topic enriched-orders \
       --isolation-level read_uncommitted \
       --property print.key=true
     ```
4. Send an `"abort"` message into `orders`:
   ```bash
   printf 'tx-fail:{"msg":"abort"}\n' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
     --bootstrap-server kafka:29092 \
     --topic orders \
     --property parse.key=true \
     --property key.separator=:
   ```

**What to observe:**
- `RawConsumerV2` enters `catch (KafkaException e)`, runs `producer.abortTransaction()`, rewinds via `resetConsumerToLastCommittedOffsets(...)`, and retries the record.
- **Terminal 3 (`read_uncommitted`)** prints `{"MSG":"ABORT"}` over and over because it reads uncommitted/aborted records.
- **Terminal 2 (`read_committed`)** prints **nothing**—aborted transaction records are completely hidden!

*(Stop `RawConsumerV2`, remove the `"abort"` `if` block, recompile, and restart to let it finish cleanly.)*

---

### Note: Where Transactions Stop (Kafka vs. Databases/APIs)

`RawConsumerV2` gives **exactly-once visibility inside Kafka** (`orders` → `enriched-orders` for `read_committed` consumers). If you add a **database write or payment API call** inside the `for` loop and the transaction aborts and retries, that external call **will run again**—so external side effects still require idempotency (`processed_events`, `UNIQUE(event_id)`, or `Idempotency-Key`).
