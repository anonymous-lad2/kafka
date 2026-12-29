# Idempotent Consumer & SQLite Lab Guide (`IdempotentWalletConsumer`)

Think of **`IdempotentWalletConsumer`** like a **bank teller with a receipt book (`processed_events`)**:

- Kafka delivers deposit slips (`evt-1`..`evt-5`).
- If the power goes out **after** putting cash in the vault (`wallet_ledger` / `wallets`) **before** marking the slip as read in Kafka (`commitSync()`), Kafka brings those slips back when power returns.
- **Phase 1 (Naive):** No receipt book → puts the same cash in a **second time** (`800` instead of `500`).
- **Phase 2 (Idempotent):** Checks the receipt book (`processed_events`) and updates the ledger & wallet inside **one single database transaction** → skips already-seen slips (`500`!).

---

## Before You Start (Clean Reset + Compile)

Run this whenever you want a fresh, clean test run:

```bash
rm -f target/wallet-naive.db target/wallet-idempotent.db
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --delete --group wallet-naive-group --group wallet-idempotent-group
./scripts/kafka.sh delete wallet-events && ./scripts/kafka.sh create wallet-events 3
./mvnw -q compile dependency:build-classpath -Dmdep.outputFile=target/cp.txt
```

---

## Quick Reference Commands

| Mode | Command | What it does |
|---|---|---|
| **`seed`** | `java -cp "target/classes:$(cat target/cp.txt)" io.happysat.kafkalab.raw.IdempotentWalletConsumer seed` | Sends `evt-1`..`evt-5` (`+100` each for `user-A`) |
| **`naive-crash`** | `java -cp "target/classes:$(cat target/cp.txt)" io.happysat.kafkalab.raw.IdempotentWalletConsumer naive-crash` | Phase 1: writes `evt-1..3`, hard-crashes before `commitSync()` |
| **`naive-recover`** | `java -cp "target/classes:$(cat target/cp.txt)" io.happysat.kafkalab.raw.IdempotentWalletConsumer naive-recover` | Phase 1: restarts & duplicates `evt-1..3` (`SUM = 800`) |
| **`idempotent-crash`** | `java -cp "target/classes:$(cat target/cp.txt)" io.happysat.kafkalab.raw.IdempotentWalletConsumer idempotent-crash` | Phase 2: writes `evt-1..3` in SQL tx, hard-crashes before `commitSync()` |
| **`idempotent-recover`** | `java -cp "target/classes:$(cat target/cp.txt)" io.happysat.kafkalab.raw.IdempotentWalletConsumer idempotent-recover` | Phase 2: restarts, skips `evt-1..3`, applies `evt-4..5` (`SUM = 500`) |
| **`status`** | `java -cp "target/classes:$(cat target/cp.txt)" io.happysat.kafkalab.raw.IdempotentWalletConsumer status` | Prints both SQLite DBs without running Kafka |

*(Press **`Ctrl + C`** to stop `naive-recover` or `idempotent-recover` after the summary prints.)*

---

## Experiments & Variations

> Re-run `./mvnw -q compile` after editing [IdempotentWalletConsumer.java](IdempotentWalletConsumer.java).

---

### Experiment 1: Phase 1 vs. Phase 2 Crash Test (Default)

**Steps:**
1. Run the **Clean Reset** commands above.
2. Run `seed`.
3. Run `naive-crash` (exits automatically right after `evt-3`).
4. Run `naive-recover`, wait for the summary, press `Ctrl + C`.
5. Run `idempotent-crash` (exits automatically right after `evt-3`).
6. Run `idempotent-recover`, wait for the summary, press `Ctrl + C`.

**What to observe:**
- **Phase 1 (`target/wallet-naive.db`):** `8` rows (`evt-1`, `evt-2`, `evt-3` appear **twice**), `SUM(amount) = 800`.
- **Phase 2 (`target/wallet-idempotent.db`):** Logs `[IDEMPOTENT] Duplicate skipped -> evt-1/2/3`, `5` rows, `SUM(amount) = 500`, `wallets[user-A].balance = 500`.

---

### Experiment 2: Forget to Check `if (inserted == 0)` in `applyIdempotent(...)`

See why `ON CONFLICT DO NOTHING` alone is **not** enough if you forget to check the updated row count!

**What to change** in `applyIdempotent(...)` ([IdempotentWalletConsumer.java](IdempotentWalletConsumer.java#L198-L202)):
Comment out the `if (inserted == 0)` guard:
```java
// if (inserted == 0) {
//     conn.rollback();
//     System.out.printf("[IDEMPOTENT] Duplicate skipped -> %s%n", event.eventId());
//     return;
// }
```

**Steps:** Reset, `seed`, run `idempotent-crash`, then `idempotent-recover`.

**What to observe (two crucial lessons):**
- Because `wallet_ledger` also has `UNIQUE` on `event_id`, `INSERT INTO wallet_ledger` throws `SQLiteConstraintException`, rolls back the transaction, and crashes the consumer—blocking the partition!
- **Even worse without `UNIQUE` on `wallet_ledger`:** `ON CONFLICT DO NOTHING` inserts `0` rows silently without throwing, and Java keeps going into `UPDATE wallets ... balance = balance + 100`—**double-crediting the wallet to `800`**!
- **Lesson:** Always check `if (inserted == 0)` (or combine the check into a single `WITH ... RETURNING` / `EXISTS` SQL statement). *(Restore `if (inserted == 0)` afterward.)*

---

### Experiment 3: Remove Static Membership (`group.instance.id`) After `halt(1)`

See what happens in Kafka when a consumer hard-crashes (`kill -9` / `halt(1)`) without `group.instance.id`.

**What to change** in `runConsumer(...)` ([IdempotentWalletConsumer.java](IdempotentWalletConsumer.java#L100)):
Comment out:
```java
// consumerProps.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, groupId + "-worker");
```

**Steps:** Reset, `seed`, run `idempotent-crash`, then **immediately** run `idempotent-recover` and watch the clock!

**What to observe:**
- `idempotent-recover` sits stuck at `(Re-)joining group` for up to **45 seconds** (`session.timeout.ms = 45000`) because the crashed consumer never sent `LeaveGroup`, so the broker waits for its session timeout to expire before reassigning partitions.
- With `GROUP_INSTANCE_ID_CONFIG` enabled, `idempotent-recover` takes over **immediately (< 1 second)** because the broker recognizes the same static worker ID! *(Restore line 100 afterward.)*

---

### Experiment 4: Key by `eventId` Instead of `userId` (Partition Ordering)

See why entity ID (`userId`) matters when partitioning events.

**What to change** in `seedEvents()` ([IdempotentWalletConsumer.java](IdempotentWalletConsumer.java#L71)):
Replace `evt.userId()` with `evt.eventId()`:
```java
producer.send(new ProducerRecord<>(TOPIC, evt.eventId(), payload), ...);
```

**Steps:** Reset, `seed`, and watch the `Seeded ...` output + run `idempotent-crash` / `idempotent-recover`.

**What to observe:**
- `evt-1`..`evt-5` scatter across partitions `0`, `1`, and `2` instead of staying together on partition `0`.
- `evt-3` may arrive **before** `evt-1` or `evt-2` (changing which subset gets duplicated/replayed on crash)!
- **Lesson:** Key wallet/order events by the entity you want ordered (`userId` / `orderId`), not by random `eventId`. *(Restore `evt.userId()` afterward.)*

---

### Experiment 5: Lag Backlog & Broker Restart Drill (M4 Capstone)

Practice watching consumer lag drain and surviving a mid-flight Kafka broker restart!

**What to add** temporarily in `runConsumer(...)` inside the `for` loop ([IdempotentWalletConsumer.java](IdempotentWalletConsumer.java#L120)):
```java
try { Thread.sleep(1500); } catch (InterruptedException ignored) {}
```

**Steps:**
1. Reset and run `seed` **3 times** (15 events on `wallet-events`).
2. Check lag before starting the consumer:
   ```bash
   make offsets TOPIC=wallet-events
   ```
3. Start `idempotent-recover` (recompiled with the 1.5s sleep).
4. While it is slowly processing `evt-1`, `evt-2`, ..., run in Terminal 2:
   ```bash
   make group GROUP=wallet-idempotent-group
   docker compose restart kafka
   ```
5. Keep watching `idempotent-recover` and run `status` after it finishes.

**What to observe:**
- `make group` shows `LAG` decreasing steadily as each batch commits.
- During `docker compose restart kafka`, the consumer logs temporary `DisconnectException` / coordinator rediscovery warnings, automatically reconnects once the broker is back, finishes processing every remaining event, and ends with `wallets[user-A].balance = 500` (because `evt-1..evt-5` all had the same `eventId`s across the 3 `seed` runs, duplicates were still skipped—zero data loss and zero double-credits!).

*(Remove the `Thread.sleep(1500)` afterward and recompile.)*
