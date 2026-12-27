# Future Topics — Guidance

This is the direction after the first slice is green. Do not start all of these at once.

## 1. Partitions, offsets, lag, rebalances

**Why:** Most Kafka surprises are partition/offset surprises.

**Learn:**

- partition count vs consumer concurrency;
- committed offset vs log-end offset (LEO);
- lag = LEO − committed offset;
- rebalance triggers: consumer join/leave, partition change, `max.poll.interval.ms`;
- sticky/cooperative assignors.

**Exercise:** Produce keyed records into 3 partitions; run two consumers in one group; kill one; watch the reassignment and lag.

**Proof:** Explain why a 5-consumer group on a 3-partition topic has 2 idle consumers.

## 2. Retries, DLT, poison messages

**Why:** Real streams contain bad records. The default behavior can block a partition forever.

**Learn:**

- `DefaultErrorHandler`;
- fixed/backoff retry;
- `DeadLetterPublishingRecoverer`;
- DLT topic naming (`orders.DLT`);
- record headers with the exception;
- why retries block the partition;
- idempotency before retrying side effects.

**Exercise:** Send malformed JSON; observe retries; route it to `orders.DLT`; prove good records continue.

**Proof:** `orders.DLT` contains the poison record with cause headers.

## 3. Testing with a real broker

**Why:** Mocking `KafkaTemplate` proves almost nothing about Kafka behavior.

**Learn:**

- plain unit test of the listener method;
- `@SpringBootTest` + Testcontainers Kafka;
- `@ServiceConnection`;
- Awaitility instead of `Thread.sleep`;
- unique topics/groups per test;
- test isolation.

**Exercise:** One unit test, one integration test that sends and waits for consumption.

**Proof:** `./mvnw test` is green with the local Compose stack stopped.

## 4. Raw Kafka client

**Why:** Spring hides the poll loop. Writing it once makes the abstractions obvious.

**Learn:**

- `KafkaProducer.send(ProducerRecord, Callback)`;
- `RecordMetadata` (topic, partition, offset);
- `KafkaConsumer.subscribe` + `poll(Duration)`;
- `enable.auto.commit=false`;
- `commitSync` / `commitAsync`;
- `seek`, `seekToBeginning`, `assign`;
- `ConsumerRebalanceListener`.

**Exercise:** A raw producer that prints metadata; a raw consumer that processes, commits manually, and can seek.

**Proof:** Explain every line of a `poll` loop without Spring.

## 5. Delivery guarantees, idempotency, transactions

**Why:** "Exactly once" is a system property, not a Kafka checkbox.

**Learn:**

- at-most-once vs at-least-once vs exactly-once;
- idempotent producer (`enable.idempotence`);
- `acks=all`, `min.insync.replicas`;
- consumer idempotency (unique key/upsert);
- transactions and `sendOffsetsToTransaction`;
- read-process-write.

**Exercise:** Crash the consumer after a side effect but before commit; observe the duplicate; make the sink idempotent.

**Proof:** You can explain why duplicates still occur and where the real fix lives.

## 6. Schema Registry, Avro, Protobuf

**Why:** JSON with Java type headers is a weak cross-service contract.

**Learn:**

- schema evolution and compatibility modes;
- Avro/Protobuf;
- Schema Registry;
- why the registry is separate from the broker.

**Exercise:** Replace the JSON event with a schema-backed event and evolve it compatibly.

## 7. Kafka Streams

**Why:** Some problems are stream processing, not request/response.

**Learn:**

- KStream vs KTable;
- stateless vs stateful operations;
- windowing;
- state stores;
- exactly-once in Streams.

**Exercise:** A running count or enrichment stream.

## 8. Security

**Why:** Production clusters are rarely PLAINTEXT.

**Learn:**

- SASL/SCRAM and SASL/GSSAPI;
- TLS;
- ACLs;
- principal/authorizer basics.

**Exercise:** Add SASL/TLS to the local cluster and connect one client.

## 9. Observability and operations

**Why:** A working demo and a working service are different things.

**Learn:**

- consumer lag;
- Micrometer/Kafka client metrics;
- broker health;
- delivery timeout and retry storms;
- partition skew/hot keys;
- broker restart behavior.

**Exercise:** Build a backlog, watch lag, restart the broker, prove recovery.

## Recommended order

1. Partitions/offsets
2. Errors/DLT
3. Tests
4. Raw client
5. Idempotency/transactions
6. Schema Registry
7. Streams
8. Security
9. Observability

The first four are the core of everyday Kafka work. The rest depend on the kind of system you are building.
