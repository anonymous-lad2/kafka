# Roadmap and Current Position

## Where you are

You have moved past the starter:

- manual `ProducerFactory` + `KafkaTemplate`;
- manual `ConsumerFactory` + `ConcurrentKafkaListenerContainerFactory`;
- a producer service, a consumer listener, a controller, and a `NewTopic` bean;
- a typed `CustomMessage` with setters;
- an unused `OrderEvent` record.

The slice is **not green yet**. The current blockers are in `notes/04-your-current-code.md`.

## Milestones

| Milestone | Goal | Proof | Status |
|---|---|---|---|
| M0 | Broker + CLI literacy | `make up`, `make init`, `make smoke`; describe/consume/group commands | |
| M1 | Boot connects | `/actuator/health` UP; no broker warnings | |
| M2.1 | Green vertical slice | One POST/runner reaches the listener with non-null fields | **current** |
| M2.2 | Keys, partitions, ordering | Same key → same partition; two consumers split partitions | |
| M2.3 | Retries + DLT | Poison record lands in `orders.DLT`; good records continue | |
| M2.4 | Real tests | Listener unit test + Testcontainers integration test | |
| M3 | Raw Kafka client | `poll`, `commitSync`, `seek`, `assign` demonstrated | |
| M4 | Guarantees + capstone | Idempotent consumer, transactions, lag, broker restart drill | |

## Current blockers

| Symptom | Likely cause | Drill |
|---|---|---|
| Producer fails when creating the value serializer | `JacksonJsonDeserializer` used where a serializer is required | `debug/level-1/01-producer-serializer.md` |
| NPE when POSTing | `MessageController.messageProducer` is never injected | `debug/level-1/02-controller-injection.md` |
| NPE before send | `MessageProducer.topicConfig` is never injected | `debug/level-1/03-topicconfig-null.md` |
| JSON body arrives as null fields | Missing `@RequestBody`; `@Controller` instead of `@RestController` | `debug/level-1/04-request-body.md` |
| Topic/admin behavior looks wrong | `KafkaAdmin` defaults to `localhost:9092`; custom factories use `19092` | `notes/02-spring-kafka-wiring.md` |

## Future topics

These are written up in `notes/05-future-topics.md`.

1. Partitions, offsets, lag, rebalances
2. Retries, DLT, poison messages
3. Testing with a real broker
4. Raw `KafkaProducer` / `KafkaConsumer`
5. At-least-once, idempotency, transactions
6. Schema Registry, Avro/Protobuf
7. Kafka Streams
8. Security (SASL/TLS)
9. Observability and operations

## Next three actions

1. Fix the producer value serializer.
2. Inject the producer into the controller.
3. Remove the `TopicConfig` field from the producer and use a topic name that is not obtained by calling a `@Bean` method.

After each change: run the app and POST one message. Do not fix all three at once.
