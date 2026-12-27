# Quiz Level 2 — Answers

## 1. Auto-configuration backoff

Declaring `ProducerFactory` or `KafkaTemplate` makes Boot's Kafka auto-configuration back off for that bean. Your `HashMap` config is used. `spring.kafka.producer.*` is not applied to your producer. The same logic applies to `ConsumerFactory` and the listener container factory. `KafkaAdmin` can still be auto-configured and still reads `spring.kafka.bootstrap-servers`.

## 2. `ProducerFactory` vs `KafkaTemplate`

`ProducerFactory` creates and configures producers. `KafkaTemplate` is a thread-safe convenience wrapper around a producer; you inject it into services. The factory is infrastructure; the template is the API you use.

## 3. Container factory

It needs a `ConsumerFactory` and lifecycle settings such as concurrency, ack mode, and an error handler. `setConcurrency` controls how many consumer threads/listener containers run. It is not a place to pass the consumer factory.

## 4. `KafkaAdmin`

`KafkaAdmin` creates or validates topics declared as `NewTopic` beans. It is auto-configured and uses `spring.kafka.bootstrap-servers`. In the current code that property is commented out, so it defaults to `localhost:9092`. The custom producer/consumer factories use `localhost:19092`. On this machine, `9092` is the separate `storyboard` Kafka stack, so admin/topic operations may target the wrong cluster.

## 5. Producer value serializer

`VALUE_SERIALIZER_CLASS_CONFIG` expects a class implementing Kafka's `Serializer`. `JacksonJsonDeserializer` implements `Deserializer`, not `Serializer`. It compiles because the config map is `Map<String, Object>`, so there is no type checking. At runtime Kafka instantiates it and fails when it is used as a serializer. The correct family is the Jackson 3 serializer, `JacksonJsonSerializer` (not the deserializer).

## 6. Controller field injection

Spring does not inject arbitrary private fields. With no constructor, setter, or `@Autowired`, `messageProducer` stays null. Options are constructor injection, setter injection, or field injection. Constructor injection is preferred because the dependency is required, the field can be `final`, and the object cannot be created in an invalid state.

## 7. `@Controller("/app")`

`@Controller` is a specialization of `@Component`; its `value` sets the bean name, not a URL path. A class-level path needs `@RequestMapping("/app")` (or a path on each mapping). For REST responses, `@RestController` is the simpler annotation.

## 8. `@RequestBody`

Without `@RequestBody`, Spring treats a complex parameter as a model attribute and tries to bind query/form parameters. A JSON body is not read into the object. `@RequestBody` tells Spring to use an HTTP message converter (for example, Jackson) to deserialize the body. Missing it typically gives null fields or a 400/415 error.

## 9. Literal key

The key is the literal string `"orderId"` for every message, so every record hashes to the same partition. That gives ordering for all messages but no parallelism. Use the actual entity id, for example `message.getOrderId()`, so each order's records share a partition while different orders spread across partitions. Also check the topic's partition count: `TopicConfig` says 1, while the lab topic has 3.

## 10. Ignoring the send future

`send()` is asynchronous. The method returns before the broker acknowledges the record. If serialization or delivery fails, the future completes exceptionally, but nobody observes it. Log the `RecordMetadata` (topic, partition, offset) on success and the exception on failure. For an HTTP request, decide whether to wait (`get`/`join` with a timeout) or return `202 Accepted`.

## Bonus 11. `NewTopic` on an existing topic

`NewTopic` describes the desired topic for `KafkaAdmin`. It does not resize an existing topic. If the topic exists with a different partition count, admin may log an error or skip creation. Choose one source of truth: the init script or the `NewTopic` bean. For partition exercises, 3 is more useful than 1.

## Bonus 12. Concurrency 4, partitions 3

Only three consumer threads can own a partition. The fourth is idle. The same is true for extra app instances in the same group: partitions cap useful parallelism.
