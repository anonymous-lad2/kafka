# Spring Kafka Wiring

## Two ways to configure Kafka

Spring Boot can create the Kafka infrastructure for you, or you can create it yourself.

### Boot auto-configuration

If you only set properties:

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:19092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JacksonJsonSerializer
    consumer:
      group-id: sample-consumer-group
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JacksonJsonDeserializer
      properties:
        spring.json.trusted.packages: io.happysat.kafkalab.model
```

Boot creates:

- `ProducerFactory`
- `KafkaTemplate`
- `ConsumerFactory`
- `KafkaAdmin`
- a `ConcurrentKafkaListenerContainerFactory`

### Manual configuration

When you declare your own `ProducerFactory`, `KafkaTemplate`, `ConsumerFactory`, or listener container factory, Boot's auto-configuration **backs off** for that bean. It assumes you know what you are doing.

Consequences:

- `spring.kafka.producer.*` is no longer applied to your producer.
- `spring.kafka.consumer.*` is no longer applied to your consumer.
- Your manual `HashMap` is the source of truth.

This is not wrong. It is a choice. The mistake is having **two** sources of truth and not knowing which one is active.

## Bean responsibilities

| Bean | Responsibility |
|---|---|
| `ProducerFactory` | Creates Kafka producers; holds producer config |
| `KafkaTemplate` | Convenience wrapper around a producer; thread-safe |
| `ConsumerFactory` | Creates Kafka consumers; holds consumer config |
| `ConcurrentKafkaListenerContainerFactory` | Creates listener containers; controls concurrency, ack mode, error handling |
| `KafkaAdmin` | Creates/validates topics declared as `NewTopic` beans |
| `NewTopic` | A description of a topic; not a runtime lookup service |

`KafkaTemplate` is the object you inject into services. `ProducerFactory` is infrastructure.

## The two-broker trap in the current code

Current state:

- `KafkaProducerConfig` hardcodes `localhost:19092`.
- `KafkaConsumerConfig` hardcodes `localhost:19092`.
- `application.yml` has the entire `spring.kafka` block commented out.
- `TopicConfig` declares a `NewTopic` bean.

`NewTopic` beans are applied by `KafkaAdmin`. `KafkaAdmin` is auto-configured by Boot and uses `spring.kafka.bootstrap-servers`. With that property commented out, it falls back to the default `localhost:9092`.

Your machine has another Kafka stack on `9092` (`storyboard`). So:

- your producer/consumer talk to the lab broker on `19092`;
- your `KafkaAdmin` may talk to the other broker on `9092`;
- topic creation/validation and actuator health may refer to the wrong cluster.

Fix direction: keep `spring.kafka.bootstrap-servers: localhost:19092` active for `KafkaAdmin`, or define a `KafkaAdmin` bean explicitly. Do not leave admin on a different cluster than your factories.

## `NewTopic` and partitions

`TopicConfig` currently declares `orders` with **1 partition**. The lab's `orders` topic was created by `scripts/init-topics.sh` with **3 partitions**.

`NewTopic` does not resize an existing topic. If the topic exists with a different partition count, `KafkaAdmin` may log an error or skip creation. Pick one source of truth:

- let the script create `orders` with 3 partitions, or
- let `KafkaAdmin` create it and remove the script's creation.

For learning partitions, 3 is more useful than 1.

## Listener container factory

The container factory is the bridge between `@KafkaListener` and a `ConsumerFactory`.

It needs:

- a `ConsumerFactory`;
- a concurrency value (how many consumer threads);
- an ack mode;
- an error handler.

Current code sets the consumer factory. Concurrency defaults to 1. That is fine for the first slice; later you will compare concurrency with partition count.

`@KafkaListener(groupId = "...")` overrides the group id configured in the consumer factory. Having both is not a bug, but it is another duplicate source of truth.

## Controller wiring

Current controller:

```java
@Controller("/app")
public class MessageController {
    private MessageProducer messageProducer;
    ...
}
```

Three separate issues:

1. `@Controller("/app")` sets the **bean name**, not a URL prefix. Use a class-level `@RequestMapping` for a path.
2. A plain private field is not injected. Spring needs a constructor, a setter, or `@Autowired`. Constructor injection is the usual choice.
3. A `@PostMapping` method with a complex parameter needs `@RequestBody` to read JSON. Without it, Spring treats the parameter as a model attribute and binds query/form data.
4. `@Controller` plus a `String` return value is a view name. For JSON/plain REST responses, `@RestController` is the simpler choice.

## Async send

`KafkaTemplate.send()` returns `CompletableFuture<SendResult<K,V>>`.

If you write:

```java
template.send(topic, key, value);
```

you have started an asynchronous operation and thrown away the result. A broker failure, serialization failure, or timeout is invisible to your caller.

For learning, log the metadata on success and log the exception on failure. Later you will decide whether the HTTP request should wait for Kafka or return `202 Accepted`.

## Flow in the current app

```text
HTTP POST
  -> MessageController
  -> MessageProducer
  -> KafkaTemplate
  -> ProducerFactory
  -> broker: orders partition N

broker: orders
  -> ConsumerFactory
  -> ConcurrentKafkaListenerContainerFactory
  -> @KafkaListener
  -> MessageConsumer
```

`KafkaAdmin` is a separate path:

```text
KafkaAdmin -> NewTopic bean -> broker
```

If `KafkaAdmin` and the factories use different bootstrap servers, the arrows point at different clusters.

## Wiring checklist

- [ ] Does the producer value serializer implement Kafka's `Serializer`?
- [ ] Does the consumer value deserializer implement Kafka's `Deserializer`?
- [ ] Do producer and consumer use the same topic?
- [ ] Does the topic exist, with the partition count you expect?
- [ ] Do all Kafka clients use the same bootstrap server?
- [ ] Is the controller field injected?
- [ ] Is the service's topic name independent of a `@Configuration` class?
- [ ] Is the POST body annotated with `@RequestBody`?
- [ ] Is the send future observed?
