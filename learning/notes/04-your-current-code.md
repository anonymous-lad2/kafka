# Your Current Code Map

This note describes the code as it exists today. Line numbers will move; use the class and method names.

## Classes

| Class | Role | Current issue |
|---|---|---|
| `KafkaLabApplication` | Boot entry point | None |
| `KafkaProducerConfig` | `ProducerFactory` + `KafkaTemplate` | Value serializer is `JacksonJsonDeserializer` (a deserializer) |
| `KafkaConsumerConfig` | `ConsumerFactory` + listener container factory | Wired correctly; concurrency defaults to 1 |
| `TopicConfig` | `NewTopic` for `orders` | Declares 1 partition; lab topic has 3 |
| `MessageProducer` | Sends `CustomMessage` | `topicConfig` is never injected; literal key; future ignored |
| `MessageConsumer` | `@KafkaListener` on `orders` | None for the first slice |
| `MessageController` | HTTP entry point | Field not injected; path/annotation issues; no `@RequestBody` |
| `CustomMessage` | Mutable POJO | Has setters now; Jackson can populate it |
| `OrderEvent` | Record | Unused; decide whether to replace `CustomMessage` later |

## Request flow

```text
POST /send (or /app/send?)
  -> MessageController
  -> MessageProducer.sendMessage()
  -> KafkaTemplate.send("orders", "orderId", message)
  -> ProducerFactory -> broker
```

Current failure points in that flow:

1. `MessageController.messageProducer` is null.
2. `MessageProducer.topicConfig` is null.
3. The producer value serializer is a deserializer.
4. The key is the literal string `"orderId"` for every message.
5. The send future is ignored.

## Consumer flow

```text
broker: orders
  -> ConsumerFactory (JacksonJsonDeserializer<CustomMessage>)
  -> listener container factory
  -> @KafkaListener(groupId = "sample-consumer-group")
  -> MessageConsumer.listen()
```

This side is mostly fine. The listener will receive records only if:

- the producer actually sends;
- the record bytes are valid JSON;
- the topic exists;
- the consumer group/offset behavior is understood.

## Admin flow

```text
KafkaAdmin -> NewTopic("orders", 1 partition)
```

`KafkaAdmin` is auto-configured and uses `spring.kafka.bootstrap-servers`. That property is currently commented out, so it defaults to `localhost:9092`. The custom factories use `localhost:19092`.

This means admin/topic operations may target the other Kafka stack on this machine.

## Controller issues

Current code:

```java
@Controller("/app")
public class MessageController {
    private MessageProducer messageProducer;

    @GetMapping()
    public String Welcome() { ... }

    @PostMapping("/send")
    public void SendMessage(CustomMessage message) { ... }
}
```

Issues:

- `@Controller("/app")` sets the bean name, not the URL prefix.
- `messageProducer` has no constructor/`@Autowired`, so it stays null.
- `@PostMapping` without `@RequestBody` does not bind JSON.
- `@Controller` plus a `String` return is a view name, not a REST body.
- Method names are capitalized; style only.

## Fix order

Do not fix everything at once.

1. **Producer serializer:** use the Jackson 3 serializer, not the deserializer.
2. **Controller injection:** inject `MessageProducer`.
3. **Topic name:** remove the `TopicConfig` field from `MessageProducer`; use a constant or property.
4. **Controller annotations:** make it a REST controller, add a class path, add `@RequestBody`.
5. **Admin/factories alignment:** keep `spring.kafka.bootstrap-servers` on `19092` or define `KafkaAdmin` explicitly.
6. **Partitions:** align `TopicConfig` with the lab's 3-partition `orders`.
7. **Key and future:** key by `message.getOrderId()`; observe the send result.

After each step, run the app and POST one message. If it fails, record expected vs actual before changing more.

## Proof for M2.1

- `make topics` shows `orders` with 3 partitions.
- POST a JSON body with `orderId` and `description`.
- The consumer logs both non-null values.
- `make group GROUP=sample-consumer-group` shows a committed offset and zero lag.
