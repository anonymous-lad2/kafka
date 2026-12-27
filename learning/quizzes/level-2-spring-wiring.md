# Quiz Level 2 — Spring Wiring and Your Current Code

Answer before opening `answers/level-2-spring-wiring.md`. Some questions refer to your current classes.

1. When you declare your own `ProducerFactory` and `KafkaTemplate` beans, which Boot auto-configurations back off? What happens to `spring.kafka.producer.*` in `application.yml`?

2. What is the difference between a `ProducerFactory` and a `KafkaTemplate`? Which one is safe to share across threads?

3. What does `ConcurrentKafkaListenerContainerFactory` need before it can create listener containers? What does `setConcurrency` actually control?

4. What is `KafkaAdmin` responsible for? In your current code, which bootstrap server does it use, and why is that a problem?

5. `KafkaProducerConfig` sets `VALUE_SERIALIZER_CLASS_CONFIG` to `JacksonJsonDeserializer.class`. Why does this compile, and what will happen at runtime? Which class family should it be?

6. In `MessageController`, why does `private MessageProducer messageProducer;` stay null? What are the injection options, and which is preferred?

7. Why does `@Controller("/app")` not create a `/app/send` URL? What annotation would set a class-level path?

8. Why does a `@PostMapping` method with a `CustomMessage` parameter need `@RequestBody` to read JSON? What happens without it?

9. `template.send("orders", "orderId", message)` uses the literal string `"orderId"` as the key. Why is that a problem? What key would you use?

10. Why is ignoring the `CompletableFuture` returned by `send()` dangerous? How would you observe success or failure?

## Bonus

11. `TopicConfig` declares `orders` with 1 partition. The lab script created it with 3. What does `NewTopic` do when the topic already exists with a different partition count?

12. You have 3 partitions and set listener concurrency to 4. How many consumer threads will actively consume? Why?
