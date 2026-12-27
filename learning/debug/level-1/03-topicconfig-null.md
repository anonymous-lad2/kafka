# Debug 03 — The Topic Config That Is Null

**Level:** 1  
**Related note:** `../../notes/02-spring-kafka-wiring.md`

## Symptom

The producer throws `NullPointerException` before sending, at the call to `topicConfig.ordersTopic().name()`.

## Broken code

```java
@Service
public class MessageProducer {

    private final KafkaTemplate<String, CustomMessage> template;
    private TopicConfig topicConfig;

    public MessageProducer(KafkaTemplate<String, CustomMessage> template) {
        this.template = template;
    }

    public void sendMessage(CustomMessage message) {
        template.send(topicConfig.ordersTopic().name(), "orderId", message);
    }
}
```

## What to inspect

1. Who injects `topicConfig`?
2. Is `TopicConfig` a runtime service or a configuration class?
3. What is a `NewTopic` bean actually for?
4. Who consumes `NewTopic` beans?
5. Where should the topic name live?

## Questions

- Why is `topicConfig` null even though `TopicConfig` is a Spring bean?
- Is calling a `@Bean` method directly from a service a normal way to read configuration?
- Does `NewTopic` register the topic name anywhere at runtime?
- What happens if the topic name appears in two places and one changes?

## Hint

<details>
<summary>Reveal hint</summary>

`@Configuration` classes define beans. They are not a registry you query at runtime. `NewTopic` is a description consumed by `KafkaAdmin`; it is not a topic lookup service.

</details>

## Fix direction

<details>
<summary>Reveal fix direction</summary>

Use a single source of truth for the topic name: a constant or an external property. Remove the `TopicConfig` field from the producer. Let `KafkaAdmin` handle topic creation separately.

Also check that the `NewTopic` partition count matches the topic that already exists. `TopicConfig` says 1; the lab script created 3.

</details>

## Experiment

1. Run `make topics` and `make describe TOPIC=orders`.
2. Check the `KafkaAdmin` logs at startup. Which bootstrap server did it use?
3. Set a breakpoint in `sendMessage` and inspect `topicConfig`.
4. After removing the field, confirm the send uses a stable topic name.

## Done when

- The producer no longer depends on a `TopicConfig` instance.
- The topic name is defined in one place.
- `KafkaAdmin` and the producer/consumer agree on the broker and topic.
