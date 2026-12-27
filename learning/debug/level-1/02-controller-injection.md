# Debug 02 — The Controller With a Null Dependency

**Level:** 1  
**Related note:** `../../notes/02-spring-kafka-wiring.md`

## Symptom

POSTing to the controller throws `NullPointerException` at the line that calls `messageProducer.sendMessage(...)`.

## Broken code

```java
@Controller("/app")
public class MessageController {

    private MessageProducer messageProducer;

    @PostMapping("/send")
    public void SendMessage(CustomMessage message) {
        messageProducer.sendMessage(message);
    }
}
```

## What to inspect

1. Who creates the `MessageController` object?
2. Who is supposed to set `messageProducer`?
3. Is there a constructor, setter, or annotation that tells Spring to inject it?
4. What is the difference between field injection and constructor injection?

## Questions

- Does Spring inject every private field automatically?
- Why is a `final` field with a constructor usually preferred?
- What would you see in a debugger at the first line of `SendMessage`?
- Is the missing `@RequestBody` a separate problem? Why?

## Hint

<details>
<summary>Reveal hint</summary>

Spring only injects dependencies it knows about. A plain private field with no constructor, setter, or annotation is invisible to the container.

</details>

## Fix direction

<details>
<summary>Reveal fix direction</summary>

Use constructor injection. Make the dependency required and `final`, and let Spring pass it in when creating the controller. Avoid adding `@Autowired` to the field as the first solution; understand constructor injection first.

</details>

## Experiment

1. Put a breakpoint at the start of `SendMessage`.
2. Inspect `this.messageProducer`. Is it null?
3. Fix the injection, restart, and inspect again.
4. If the request still fails, check whether the body is bound (see Debug 04).

## Done when

- The controller is created with a non-null producer.
- POST reaches `MessageProducer.sendMessage`.
- The next failure, if any, is a different one.
