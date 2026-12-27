# Debug 01 — The Producer That Deserializes

**Level:** 1  
**Related note:** `../../notes/03-serialization-and-jackson.md`

## Symptom

The application fails when the producer is created, or the first send fails. The stack trace may mention `ClassCastException`, `SerializationException`, or a class that is not a Kafka `Serializer`.

## Broken code

```java
config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonDeserializer.class);
```

## What to inspect

1. Read the config key: does it ask for a serializer or a deserializer?
2. Read the class: which interface does it implement?
3. Which direction is the producer responsible for: Java → bytes, or bytes → Java?
4. Check the import. Is it the Jackson 3 family, the Jackson 2 family, or a Kafka class?

## Questions

- Why does this compile even though the types are wrong?
- At what point does the error appear: compile time, bean creation, first send, or first consume?
- What is the difference between `JacksonJsonSerializer` and `JacksonJsonDeserializer`?
- Why is `StringSerializer` correct for the key?

## Hint

<details>
<summary>Reveal hint</summary>

A producer **writes** bytes. A consumer **reads** bytes. The config key contains the word `SERIALIZER`; the class you gave it is a deserializer.

</details>

## Fix direction

<details>
<summary>Reveal fix direction</summary>

Use the Jackson 3 **serializer** counterpart for the value. Do not swap the key serializer; it is already correct. Check the class name carefully: serializer vs deserializer.

</details>

## Experiment

1. Start the app and POST one message.
2. Read the first exception in the log.
3. Run the dependency tree and look for Jackson 2 (`com.fasterxml.jackson`) vs Jackson 3 (`tools.jackson`).
4. After fixing it, use `make consume TOPIC=orders GROUP=orders-debug` and confirm the JSON is readable.

## Done when

- The producer bean is created without an error.
- A POST produces a record on `orders`.
- The console consumer can read the record as JSON.
