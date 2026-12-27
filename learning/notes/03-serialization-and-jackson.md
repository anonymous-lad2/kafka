# Serialization and Jackson

## The boundary

Kafka stores bytes. It does not know Java objects, JSON, Avro, or Protobuf.

```text
Java object --serializer--> byte[] --Kafka--> byte[] --deserializer--> Java object
```

The producer needs a **serializer**. The consumer needs a **deserializer**. They are different interfaces:

- `org.apache.kafka.common.serialization.Serializer<T>`
- `org.apache.kafka.common.serialization.Deserializer<T>`

A class that implements one does not implement the other.

## Key and value are independent

You configure four things:

- producer key serializer
- producer value serializer
- consumer key deserializer
- consumer value deserializer

A common setup:

| Side | Key | Value |
|---|---|---|
| Producer | `StringSerializer` | `JacksonJsonSerializer` |
| Consumer | `StringDeserializer` | `JacksonJsonDeserializer` |

If the key is a string but the value is JSON, do not use the same serializer for both.

## Jackson 2 vs Jackson 3

Boot 4 uses Jackson 3 (`tools.jackson.*`). Spring Kafka 4 still ships the older Jackson 2 classes for compatibility, but they are deprecated for removal.

| Purpose | Jackson 2 (old) | Jackson 3 (Boot 4) |
|---|---|---|
| JSON serializer | `JsonSerializer` | `JacksonJsonSerializer` |
| JSON deserializer | `JsonDeserializer` | `JacksonJsonDeserializer` |
| Mapper type | `com.fasterxml.jackson.databind.ObjectMapper` | `tools.jackson.databind.json.JsonMapper` |

The names are similar. The packages are not. Always check the import.

Why the old classes still compile:

- Spring Kafka still contains them.
- Jackson 2 is an **optional** dependency of Spring Kafka.
- Your runtime may not actually have Jackson 2, so the class can compile and then fail when it loads or runs.

That is why "it compiles" is not proof that the serializer is correct.

## Current producer bug

The current producer config has:

```java
config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonDeserializer.class);
```

The config key asks for a **serializer**. The class is a **deserializer**. The config map is untyped (`Map<String, Object>`), so the compiler cannot catch it. Kafka will instantiate the class and cast it to `Serializer`, then fail.

The key serializer in the same file is correct: `org.apache.kafka.common.serialization.StringSerializer`. Compare the two imports.

## Current consumer

The consumer uses `JacksonJsonDeserializer<CustomMessage>`, which is the Jackson 3 deserializer. That is the right family.

`addTrustedPackages("*")` is acceptable in a lab. In a real service, trust only your model packages.

## Type headers and trusted packages

Spring's JSON serializer can add type information to record headers, usually under `__TypeId__`. The deserializer uses that header to choose a class.

Two ways to deserialize:

1. **Type headers enabled** — producer sends the class name; consumer trusts the package.
2. **Explicit target type** — consumer constructs `JacksonJsonDeserializer<>(CustomMessage.class)` and can ignore type headers.

Mixing services in different languages is easier with an explicit contract (JSON Schema, Avro, Protobuf) than with Java class names in headers.

## POJO requirements

For Jackson to deserialize into a class, it needs a way to create and populate it:

- a no-arg constructor plus setters, or
- a creator constructor annotated for Jackson, or
- a record (Jackson 3 supports records).

Getters alone are enough for serialization but not for deserialization.

`CustomMessage` now has a no-arg constructor and setters, so it can work. `OrderEvent` is a record and would also work, but it has different fields. Pick one model; do not keep two competing event types.

## Records vs mutable POJOs

Records are a good fit for events:

- immutable;
- concise;
- Jackson 3 supports them;
- no accidental mutation after deserialization.

Use a mutable POJO only when a framework or a legacy contract requires it.

## Common serialization failures

| Symptom | Likely cause |
|---|---|
| `ClassCastException` when creating producer | Serializer config points at a deserializer (or vice versa) |
| `NoClassDefFoundError: com/fasterxml/...` | Jackson 2 class on a Jackson 3-only runtime |
| `SerializationException` | Producer value cannot be serialized |
| `RecordDeserializationException` | Consumer cannot deserialize the bytes |
| Fields are null | Missing setters/creator, or wrong target type |
| `class is not in the trusted packages` | Type headers enabled, package not trusted |
| Consumer gets a different class than expected | Type header/class-name mismatch |

## Diagnostics

1. Read the config key: serializer or deserializer?
2. Read the class: which interface does it implement?
3. Check the import: `org.apache.kafka...`, `org.springframework.kafka...`, `tools.jackson...`, or `com.fasterxml.jackson...`.
4. Check the runtime dependency tree for Jackson 2 vs Jackson 3.
5. Consume the raw bytes with the console consumer to see what was actually written.

The console consumer is a useful lie detector. If the bytes are not valid JSON, no Jackson class can fix that.
