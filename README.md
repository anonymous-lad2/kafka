# Kafka Lab

A learning lab for Apache Kafka 4.x with Java 25 and Spring Boot 4.2.x.

## Stack

| Component | Version | Host port |
|---|---|---|
| Apache Kafka (KRaft, single node) | 4.4.0 | `19092` |
| Kafbat UI | 1.5.1 | `18090` |
| Spring Boot app | 4.2.0 | `8081` |

These ports avoid the existing `storyboard` Kafka stack, which already uses `9092` and `8080`.

### Maven note

The Maven wrapper is pinned to **3.9.16**. IntelliJ IDEA 2026.3's Maven importer fails with:

```text
NoClassDefFoundError: org/apache/maven/project/ProjectUtils
```

when it uses Maven 3.10.3. Use `./mvnw`, and set IntelliJ's Maven home to the wrapper or the bundled Maven 3.9.16.

### Two listeners, one broker

The broker advertises different addresses depending on where the client runs:

| Client | Bootstrap address | Listener |
|---|---|---|
| Your Spring app on the host | `localhost:19092` | `EXTERNAL` |
| Kafka UI container | `kafka:29092` | `INTERNAL` |
| `scripts/kafka.sh` (runs inside the broker container) | `kafka:29092` | `INTERNAL` |

If a client can connect but then hangs, the advertised listener is usually the problem: the initial connection worked, but the metadata returned an address that client cannot reach.

## Quick start

```bash
make up        # start Kafka + UI, wait for broker health
make init      # create orders (3 partitions) and orders.DLT (3 partitions)
make smoke     # create a temporary topic, produce, consume, assert, clean up
```

Open the UI at <http://localhost:18090>.

## CLI examples

```bash
make topics
make describe TOPIC=orders
make produce TOPIC=orders          # type key:value, one per line, Ctrl-D to finish
make consume TOPIC=orders GROUP=orders-lab
make groups
make group GROUP=orders-lab
make offsets TOPIC=orders
```

The same commands without Make:

```bash
./scripts/kafka.sh topics
./scripts/kafka.sh describe orders
./scripts/kafka.sh consume orders orders-lab
```

## Layout

```text
.
├── compose.yaml
├── Makefile
├── scripts/
│   ├── kafka.sh          # CLI wrapper for the broker container
│   ├── init-topics.sh    # creates orders and orders.DLT
│   ├── smoke.sh          # end-to-end broker smoke test
│   ├── reset.sh          # down -v, up, init
│   └── actuator.sh       # curl the Spring app's actuator
├── src/
│   ├── main/java/io/happysat/kafkalab/
│   ├── main/resources/application.yml
│   └── test/java/io/happysat/kafkalab/
├── learning/              # notes, quizzes, debug drills
└── pom.xml
```

## Learning materials

Start at [`learning/README.md`](learning/README.md). It contains:

- concept notes;
- Level 1 and Level 2 quizzes with separate answer keys;
- debug drills tied to the current code;
- a progress tracker and future-topic roadmap.

## Status

The infrastructure and Maven build are ready. The app now has a manual producer/consumer slice, but it is not green yet.

Current focus: **M2.1** — see [`learning/notes/04-your-current-code.md`](learning/notes/04-your-current-code.md) for the blockers and the recommended fix order.
