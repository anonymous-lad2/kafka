# Kafka Learning Lab

This folder is the persistent study log for the Kafka lab. It lives outside `src/`, so Maven ignores it.

## How to use

1. Read the note for the current milestone.
2. Attempt the quiz **without** opening `quizzes/answers/`.
3. Try the debug drill before opening the hint or fix direction.
4. Record your hypothesis and experiment result in `progress.md`.
5. Then ask for a review.

Rules:

- One change at a time.
- After every change, run the proof command.
- When something fails, write **expected vs actual** before changing code.
- No copy-paste unless you can explain every line.
- A working answer is less valuable than knowing why the broken one failed.

## Current focus

**M2.1 — make the producer → broker → consumer slice work with typed JSON.**

Known blockers in the current code:

- producer value serializer is a deserializer;
- controller field is not injected;
- producer depends on a `TopicConfig` field that is never injected;
- POST body is not bound with `@RequestBody`;
- `KafkaAdmin` and the custom factories may point at different brokers;
- the send key is the literal string `"orderId"`, and the send future is ignored.

Each blocker has a drill in `debug/level-1/`.

## Map

| Folder | Purpose |
|---|---|
| `notes/` | Concept notes, current-code map, roadmap, future topics |
| `quizzes/level-*.md` | Questions only |
| `quizzes/answers/` | Explanations, kept separate |
| `debug/level-*/` | Broken snippets, symptoms, hints, fix directions |
| `progress.md` | Checkboxes and experiment log |

## Suggested order

1. `notes/01-kafka-mental-model.md`
2. `notes/02-spring-kafka-wiring.md`
3. `debug/level-1/01-producer-serializer.md`
4. `debug/level-1/02-controller-injection.md`
5. `debug/level-1/03-topicconfig-null.md`
6. `debug/level-1/04-request-body.md`
7. `quizzes/level-1-fundamentals.md`
8. `quizzes/level-2-spring-wiring.md`

Do not start Level 3 (retries/DLT) until the basic slice is green.
