# Progress

## Milestones

- [ ] **M0 — Broker + CLI:** `make up`, `make init`, `make smoke` pass; can explain partition/offset/group.
- [ ] **M1 — Boot connects:** app starts; `/actuator/health` is UP; no connection errors.
- [ ] **M2.1 — Green slice:** POST/runner → producer → `orders` → consumer; typed fields are non-null.
- [ ] **M2.2 — Keys + partitions:** keyed by `orderId`; 3 partitions; two consumers split work.
- [ ] **M2.3 — Errors + DLT:** poison record is retried, then lands in `orders.DLT`.
- [ ] **M2.4 — Tests:** one listener unit test + one Testcontainers integration test.
- [ ] **M3 — Raw Kafka client:** raw `KafkaProducer`/`KafkaConsumer`; poll, commit, seek, assign.
- [ ] **M4 — Guarantees + capstone:** idempotent consumer, transactions, lag, broker restart.

## Quizzes

- [ ] Level 1 — Kafka fundamentals
- [ ] Level 2 — Spring wiring and current code
- [ ] Level 1 answers reviewed
- [ ] Level 2 answers reviewed

## Debug drills

### Level 1

- [ ] `01-producer-serializer.md`
- [ ] `02-controller-injection.md`
- [ ] `03-topicconfig-null.md`
- [ ] `04-request-body.md`

### Level 2

- [ ] `01-offset-reset.md`
- [ ] `02-key-partitions.md`

### Level 3

- [ ] Unlocked after M2.2

## Experiment log

Use this table for every change. The "expected" column is the most important one.

| Date | Change | Expected | Actual | Next hypothesis |
|---|---|---|---|---|
| | | | | |
| | | | | |
| | | | | |

## Questions I still have

- 
- 
- 
