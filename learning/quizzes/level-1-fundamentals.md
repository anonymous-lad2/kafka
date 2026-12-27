# Quiz Level 1 — Kafka Fundamentals

Answer in your own words. Aim for 2–5 sentences per question. Then check `answers/level-1-fundamentals.md`.

1. What is a partition, and why is it the unit of parallelism in Kafka?

2. What is an offset? Is it global across a topic?

3. What does a consumer group guarantee about a partition?

4. Two consumers in the same group subscribe to a topic with 3 partitions. How are partitions assigned? What changes if there are 5 consumers?

5. What is the difference between `auto-offset-reset=earliest` and `latest`? When does that setting actually apply?

6. What does the producer key control? What happens when the key is `null`?

7. Why is ordering guaranteed only within a partition, not across the whole topic?

8. What is the difference between a broker and a controller in KRaft? Why did Kafka 4 remove ZooKeeper?

9. What is retention? What happens to a record after its retention period expires?

10. What does replication factor 1 mean? Why is it acceptable in this lab but not in production?

## Bonus

11. What is consumer lag?

12. What is a rebalance, and what can trigger it?

## Scoring guide

- 8–10 correct: ready for Level 2.
- 5–7 correct: reread `notes/01-kafka-mental-model.md` and retry.
- 0–4 correct: slow down; the next milestone will be confusing until these ideas are solid.
