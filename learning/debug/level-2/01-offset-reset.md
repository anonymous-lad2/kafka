# Debug 05 — The Replay That Never Happens

**Level:** 2  
**Related note:** `../../notes/01-kafka-mental-model.md`

## Symptom

The consumer group has already read 5 records. You restart the app and expect `earliest` to replay them. It does not. The listener sees only new records, or nothing.

## Configuration

```yaml
auto-offset-reset: earliest
```

## What to inspect

1. Is this a new group or an existing group?
2. Does the group have committed offsets for the partitions?
3. What is the difference between the committed offset and the log-end offset (LEO)?
4. What does the `make group` command show?

## Questions

- When is `auto-offset-reset` actually consulted?
- What wins if a committed offset exists?
- How would you replay without deleting the topic?
- What is the difference between `earliest` and `seekToBeginning`?

## Hint

<details>
<summary>Reveal hint</summary>

`earliest` is a fallback for a group with **no committed offset**. It is not a rewind button. A restart of the same group resumes from its committed offset.

</details>

## Fix direction

<details>
<summary>Reveal fix direction</summary>

To replay, use one of these:

- a brand-new group id, which has no committed offsets;
- an explicit offset reset for the existing group, while its consumers are stopped.

The first is safer for learning. The second is an operational action, not an application setting.

</details>

## Experiment

1. Run `make group GROUP=sample-consumer-group` and compare `CURRENT-OFFSET` with `LOG-END-OFFSET`.
2. Start a consumer with a new group, for example `orders-replay-1`, and watch it read from the beginning.
3. Stop it, restart it, and confirm it resumes rather than replaying.
4. If you want to reset the original group, stop its consumers first, then use `kafka-consumer-groups.sh --reset-offsets`.

## Done when

- You can explain why `earliest` did not replay.
- You can demonstrate replay with a new group.
- You can read committed offset, LEO, and lag from the CLI.
