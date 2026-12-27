# kafka.group.lag - Show a Kafka consumer group's lag

Shows how far a consumer group is behind, per topic and partition.

- `offsets` lists each partition the group has committed on or is assigned:
  `committed` (where the group is), `endOffset` (where the partition ends) and
  `lag` (the difference).
- `committed: null` with `lag: null` means the group has not committed on that
  partition yet. That is not a lag of zero: the group may not have read it at all.
- `totalLag` sums the lags that are known.
- `members` lists the running consumers and what each is assigned. No members
  with a growing lag means the consumer is down.
- `topic` limits the answer to one topic.
- Lag counts offsets, so on a compacted or transactional topic it can be higher
  than the number of messages left to read.

Example: `{ "connection": "prod", "group": "billing-service", "topic": "orders" }`
