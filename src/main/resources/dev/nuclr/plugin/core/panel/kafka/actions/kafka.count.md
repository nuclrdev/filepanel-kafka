# kafka.count - Count Kafka messages

Estimates how many messages a topic holds. It reads offsets only, so it is instant
on a topic of any size.

- The answer is `offsetSpan`: the last offset minus the first, summed over
  partitions. It is an **upper bound**, never an exact count, and
  `approximate` is always true:
  - a compacted topic has gaps where older messages per key were removed;
  - transaction markers and aborted records take offsets;
  - the first and last offsets are read in two calls, not one snapshot.
- On an ordinary topic without transactions the span is the count, or very close.
- `partition` limits it to one partition.
- `fromTime` and `toTime` (ISO-8601 such as `2026-12-27T09:00:00Z`, or epoch
  milliseconds) count a time range. That is an estimate on any topic: each side
  is the first message at or after the time, and messages with out-of-order
  timestamps fall on the wrong side.
- There is no count by filter. To count matches, use `kafka.peek` with
  `keyEquals` or `contains` and read `returned` together with `complete`.

Example: `{ "connection": "prod", "topic": "orders", "fromTime": "2026-12-27T00:00:00Z" }`
