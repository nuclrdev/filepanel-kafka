# kafka.topics.list - List Kafka topics

Lists the topics of a connection with their partition counts.

- `nameLike` narrows by name with `*` wildcards, ignoring case: `order*`, `*.dlq`.
- Internal topics (`__consumer_offsets`, `_schemas`...) are left out unless
  `includeInternal` is true.
- Message counts are not included by default: they cost two lookups for every
  partition. `withCounts: true` adds `offsetSpan` per topic, and is refused above
  200 topics, so narrow the list first. For one topic, use `kafka.count`.
- `offsetSpan` is an upper bound, not an exact count; see `kafka.count`.
- `truncated: true` means more topics matched than `limit`.

Example: `{ "connection": "prod", "nameLike": "order*", "withCounts": true }`
