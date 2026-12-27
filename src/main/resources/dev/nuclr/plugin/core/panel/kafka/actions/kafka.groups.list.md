# kafka.groups.list - List Kafka consumer groups

Lists the consumer groups of a connection with their state.

- `nameLike` narrows by group id with `*` wildcards, ignoring case.
- `state` is such as `Stable` (running), `Empty` (no members, offsets kept) or
  `Dead`. An `Empty` group with lag is a consumer that is not running.
- Use `kafka.group.lag` for what a group has read and how far behind it is.
- The Kafka tools themselves never appear here: they join no group.

Example: `{ "connection": "prod", "nameLike": "billing*" }`
