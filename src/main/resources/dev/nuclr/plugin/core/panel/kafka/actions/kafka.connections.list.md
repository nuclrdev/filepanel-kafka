# kafka.connections.list - List saved Kafka connections

Lists the Kafka connections the user saved in the Kafka panel. Start here: every
other Kafka tool takes one of these as its `connection`.

- Use the `id` or the `name` as `connection`. The id is always unambiguous.
- No password, key or token is ever returned, and none is needed: Commander
  connects with the saved connection on your behalf.
- `schemaRegistry: true` means Avro and JSON Schema messages come back decoded.
- `isolation` is `read_committed` unless the user chose to see messages of open
  and aborted transactions too.
- If the list is empty, ask the user to add a connection in the Kafka panel (`F7`).

Example: `{}`
