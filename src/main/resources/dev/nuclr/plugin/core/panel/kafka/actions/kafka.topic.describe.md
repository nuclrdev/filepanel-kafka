# kafka.topic.describe - Describe a Kafka topic

Describes one topic: its partitions, its configuration and its schema.

- `partitions` gives leader, replicas, in-sync replicas (`isr`) and the first and
  last offsets of each. A partition with fewer in-sync replicas than replicas is
  under-replicated; one with `leader: null` is offline.
- `configs` holds every topic setting; `setOnTopic` names the ones set on the topic
  itself rather than inherited. Look at `cleanup.policy` (`compact` means the
  topic keeps the latest message per key) and `retention.ms`.
- `schema` holds the latest schemas under the subjects `<topic>-value` and
  `<topic>-key`, when the connection has a schema registry. A topic using another
  subject naming strategy has none here; its messages are still decoded.
- Each part fails on its own. If the user may not read the configuration or the
  registry is down, `configs` or `schema` is null and `configsNote` or
  `schemaNote` says why; the partitions still come back.
- A topic that does not exist is an error, and nothing is created by asking.

Example: `{ "connection": "prod", "topic": "orders" }`
