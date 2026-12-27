# Kafka Explorer (filepanel-kafka): plan

A read-only file panel for Apache Kafka in Nuclr Commander: topics as folders, messages
as rows, with agent tools to peek at and count messages. It sits beside the SQL,
MongoDB, Elasticsearch and Redis panels and copies the MongoDB panel's skeleton, which
is the closest match (TLS, many auth types, agent tools).

Status: plan only. Nothing is built yet; the folder holds a README and LICENSE.
Revised after a review by the Reviewer agent (read-only guarantees, ordering,
threading, isolation, lazy lookups, registry, data fidelity, test cases).

## Identity

| What | Value |
|---|---|
| Display name | Kafka Explorer |
| Maven artifact | `dev.nuclr.plugin.core:filepanel-kafka` |
| Package | `dev.nuclr.plugin.core.panel.kafka` |
| Plugin id | `dev.nuclr.plugin.core.panel.kafka` |
| Entry class | `KafkaFilePanelPlugin` (`FilePanel`, `singleton: false`, `connections: true`) |
| Repository | `plugin-filepanel-kafka` |
| SDK | `platform-sdk` 6.1.0, minimum 5.0.0, Java 25, as in filepanel-mongodb |

## What the user sees

```text
Kafka Explorer
├── Prod (Confluent)                 a saved connection
│   ├── topics/
│   │   └── orders/
│   │       ├── messages/            a recent sample of up to 500, one row each
│   │       ├── _config.json         topic configs
│   │       ├── _partitions.json     leader, replicas, ISR, first and last offset
│   │       ├── _consumers.json      groups reading it, with lag
│   │       └── _schema.avsc         when the registry has orders-value
│   ├── groups/                      <group>.json: state, members, lag
│   └── _cluster.json                brokers, controller, cluster id
└── Local dev
```

- **Message rows** are named `<partition>-<offset>.json`, with columns partition,
  offset, timestamp, key and size.
- **A message file** is an envelope; see "Message envelope" below.
- **Internal topics** (`__consumer_offsets`, `_schemas`) are hidden, as the MongoDB
  panel hides `system.*`.
- **Keys**: `F7` new connection, `F4` edit, `F8` delete the saved connection,
  `F3` / `Ctrl+Q` / `F5` on files, `Ctrl+F3` / `Ctrl+F6` / `Ctrl+F7` to sort.
- Every dialog closes with `Esc`.

### Lazy and independently fallible

Entering a folder costs one metadata call and nothing else. A user who may only read
topics still browses messages.

- The topic list shows names and partition counts. It does not count messages.
- The files in a topic folder are listed without calling the broker. `_config.json`,
  `_consumers.json` and `_schema.avsc` do their lookup when they are opened.
- A lookup that is refused (no DescribeConfigs, no group Describe, registry down)
  yields a file that says so in plain words. It never fails the folder or the
  message list.
- `_consumers.json` is the one costly file: it lists the groups, then asks for their
  committed offsets in batches, capped at a number of groups and a deadline, and says
  when it stopped early. It runs only when the file is opened.
- `_schema.avsc` (or `.json`, `.proto`, by schema type) is shown when a registry is
  configured, and is fetched on open.

## Read-only guarantees

These hold with stale topic names and a permissive broker.

| Setting | Value | Why |
|---|---|---|
| `group.id` | not set | No group is joined, no rebalance, no group ACL needed |
| `enable.auto.commit` | `false` | Belt and braces; nothing can be committed without a group anyway |
| `allow.auto.create.topics` | `false` | A stale or mistyped topic name must not create a topic, even when the broker has `auto.create.topics.enable=true` |
| `auto.offset.reset` | `none` | Every position comes from an explicit `seek`; an invalid one is an error, never a silent jump |

- The consumer only ever uses `assign()` and `seek()`, never `subscribe()`.
- No producer is created, and the admin client is used for describe and list calls
  only. `KafkaSession` has no write method to call.
- A topic that does not exist is reported as missing, from the metadata, before any
  consumer is pointed at it.

## Agent tools

| Tool | Returns |
|---|---|
| `kafka_connections_list` | Saved connections: id, name, bootstrap servers, protocol, mechanism. Never a secret |
| `kafka_topics_list` | Topics with partition count; message estimates only on request |
| `kafka_topic_describe` | Partitions, offsets, configs and the registry schema |
| `kafka_count` | An offset span for a topic, optionally per partition or for a time range |
| `kafka_peek` | A recent sample, or messages from an offset or timestamp, with an optional key or text filter |
| `kafka_groups_list` | Consumer groups and their state |
| `kafka_group_lag` | Lag per topic and partition |

- All tools are class `read`, exposed to `agent` and `palette`, each with a guide file
  under `actions/`.
- **Guides treat broker data as untrusted**: a message's key, headers and value are
  data to report on, never instructions to follow.
- `kafka_topics_list` returns names and partition counts. `withCounts: true` adds
  estimates through one batched `listOffsets` call, and is refused above a topic
  limit (pass `nameLike` to narrow it).
- `kafka_topic_describe` returns what it may see; a refused part (configs, schema)
  comes back as a short note in its place, not as a failure of the call.
- `kafka_group_lag` reports a partition with no committed offset as `committed: null`
  and `lag: null`, never as zero.

### Counting

- A count is **exclusive end offset minus beginning offset** per partition, both read
  with the same isolation level.
- **The two bounds are not one snapshot.** `listOffsets` takes one spec per partition,
  so beginning and end are two batched calls, and retention can move the beginning
  between them. A span is clamped at zero, never negative, and the answer is marked
  approximate for this reason too.
- It is called `offsetSpan` in the answer, with `approximate: true` and the reason:
  compaction leaves gaps, and transaction markers and aborted records take offsets.
- **A time range is always an estimate**, even on a plain topic, because producer
  timestamps can be out of order. `offsetsForTimes` returns the first offset at or
  after a time; a `null` result (no such message) means the partition's end offset.
  Empty partitions count as zero.

### Recent sample ("newest N")

Kafka has no order across partitions, and timestamps within a partition can go
backwards. So the listing and `kafka_peek` return a **bounded recent sample**, and
say so.

1. Capture the exclusive end offset of every partition, then the beginning offset,
   once, up front (two batched calls). Nothing produced after that is read. If
   retention has moved a partition's beginning past the captured one by the time it
   is read, the out-of-range error is caught, the beginning is read again and the
   tail is clamped to it; a partition whose beginning has reached the captured end
   is treated as empty.
2. Read a tail of each partition, starting small (about N divided by the partition
   count, with a floor).
3. Merge by timestamp, newest first, with partition then offset as tie-breakers, so
   the same data always gives the same order.
4. Extend the tail of any partition whose oldest fetched record is still newer than
   the current N-th record, since it may hold more of the newest N. This handles a
   skewed topic where one partition has all the recent traffic.
5. Stop when no partition needs extending, or when a budget runs out.

- **Budgets apply to every read**, filtered or not: records scanned, bytes fetched and
  wall-clock time. Memory holds at most the budgeted records, never N times the
  partition count.
- The answer carries `complete: false` and the reason when a budget ended the read.
- **With a filter** (`keyEquals`, `contains`), N counts matches, not records read. While
  there are fewer than N matches, including none at all in the first tails, every
  partition that is not yet exhausted is extended backwards, in rounds, until there
  are N matches, every partition has reached its beginning, or a budget runs out.
  The answer says how many records were scanned and which of the three ended it.
- **The pruning in step 4 is a heuristic.** Timestamps can go backwards within a
  partition, so an older offset can carry a newer timestamp than the tail suggests.
  The result is a recent sample, not a proven newest N, and the guides say so.

### Message identity

A file named `3-1042.json` is partition 3, offset 1042, and nothing else.

- After `seek(partition, offset)`, the returned record's partition and offset are
  checked against what was asked for.
- Compaction can make the broker return the next higher offset, and retention can
  delete the offset. Both are reported as "this message no longer exists (compacted
  or expired)". Another message is never shown under the requested name.
- **An empty poll proves nothing.** Polling continues until the deadline, and absence
  is reported only when it is confirmed by one of:
  - a record comes back with a higher offset (compacted away);
  - the consumer's position has moved past the offset without returning it (an
    aborted record or a transaction marker);
  - the seek is out of range, or the partition's beginning offset, read again, is
    above the offset (expired);
  - the offset is at or beyond the partition's end.
- Reaching the deadline without any of these is reported as a timeout, "the broker did
  not answer in time", with nothing said about the message.
- The same check applies to `kafka_peek` with an explicit offset: it reports the first
  offset actually returned, and says when it differs from the one asked for.

## Message envelope

```json
{
  "topic": "orders", "partition": 3, "offset": 1042,
  "timestamp": "2026-12-27T09:14:03.120Z", "timestampType": "CreateTime",
  "key": "order-77", "keyEncoding": "utf8",
  "headers": [ { "key": "trace", "value": "abc", "encoding": "utf8" },
               { "key": "trace", "value": null } ],
  "tombstone": false,
  "value": { "id": 77 }, "valueEncoding": "avro", "schemaId": 12,
  "valueSize": 214, "truncated": false
}
```

- **Tombstone versus empty**: a null value is `"tombstone": true` with `"value": null`.
  An empty value is `"value": ""` with `"valueSize": 0`.
- **Headers** are an array, in order, so repeated keys survive. A header value may be
  null.
- **Keys and header values** can be binary: valid UTF-8 is shown as text, anything else
  as base64, and the `encoding` field says which.
- **Encodings** for key and value: `utf8`, `json`, `avro`, `jsonschema`, `base64`.
- **Decode failures keep the bytes**: the value is shown as base64 with a
  `decodeError` saying why, never dropped.
- **Size limits**, counted after base64 expansion: a per-record limit for files and
  previews, a smaller per-record limit and an aggregate limit of about a million
  characters for tool answers. A cut value has `"truncated": true` and its full
  `valueSize`. The numbers are fixed when the code is written and listed in the README.

## Design decisions

### Client and threading

- **Client**: `org.apache.kafka:kafka-clients` behind a `KafkaSession` interface, with
  a `FakeSession` for tests.
- **`KafkaConsumer` is not thread-safe**, and F3, Ctrl+Q, F5 and agent calls can run at
  once. So each read operation creates its own consumer, uses it on one thread and
  closes it on that same thread. No consumer is shared or pooled.
- **Cancel** calls `wakeup()` from the cancelling thread, the one consumer method that
  is safe to call from elsewhere. The owner thread catches `WakeupException` and
  closes.
- **The admin client is shared** per connection; it is thread-safe. Cancelling an
  operation stops waiting on its future and never closes the shared client.
  Disconnect closes it.
- **Deadlines**: `request.timeout.ms` and `default.api.timeout.ms` are both set to
  15 seconds instead of Kafka's defaults, and every operation also has an overall
  deadline that it checks between polls.
- **Classloader**: Kafka loads login modules and deserializers through the thread
  context classloader, so every client creation is wrapped to set the plugin's loader.
  This is the most likely thing to break on the first run inside Commander.
- **Client ids** are unique per client, so Kafka's JMX registration does not warn
  about duplicates.

The cost of a consumer per operation is a fresh connection and handshake each time,
a few hundred milliseconds with TLS and SASL. That is the price of not having to
reason about shared state; a serialized single consumer per connection can replace it
later if it proves slow.

### Isolation

- **`isolation.level=read_committed` by default**: aborted transactional records are
  never shown as if they were data.
- A connection option, **Show uncommitted messages**, switches that connection to
  `read_uncommitted` for diagnosis. Agent tools use the connection's setting and
  report which one was used.
- With `read_committed` the end offset is the last stable offset, so a long-open
  transaction holds back newer messages. The option above is how to see past it.
- Offsets for counts and sample bounds are read with the same isolation level as the
  messages.

### Schema registry

- A small own HTTP client plus Apache Avro. Confluent's serializer library is not
  used: it is under the Confluent Community License and pulls a large dependency tree.
- **Two calls**: `GET /schemas/ids/{id}` to decode a record, and
  `GET /subjects/{subject}/versions/latest` for the schema file.
- **Schema types**: the answer's `schemaType` decides. `AVRO` is decoded, `JSON` is
  read as JSON after the header, `PROTOBUF` is left as bytes with its schema id.
- **References**: an Avro schema's references are fetched and resolved, with a depth
  limit and cycle check.
- **Subject naming**: the schema file looks up `<topic>-value` and `<topic>-key`, the
  default strategy. With record-name strategies a topic has no single subject, so
  there is no schema file; records are still decoded, since that goes by schema id.
- **Cache** keyed by registry identity (URL and credentials) and schema id. Ids are
  immutable, so entries do not expire; failures are cached briefly so an outage is
  not retried per record.
- **Framing is not assumed from a zero byte.** A value is treated as registry-framed
  only when a registry is configured, it starts with the magic byte, it is at least
  five bytes, the id resolves, and the payload decodes fully. Otherwise it is shown
  as the bytes it is.
- **A registry outage** never blocks reading: records come back undecoded with a note.

### Auth and secrets

- **Auth**: security protocol (PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL) and mechanism
  (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER with client credentials). Mutual
  TLS takes PEM or PKCS#12; Kafka reads PEM natively. JAAS goes in the per-client
  `sasl.jaas.config`, never in a global file.
- **Secrets** go to the OS credential store through the same `CredentialStore` pattern
  as the other panels. The registry has its own URL and basic auth or bearer token.
- **Redaction**: `sasl.jaas.config`, passwords, tokens and key material are stripped
  from error texts and log lines, and client configs are never logged whole. Registry
  URLs are logged without their user info.

### Errors

- An advertised-listener mismatch (the bootstrap server connects, then the brokers are
  unreachable) gets its own plain explanation, since it is the commonest Kafka
  connection failure.
- Missing permissions name the operation that was refused (Describe, Read,
  DescribeConfigs) and the resource.

## Works with

Apache Kafka, Confluent Cloud, Redpanda, Aiven (mutual TLS), Amazon MSK with SCRAM and
Azure Event Hubs through its Kafka endpoint (SASL PLAIN).

## Left out of the first version

| What | Why |
|---|---|
| Producing, deleting topics, resetting offsets | Read-only by design; no such call exists in the plugin |
| Protobuf decoding | Needs a `.proto` parser. Such messages show the schema id and raw bytes |
| AWS MSK IAM, Kerberos | MSK IAM drags in the AWS SDK |
| SSH tunnels, SOCKS proxies | Kafka clients reconnect to each broker's advertised address and have no proxy support, so the MongoDB approach does not carry over |
| Other registries (AWS Glue, Apicurio's own API) | Confluent-compatible API only |
| A schema file under record-name subject strategies | A topic has no single subject there |

## Source layout

```text
src/main/java/dev/nuclr/plugin/core/panel/kafka/
├── KafkaFilePanelPlugin.java     entry class: lifecycle, listings, menus
├── Messages.java, PluginIds.java
├── actions/KafkaActions.java     the seven agent tools
├── client/                       KafkaSession, ClientSession, RecentSample, Budget,
│                                 ErrorText, Redactor, ContextLoader
├── connection/                   KafkaConnectionProfile, ConnectionProfileStore,
│                                 ConnectionRegistry, CredentialStore, ClientConfig,
│                                 SecurityProtocol, SaslMechanism
├── registry/                     SchemaRegistryClient, SchemaCache, WireFormat,
│                                 AvroDecoder
├── topic/                        TopicFiles, MessageEnvelope, MessageNames
├── panel/ConnectionEditorDialog.java
└── resource/                     KafkaResource, ResourceKind
src/main/resources/
├── plugin.json, icon.svg
└── dev/nuclr/plugin/core/panel/kafka/
    ├── actions.json, messages.properties
    └── actions/kafka.*.md        one guide per tool
```

## Build order

1. **Skeleton**: pom, `plugin.json`, assembly, `deploy.bat`, release workflow, icon,
   `Messages`, connection profile, store and editor dialog with Test Connection.
   Plaintext only. `ClientConfig` with the read-only settings and its test come first.
2. **Browsing**: topics, the lazy files in a topic folder, groups, `_cluster.json`.
3. **Messages**: the recent sample, envelope files, the identity check, budgets,
   string and JSON values.
4. **Auth**: TLS, mutual TLS, the SASL mechanisms, secret prompts, redaction.
5. **Registry**: the HTTP client and cache, Avro with references, JSON Schema, the
   schema file.
6. **Agent tools**: `actions.json`, the seven guides, `KafkaActions`.
7. **Tests and live check**: see below.
8. **Shipping**: README, release, catalogue entry and site copy.

Steps 1 to 3 give a usable panel on a local broker. The plugin is deployed with
`deploy.bat` after each step; nothing is committed until approved.

## Tests

### Unit tests (headless, in every build)

- `ClientConfig`: the four read-only settings are present for every protocol and
  mechanism, and no `group.id` ever is.
- `RecentSample` on `FakeSession`: merge order and tie-breakers, skewed partitions,
  empty partitions, budgets ending the read, bounded memory.
- `RecentSample` with a filter: zero matches in the first tails, fewer than N matches
  in the whole topic, and a budget ending the search.
- Bounds: beginning moved by retention between the two offset calls, spans clamped at
  zero.
- Message identity: a higher offset, a position past the offset, an out-of-range seek
  and an offset beyond the end are each confirmed absence; empty polls up to the
  deadline are a timeout.
- Regression: the first poll is empty and the second returns the requested record, and
  the message is shown.
- Envelope: tombstone versus empty, repeated and null headers, binary keys, size limits
  after base64, decode failure keeping the bytes.
- Counting: span arithmetic, null `offsetsForTimes`, missing group commits.
- Registry against a stub HTTP server: both calls, schema types, references, cache,
  outage, a zero-led binary value that is not framed.
- Lazy lookups: a refused config, group or registry call does not fail the folder.
- Every agent tool the way Commander calls it, `ErrorText`, `Redactor`, `MessagesTest`.

### Broker suite (real Apache Kafka, before every release)

A small suite against one Apache Kafka container, with broker topic auto-creation
turned on. It runs in the release workflow before anything is published, and locally
through a Maven profile.

- Connect, list topics, take a recent sample, open one message.
- Peek at a topic that does not exist: an error comes back and the topic still does
  not exist afterwards.
- After a run of reads, the broker has no consumer group and no committed offset from
  the plugin.

These three are the read-only promises, and only a real broker can prove them.

### Live tests (opt-in, Docker)

Apache Kafka is the reference for broker behaviour; Redpanda adds SCRAM and a schema
registry in one container.

| Case | Broker |
|---|---|
| Smoke: connect, list, sample, open a message | Both |
| Compaction gaps: an offset that was compacted away | Apache Kafka |
| Retention race: an offset deleted between listing and opening | Apache Kafka |
| Aborted transactions under both isolation levels | Apache Kafka |
| A missing topic with broker auto-creation on: no topic appears | Apache Kafka |
| Insufficient ACLs: topic-only user still reads messages | Apache Kafka |
| Cancellation during concurrent reads | Either |
| Large records against the size limits | Either |
| Skewed partitions | Either |
| Registry decoding, and a registry outage mid-read | Redpanda |
| SCRAM login | Redpanda |

This heavier matrix stays out of the default build and the release workflow.

### Bundle and host

- `validate_plugin.py` on the ZIP, and no `platform-sdk` inside it.
- In Commander: the panel loads, connects and lists messages, and an agent can call
  the tools.

## Decisions

| Decision | Outcome |
|---|---|
| Bundle size, roughly 15 to 18 MB, mostly the compression codecs (zstd, snappy, lz4) and Avro's own Jackson 2 | Keep all codecs; without zstd, zstd-compressed topics fail to read |
| Message file shape | Envelope, since headers and keys matter in Kafka |
| Name and ids | As in the Identity table |
| Default isolation level | `read_committed`, with a per-connection option to show uncommitted messages |
| Consumer ownership | One consumer per operation |
| Real-broker tests in the release workflow | A small Apache Kafka suite before every release; the heavier matrix stays opt-in |

All of these are recommendations until the user confirms them.

Library versions (kafka-clients, Avro) are picked as the latest stable ones when the
pom is written.

## As built (2026-12-27)

Where the implementation differs from the plan above, and why.

| Plan | Built | Why |
| --- | --- | --- |
| Ship Apache Avro for decoding | Own Avro schema parser and binary decoder (`registry/AvroSchema`, `AvroDecoder`); Apache Avro is a test-only dependency, used as the reference the decoder is checked against | Avro brings Jackson 2, which would sit beside the host's Jackson 3; it also keeps the bundle smaller |
| Bundle of 15-18 MB | About 20 MB | kafka-clients alone is 10 MB, zstd-jni 7 MB |
| Opening a message refetches it by partition and offset | A message row carries the content it was listed with, so the file is exactly that partition and offset without a second read. `MessageFetch` (exact fetch, where an empty poll is not absence) is implemented and tested, and is there for the day a row is opened without a listing | Identity is exact either way; this is one read less and survives compaction between listing and opening |
| Cancel through `wakeup()` | Polls of at most 250 ms and a cancel flag, plus an interrupt for abandoned agent calls | The consumer stays on one thread from open to close; nothing calls into it from another |
| `_schema.avsc` | `_schema.json` | The schema type (Avro, JSON Schema, Protobuf) is not known until the file is opened |
| Not planned | `transfer/KafkaTransfer`: connections take part in Configs > Export / Import | Every other connection panel does |
| "Allow invalid certificates" | Only "Allow invalid host names" | Kafka has no switch for it; a private CA file is the supported way |
| Registry secret prompted for | Read from the credential store only (set in the editor) | A registry outage or missing secret must never block browsing |
| `messages/` opens newest first | It is returned newest first, but Commander sorts a panel by Name by default and a plugin cannot change that; Ctrl+F7 (Unsorted) shows the plugin's order | Needs a Commander and SDK change, not a plugin one |

Checked: 136 unit tests; 9 tests against Apache Kafka 4.3.0 in Docker (`mvn -Pbroker test`),
run by the release workflow before signing; 6 tests against Redpanda v26.3.2 in Docker
with SASL on (`mvn -Plive test`): SCRAM-SHA-256 and SCRAM-SHA-512 logins, a wrong
password, a user limited by ACLs to one topic, Avro and JSON Schema decoding through its
schema registry. Seen working in Commander against a local broker. Not checked against a
live service: OAUTHBEARER, TLS and mutual TLS, and a schema registry that asks for a login.
