# 📨 Nuclr Kafka Explorer

Browse Apache Kafka in [Nuclr Commander](https://nuclr.dev) as if it were a folder on
your disk. Topics are folders. Their messages are files, newest first. Partitions,
configuration, consumer lag and schemas are files too. The keys you already use on
files, for moving around, quick view and copy, work on your cluster.

And the agents in your AI projects can use the same connections: list topics, describe
one, count and peek at messages, check a consumer group's lag, without ever seeing a
password.

> 🛡️ **Read-only by design.** The plugin has no producer and no call that creates,
> alters or deletes anything. It never joins a consumer group and never commits an
> offset, so looking at a topic does not disturb the applications reading it. A topic
> that does not exist is reported as missing, never auto-created.

```text
Kafka Explorer
├── 🔌 Prod                          a saved connection
│   ├── 📂 topics/
│   │   ├── 📁 orders                 a topic
│   │   │   ├── 📨 messages/          a recent sample, as <partition>-<offset>.json
│   │   │   ├── 🧩 _partitions.json   leaders, replicas, first and last offsets
│   │   │   ├── ⚙️ _config.json
│   │   │   ├── 👥 _consumers.json    the groups reading this topic, with lag
│   │   │   └── 🧬 _schema.json       with a schema registry
│   │   └── 📁 payments
│   ├── 📂 groups/
│   │   └── 👥 billing.json           state, members and lag
│   └── 🖥️ _cluster.json              brokers and controller
└── 🔌 Local dev
```

## ✨ Features

- 📨 **Messages as files.** Open `messages/` to see the most recent messages of a
  topic across all its partitions, each as a JSON file with its key, value, headers,
  timestamp, partition and offset. `F3` views one, `Ctrl+Q` previews, `F5` copies.
- 🎯 **Exact identity.** `3-1042.json` is partition 3, offset 1042, and nothing else.
  A compacted or expired message is said to be gone; its neighbour is never shown in
  its place.
- 🧬 **Schema registry.** With a Confluent-compatible registry, Avro and JSON Schema
  messages are decoded to readable JSON, and schema references are followed. Protobuf
  messages are shown as bytes with their schema id.
- 🔤 **Honest encodings.** JSON is shown as JSON, text as text, binary as base64, and
  every message says which it is. A value that does not decode keeps all its bytes.
- 🔐 **Logins:** none, SASL PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 and OAuth
  (client credentials), each over plain or TLS connections.
- 🔒 **TLS and mutual TLS** with a private CA, and client certificates as PEM or
  PKCS#12.
- 👥 **Consumer lag** per group and per partition. A partition a group has never
  committed on shows no lag, which is not the same as zero.
- 🧾 **Transactions respected.** By default you see what consumers see: only committed
  messages. One tick per connection shows uncommitted ones too.
- 🚦 **Gentle on big clusters.** Entering a folder costs at most one metadata call.
  Files look their content up when opened, each on its own, so a user who may read
  topics but not describe configs or groups still browses messages.
- 🤖 **Share it with agents** in your AI projects through seven read-only tools.
- 🗝️ **Secrets in the OS credential store**, never in a config file.
- 📦 **Export and import** connections with Commander's Configs, secrets apart.

## 🚀 Getting started

### 1️⃣ Open the panel

Press `Alt+F1` or `Alt+F2` and pick **Kafka Explorer**.

### 2️⃣ Add a connection

Press `F7`. The editor has three tabs:

| Tab | What goes there |
| --- | --- |
| 🔌 **Connection** | A name, the bootstrap servers (`host:port`, comma separated), security, login method and credentials |
| 🔒 **TLS** | A CA certificate for a private CA, a client certificate for mutual TLS |
| 🧬 **Schema registry** | The registry URL and its login, if you have one |

**Test Connection** tells you the cluster id and broker count, and whether the registry
answers. `Esc` closes the editor.

### 3️⃣ Browse

`Enter` goes into a connection, a topic, its messages. `F4` edits a connection, `F8`
deletes it, and the right-click menu disconnects.

## ⌨️ Keys

| Key | Where | What it does |
| --- | --- | --- |
| `F7` | Connections | ➕ New connection |
| `F4` | Connections | ✏️ Edit connection |
| `F8` | Connections | 🗑️ Delete connection |
| `F3` | Files and messages | 👀 View |
| `Ctrl+Q` | Files and messages | 🔎 Quick view |
| `F5` | Files and messages | 📋 Copy to the other panel |
| `Ctrl+F3` / `Ctrl+F6` / `Ctrl+F7` | Anywhere | 🔃 Sort by name, by size, unsorted |

## 📨 What "recent messages" means

Kafka keeps order inside a partition, not across a topic, and a producer may set any
timestamp it likes. So `messages/` is a **bounded recent sample**, newest first by
timestamp: the tail of every partition, merged. It is not a proven "newest 500" and
the panel does not call it one. When the sample was cut short (a scan, size or time
limit, or you pressed cancel), the last row says so.

In the same way, a topic's size is an **offset span**: last offset minus first, per
partition. On a compacted topic, or one with transactions, that is more than the
number of messages you can read, and every place that shows it says it is approximate.

## 🤖 Tools for agents

| Tool | What it does |
| --- | --- |
| 🔌 `kafka.connections.list` | The saved connections, without secrets |
| 📁 `kafka.topics.list` | Topics, with a name filter; offset spans on request |
| 🧩 `kafka.topic.describe` | Partitions, configuration and schema of a topic |
| 🔢 `kafka.count` | The offset span of a topic or partition, optionally in a time range |
| 📨 `kafka.peek` | Recent messages, or from an offset or a time; filter by key or text |
| 👥 `kafka.groups.list` | Consumer groups and their state |
| 📉 `kafka.group.lag` | A group's members and lag per partition |

Every tool is a read. Agents name a saved connection and Commander connects with the
stored secret; the agent never sees it. Each tool has a guide in
[`actions/`](src/main/resources/dev/nuclr/plugin/core/panel/kafka/actions).

## 🔐 Permissions the Kafka user needs

| To see | ACL |
| --- | --- |
| 📁 Topics and 📨 messages | `Describe` and `Read` on the topics |
| ⚙️ `_config.json` | `DescribeConfigs` on the topics |
| 👥 Groups and lag | `Describe` on the groups |

No `Read` on any group is needed, because the panel never joins one. Without one of
the lower two, only that file says it was refused; everything else keeps working.

## 🧪 What is tested

- ✅ 136 unit tests over an in-memory cluster: sampling, exact fetch, compaction and
  retention gaps, decoding (checked against Apache Avro itself), the registry client,
  the panel walk, every agent tool, export and import.
- ✅ A suite against a real Apache Kafka 4.3 in Docker, run before every release:
  connect, list, sample and open, aborted transactions, a missing topic is not
  created, no consumer group appears, no offset moves.
- ✅ A suite against Redpanda in Docker with logins on (`mvn -Plive test`):
  SCRAM-SHA-256 and SCRAM-SHA-512, a wrong password reported as such, a user whose
  ACLs allow one topic and nothing else, and Avro and JSON Schema messages decoded
  through a real schema registry.
- ⚠️ Not yet checked against a live service: OAuth logins, TLS and mutual TLS, and a
  schema registry that asks for a login.

## 🛠️ Building

Needs Maven 3.9+ and JDK 25.

```bash
mvn clean package        # the plugin ZIP in target/
mvn test                 # unit tests
mvn -Pbroker test        # the real-broker suite, needs Docker
mvn -Plive test          # logins, ACLs and schema registry on Redpanda, needs Docker
```

## 📄 License

Apache-2.0. See [LICENSE](LICENSE).
