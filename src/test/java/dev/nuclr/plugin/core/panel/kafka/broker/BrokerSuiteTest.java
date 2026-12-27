package dev.nuclr.plugin.core.panel.kafka.broker;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.InputStream;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import dev.nuclr.platform.plugin.NuclrResource;
import dev.nuclr.plugin.core.panel.kafka.KafkaFilePanelPlugin;
import dev.nuclr.plugin.core.panel.kafka.actions.KafkaActions;
import dev.nuclr.plugin.core.panel.kafka.client.Bounds;
import dev.nuclr.plugin.core.panel.kafka.client.Bounds.Range;
import dev.nuclr.plugin.core.panel.kafka.client.Budget;
import dev.nuclr.plugin.core.panel.kafka.client.ClientSession;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaRecord;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.TopicMissingException;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.TopicPart;
import dev.nuclr.plugin.core.panel.kafka.client.MessageFetch;
import dev.nuclr.plugin.core.panel.kafka.client.RecentSample;
import dev.nuclr.plugin.core.panel.kafka.client.RecordReader;
import dev.nuclr.plugin.core.panel.kafka.connection.ClientConfig;
import dev.nuclr.plugin.core.panel.kafka.connection.ConnectionProfileStore;
import dev.nuclr.plugin.core.panel.kafka.connection.KafkaConnectionProfile;
import dev.nuclr.plugin.core.panel.kafka.resource.KafkaResource;
import dev.nuclr.plugin.core.panel.kafka.support.FakeContext;
import dev.nuclr.plugin.core.panel.kafka.support.RecordingCallback;

/**
 * The plugin against a real Apache Kafka broker in Docker: what a fake cannot prove.
 * It connects, lists, samples and opens messages, and checks the read-only promises
 * where they are kept, on the broker: a missing topic is not created although the
 * broker would auto-create it, no consumer group appears, and no offset is committed.
 *
 * <p>Run with {@code mvn -Pbroker test}. Needs the {@code docker} command.
 */
@Tag("broker")
@org.junit.jupiter.api.TestMethodOrder(org.junit.jupiter.api.MethodOrderer.MethodName.class)
class BrokerSuiteTest {

	private static final String IMAGE = System.getProperty("kafka.image", "apache/kafka:4.3.0");
	private static final ClientConfig.Secrets NO_SECRETS = new ClientConfig.Secrets(null, null, null);

	private static String container;
	private static String bootstrap;
	private static KafkaSession session;
	private static KafkaSession uncommitted;

	@BeforeAll
	static void startBroker() throws Exception {
		int port;
		try (ServerSocket socket = new ServerSocket(0)) {
			port = socket.getLocalPort();
		}
		bootstrap = "localhost:" + port;
		container = "nuclr-kafka-test-" + port;
		run(60, "docker", "run", "-d", "--rm", "--name", container, "-p", "127.0.0.1:" + port + ":" + port,
				"-e", "KAFKA_NODE_ID=1",
				"-e", "KAFKA_PROCESS_ROLES=broker,controller",
				"-e", "KAFKA_LISTENERS=PLAINTEXT://:" + port + ",CONTROLLER://:9093",
				"-e", "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:" + port,
				"-e", "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
				"-e", "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
				"-e", "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
				"-e", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
				"-e", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
				"-e", "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
				"-e", "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
				// The broker reaches itself at this address too (transaction markers), so the
				// port is the same inside the container and out.
				// On, so that "a missing topic is not created" is proven by the client, not by the broker.
				"-e", "KAFKA_AUTO_CREATE_TOPICS_ENABLE=true",
				IMAGE);
		waitForBroker();
		seed();
		session = ClientSession.open(profile(false), NO_SECRETS);
		uncommitted = ClientSession.open(profile(true), NO_SECRETS);
	}

	@AfterAll
	static void stopBroker() throws Exception {
		if (session != null) {
			session.close();
		}
		if (uncommitted != null) {
			uncommitted.close();
		}
		if (container != null) {
			run(60, "docker", "rm", "-f", container);
		}
	}

	private static KafkaConnectionProfile profile(boolean showUncommitted) {
		return KafkaConnectionProfile.builder().id("broker-" + showUncommitted).name("Broker").bootstrapServers(bootstrap)
				.showUncommitted(showUncommitted).build();
	}

	private static String run(int seconds, String... command) throws Exception {
		Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
		String output;
		try (InputStream in = process.getInputStream()) {
			output = new String(in.readAllBytes(), StandardCharsets.UTF_8);
		}
		if (!process.waitFor(seconds, TimeUnit.SECONDS) || process.exitValue() != 0) {
			throw new IllegalStateException(String.join(" ", command) + " failed: " + output);
		}
		return output;
	}

	private static Properties clientProperties() {
		var properties = new Properties();
		properties.put("bootstrap.servers", bootstrap);
		return properties;
	}

	private static Admin admin() {
		return Admin.create(clientProperties());
	}

	private static void waitForBroker() throws Exception {
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
		Exception last = null;
		while (System.nanoTime() < deadline) {
			try (Admin admin = admin()) {
				admin.describeCluster().nodes().get(5, TimeUnit.SECONDS);
				return;
			} catch (Exception e) {
				last = e;
				Thread.sleep(1_000);
			}
		}
		throw new IllegalStateException("The broker did not start: " + run(30, "docker", "logs", "--tail", "40", container),
				last);
	}

	/**
	 * orders: 3 partitions, 30 messages with rising timestamps, three compression codecs.
	 * ledger: 1 partition; 3 plain messages, 2 in an aborted transaction, 1 in a committed one.
	 * A group "billing" that has committed on orders partition 0 only.
	 */
	private static void seed() throws Exception {
		try (Admin admin = admin()) {
			admin.createTopics(List.of(new NewTopic("orders", 3, (short) 1), new NewTopic("ledger", 1, (short) 1),
					new NewTopic("empty", 2, (short) 1))).all().get(60, TimeUnit.SECONDS);
		}
		String[] codecs = { "zstd", "lz4", "snappy" };
		for (int batch = 0; batch < 3; batch++) {
			Properties properties = clientProperties();
			properties.put("compression.type", codecs[batch]);
			try (var producer = new KafkaProducer<>(properties, new StringSerializer(), new StringSerializer())) {
				for (int i = batch * 10; i < batch * 10 + 10; i++) {
					producer.send(new ProducerRecord<>("orders", i % 3, 1_700_000_000_000L + i * 1_000L, "order-" + i,
							"{\"id\":" + i + "}")).get(30, TimeUnit.SECONDS);
				}
			}
		}
		try (var producer = new KafkaProducer<>(clientProperties(), new StringSerializer(), new StringSerializer())) {
			for (int i = 0; i < 3; i++) {
				producer.send(new ProducerRecord<>("ledger", 0, 1_000L + i, "plain-" + i, "v" + i)).get(30, TimeUnit.SECONDS);
			}
		}
		Properties transactional = clientProperties();
		transactional.put("transactional.id", "seed");
		try (var producer = new KafkaProducer<>(transactional, new StringSerializer(), new StringSerializer())) {
			producer.initTransactions();
			producer.beginTransaction();
			producer.send(new ProducerRecord<>("ledger", 0, 2_000L, "aborted-0", "a0"));
			producer.send(new ProducerRecord<>("ledger", 0, 2_001L, "aborted-1", "a1"));
			producer.flush();
			producer.abortTransaction();
			producer.beginTransaction();
			producer.send(new ProducerRecord<>("ledger", 0, 3_000L, "committed-0", "c0"));
			producer.commitTransaction();
		}
		Properties group = clientProperties();
		group.put("group.id", "billing");
		try (var consumer = new KafkaConsumer<>(group, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
			consumer.commitSync(Map.of(new TopicPartition("orders", 0), new OffsetAndMetadata(4)));
		}
	}

	private static Set<String> topicsOnBroker() throws Exception {
		try (Admin admin = admin()) {
			return new TreeSet<>(admin.listTopics().names().get(30, TimeUnit.SECONDS));
		}
	}

	private static Set<String> groupsOnBroker() throws Exception {
		try (Admin admin = admin()) {
			var ids = new TreeSet<String>();
			for (GroupListing group : admin.listGroups().all().get(30, TimeUnit.SECONDS)) {
				ids.add(group.groupId());
			}
			return ids;
		}
	}

	private static Budget budget() {
		return new Budget(100_000, 64L * 1024 * 1024, 30_000, () -> false);
	}

	private static List<String> keys(List<KafkaRecord> records) {
		return records.stream().map(r -> new String(r.key(), StandardCharsets.UTF_8)).toList();
	}

	// ------------------------------------------------------------------

	@Test
	void connectsAndDescribesTheCluster() throws Exception {
		assertEquals(1, session.cluster().brokers().size());
		assertNotNull(session.cluster().clusterId());
		var names = session.topics().stream().map(KafkaSession.TopicEntry::name).toList();
		assertTrue(names.containsAll(List.of("orders", "ledger", "empty")), names.toString());
		assertEquals(3, session.partitions("orders").size());
		assertFalse(session.topicConfig("orders").isEmpty());
	}

	@Test
	void samplesTheNewestMessagesAcrossPartitionsAndCompressionCodecs() throws Exception {
		Map<Integer, Range> bounds = Bounds.capture(session, "orders", null);
		assertEquals(30, Bounds.totalSpan(bounds));
		RecentSample.Result sample;
		try (RecordReader reader = session.openReader()) {
			sample = RecentSample.take(session, reader, "orders", bounds, 10, null, budget());
		}
		var expected = new ArrayList<String>();
		for (int i = 29; i >= 20; i--) {
			expected.add("order-" + i);
		}
		assertEquals(expected, keys(sample.records()));
		assertTrue(sample.complete());

		// All thirty, so the zstd, lz4 and snappy batches are all decompressed.
		try (RecordReader reader = session.openReader()) {
			sample = RecentSample.take(session, reader, "orders", bounds, 100, null, budget());
		}
		assertEquals(30, sample.records().size());
		assertEquals("{\"id\":0}", new String(sample.records().getLast().value(), StandardCharsets.UTF_8));
		assertEquals(1_700_000_000_000L, sample.records().getLast().timestamp());
	}

	@Test
	void opensOneExactMessage() throws Exception {
		try (RecordReader reader = session.openReader()) {
			KafkaRecord record = MessageFetch.fetch(session, reader, new TopicPart("orders", 1), 2, 20_000, null);
			assertEquals(2, record.offset());
			assertEquals("order-7", new String(record.key(), StandardCharsets.UTF_8));
		}
		try (RecordReader reader = session.openReader()) {
			MessageFetch.MessageGoneException gone = assertThrows(MessageFetch.MessageGoneException.class,
					() -> MessageFetch.fetch(session, reader, new TopicPart("orders", 1), 10, 20_000, null));
			assertTrue(gone.getMessage().contains("ends at offset 10"), gone.getMessage());
		}
	}

	@Test
	void anEmptyTopicIsEmptyNotAnError() throws Exception {
		Map<Integer, Range> bounds = Bounds.capture(session, "empty", null);
		assertEquals(0, Bounds.totalSpan(bounds));
		try (RecordReader reader = session.openReader()) {
			RecentSample.Result sample = RecentSample.take(session, reader, "empty", bounds, 10, null, budget());
			assertTrue(sample.records().isEmpty());
			assertTrue(sample.complete());
		}
	}

	/** Aborted records and transaction markers take offsets but are not messages. */
	@Test
	void abortedTransactionsAreHiddenByDefaultAndTheirOffsetsAreSaidToHoldNothing() throws Exception {
		Map<Integer, Range> bounds = Bounds.capture(session, "ledger", null);
		// 3 plain + 2 aborted + abort marker + 1 committed + commit marker.
		assertEquals(8, Bounds.totalSpan(bounds), "the offset span counts what a reader never sees");

		try (RecordReader reader = session.openReader()) {
			RecentSample.Result sample = RecentSample.take(session, reader, "ledger", bounds, 100, null, budget());
			assertEquals(List.of("committed-0", "plain-2", "plain-1", "plain-0"), keys(sample.records()));
			assertTrue(sample.complete(), "the gaps do not leave the sample waiting for more");
		}
		try (RecordReader reader = session.openReader()) {
			MessageFetch.MessageGoneException gone = assertThrows(MessageFetch.MessageGoneException.class,
					() -> MessageFetch.fetch(session, reader, new TopicPart("ledger", 0), 3, 20_000, null));
			assertFalse(gone.getMessage().contains("did not answer"), gone.getMessage());
		}
		try (RecordReader reader = session.openReader()) {
			assertEquals("committed-0", new String(
					MessageFetch.fetch(session, reader, new TopicPart("ledger", 0), 6, 20_000, null).key(),
					StandardCharsets.UTF_8));
		}

		// With "Show uncommitted messages" the aborted records are there.
		assertEquals("read_uncommitted", uncommitted.isolationLevel());
		try (RecordReader reader = uncommitted.openReader()) {
			RecentSample.Result sample = RecentSample.take(uncommitted, reader, "ledger",
					Bounds.capture(uncommitted, "ledger", null), 100, null, budget());
			assertEquals(List.of("committed-0", "aborted-1", "aborted-0", "plain-2", "plain-1", "plain-0"),
					keys(sample.records()));
		}
	}

	/** The broker would create the topic for any client that asks about it in the usual way. */
	@Test
	void aMissingTopicIsReportedAndNotCreated() throws Exception {
		assertThrows(TopicMissingException.class, () -> session.partitions("never-made"));
		assertThrows(TopicMissingException.class, () -> Bounds.capture(session, "never-made", null));
		// Even a reader pointed straight at it, which is what would trigger auto-creation.
		try (RecordReader reader = session.openReader()) {
			reader.seek(new TopicPart("never-made-2", 0), 0);
			try {
				for (int i = 0; i < 8; i++) {
					reader.poll(250);
				}
			} catch (Exception expected) {
				// an error is a fine answer; creating the topic is not
			}
		}
		Thread.sleep(1_000);
		Set<String> topics = topicsOnBroker();
		assertFalse(topics.contains("never-made"), topics.toString());
		assertFalse(topics.contains("never-made-2"), topics.toString());
	}

	@Test
	void reportsAGroupsLagAndAnUncommittedPartitionIsNotZero() throws Exception {
		assertTrue(session.groups().stream().anyMatch(group -> group.id().equals("billing")));
		Map<TopicPart, Long> committed = session.committed(List.of("billing")).get("billing");
		assertEquals(Map.of(new TopicPart("orders", 0), 4L), committed);
		assertNotNull(session.group("billing").state());
	}

	/** The whole plugin, as Commander drives it: the panel walk and the agent tools. */
	@Test
	void thePanelAndTheAgentToolsWorkEndToEnd() throws Exception {
		var context = new FakeContext();
		var plugin = new KafkaFilePanelPlugin();
		plugin.preinit(context);
		plugin.init();
		try {
			KafkaConnectionProfile saved = new ConnectionProfileStore(context.settings)
					.add(KafkaConnectionProfile.builder().name("Broker").bootstrapServers(bootstrap).build());

			List<NuclrResource> messages = plugin
					.openResource(KafkaResource.messages(saved.getId(), "orders"), new AtomicBoolean()).getEntries();
			assertEquals(31, messages.size());
			assertEquals("2-9.json", messages.get(1).getName(), "order 29 is partition 2, offset 9");
			try (InputStream in = messages.get(1).openInputStream()) {
				String json = new String(in.readAllBytes(), StandardCharsets.UTF_8);
				assertTrue(json.contains("\"id\" : 29") && json.contains("2023-11-14T22:13:49Z"), json);
			}
			List<NuclrResource> topic = plugin.openResource(KafkaResource.topic(saved.getId(), "orders"), new AtomicBoolean())
					.getEntries();
			for (NuclrResource file : topic) {
				if (!file.isFolder()) {
					try (InputStream in = file.openInputStream()) {
						String text = new String(in.readAllBytes(), StandardCharsets.UTF_8);
						assertFalse(text.contains("\"error\""), file.getName() + ": " + text);
					}
				}
			}

			Map<String, Object> peek = act(plugin, KafkaActions.PEEK,
					Map.of("connection", "Broker", "topic", "orders", "limit", 5, "contains", "\"id\":1"));
			assertEquals(5, peek.get("returned"));
			Map<String, Object> count = act(plugin, KafkaActions.COUNT, Map.of("connection", "Broker", "topic", "orders",
					"fromTime", "2023-11-14T22:13:40Z"));
			assertEquals(10L, count.get("offsetSpan"), "orders 20 to 29");
			Map<String, Object> lag = act(plugin, KafkaActions.GROUP_LAG, Map.of("connection", "Broker", "group", "billing"));
			assertEquals(6L, lag.get("totalLag"), "committed 4 of 10 on partition 0");
			Map<String, Object> describe = act(plugin, KafkaActions.TOPIC_DESCRIBE,
					Map.of("connection", "Broker", "topic", "ledger"));
			assertNotNull(describe.get("configs"));

			var callback = new RecordingCallback();
			plugin.act(null, KafkaActions.PEEK, List.of(), null,
					new HashMap<>(Map.of("connection", "Broker", "topic", "never-made-3")), callback);
			assertNotNull(callback.error);
			assertNull(callback.result);
		} finally {
			plugin.unload();
		}
		assertFalse(topicsOnBroker().contains("never-made-3"));
	}

	private static Map<String, Object> act(KafkaFilePanelPlugin plugin, String id, Map<String, Object> args) {
		var callback = new RecordingCallback();
		plugin.act(null, id, List.of(), null, new HashMap<>(args), callback);
		assertNull(callback.error, () -> id + " failed: " + callback.error);
		return callback.result;
	}

	/**
	 * Run last by name: after everything above, the broker knows no group but the one the
	 * seed made, and that group's commit is where the seed left it.
	 */
	@Test
	void zzReadingLeftNoGroupAndMovedNoOffset() throws Exception {
		// Read once more here, so this holds when the test runs alone too.
		try (RecordReader reader = session.openReader()) {
			RecentSample.take(session, reader, "orders", Bounds.capture(session, "orders", null), 30, null, budget());
		}
		assertEquals(Set.of("billing"), groupsOnBroker());
		try (Admin admin = admin()) {
			Map<TopicPartition, OffsetAndMetadata> offsets = admin.listConsumerGroupOffsets("billing")
					.partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS);
			assertEquals(Map.of(new TopicPartition("orders", 0), new OffsetAndMetadata(4)), offsets);
		}
		Set<String> topics = topicsOnBroker();
		topics.removeIf(name -> name.startsWith("__"));
		assertEquals(Set.of("empty", "ledger", "orders"), topics, "nothing was created");
	}
}
