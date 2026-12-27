package dev.nuclr.plugin.core.panel.kafka.broker;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import dev.nuclr.platform.plugin.NuclrResource;
import dev.nuclr.plugin.core.panel.kafka.Json;
import dev.nuclr.plugin.core.panel.kafka.KafkaFilePanelPlugin;
import dev.nuclr.plugin.core.panel.kafka.actions.KafkaActions;
import dev.nuclr.plugin.core.panel.kafka.client.ClientSession;
import dev.nuclr.plugin.core.panel.kafka.client.ErrorText;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession;
import dev.nuclr.plugin.core.panel.kafka.connection.ClientConfig;
import dev.nuclr.plugin.core.panel.kafka.connection.ConnectionProfileStore;
import dev.nuclr.plugin.core.panel.kafka.connection.KafkaConnectionProfile;
import dev.nuclr.plugin.core.panel.kafka.connection.SaslMechanism;
import dev.nuclr.plugin.core.panel.kafka.connection.SecurityProtocol;
import dev.nuclr.plugin.core.panel.kafka.resource.KafkaResource;
import dev.nuclr.plugin.core.panel.kafka.support.FakeContext;
import dev.nuclr.plugin.core.panel.kafka.support.RecordingCallback;

/**
 * The plugin against Redpanda in Docker with SASL on: SCRAM-SHA-256 and SCRAM-SHA-512
 * logins, a user whose ACLs allow one topic and nothing else, and a schema registry
 * holding the Avro and JSON schemas the messages were written with.
 *
 * <p>Run with {@code mvn -Plive test}. Needs the {@code docker} command.
 */
@Tag("live")
@org.junit.jupiter.api.TestMethodOrder(org.junit.jupiter.api.MethodOrderer.MethodName.class)
class LiveRedpandaTest {

	private static final String IMAGE = System.getProperty("redpanda.image", "redpandadata/redpanda:v26.3.2");
	private static final String ORDER_SCHEMA = "{\"type\":\"record\",\"name\":\"Order\",\"namespace\":\"shop\",\"fields\":["
			+ "{\"name\":\"id\",\"type\":\"long\"},{\"name\":\"customer\",\"type\":\"string\"},"
			+ "{\"name\":\"note\",\"type\":[\"null\",\"string\"],\"default\":null},"
			+ "{\"name\":\"tags\",\"type\":{\"type\":\"array\",\"items\":\"string\"}}]}";

	private static String container;
	private static String bootstrap;
	private static String registry;
	private static int orderSchemaId;
	private static int clickSchemaId;

	@BeforeAll
	static void start() throws Exception {
		int kafkaPort = freePort();
		int registryPort = freePort();
		bootstrap = "localhost:" + kafkaPort;
		registry = "http://localhost:" + registryPort;
		container = "nuclr-redpanda-test-" + kafkaPort;
		run("docker", "run", "-d", "--rm", "--name", container, "-p", "127.0.0.1:" + kafkaPort + ":" + kafkaPort, "-p",
				"127.0.0.1:" + registryPort + ":8081", IMAGE, "redpanda", "start", "--mode", "dev-container", "--smp", "1",
				"--kafka-addr", "internal://0.0.0.0:9092,external://0.0.0.0:" + kafkaPort,
				"--advertise-kafka-addr", "internal://localhost:9092,external://localhost:" + kafkaPort,
				"--schema-registry-addr", "0.0.0.0:8081");
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
		while (true) {
			try {
				rpk("cluster", "info");
				break;
			} catch (IllegalStateException notYet) {
				if (System.nanoTime() > deadline) {
					throw notYet;
				}
				Thread.sleep(1_000);
			}
		}
		rpk("security", "user", "create", "admin", "-p", "admin-secret", "--mechanism", "SCRAM-SHA-256");
		rpk("security", "user", "create", "reader", "-p", "reader-secret", "--mechanism", "SCRAM-SHA-512");
		rpk("cluster", "config", "set", "superusers", "[\"admin\"]");
		rpk("cluster", "config", "set", "enable_sasl", "true");
		Thread.sleep(2_000);
		adminRpk("topic", "create", "orders", "-p", "2");
		adminRpk("topic", "create", "clicks", "-p", "1");
		adminRpk("topic", "create", "secret-plans", "-p", "1");
		// reader: may see and read orders. No configs, no groups, no other topic.
		adminRpk("security", "acl", "create", "--allow-principal", "User:reader", "--operation", "read,describe", "--topic",
				"orders");

		orderSchemaId = register("orders-value", "AVRO", ORDER_SCHEMA);
		clickSchemaId = register("clicks-value", "JSON", "{\"type\":\"object\",\"properties\":{\"page\":{\"type\":\"string\"}}}");
		seed();
	}

	@AfterAll
	static void stop() throws Exception {
		if (container != null) {
			run("docker", "rm", "-f", container);
		}
	}

	private static int freePort() throws Exception {
		try (ServerSocket socket = new ServerSocket(0)) {
			return socket.getLocalPort();
		}
	}

	private static String run(String... command) throws Exception {
		Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
		String output;
		try (InputStream in = process.getInputStream()) {
			output = new String(in.readAllBytes(), StandardCharsets.UTF_8);
		}
		if (!process.waitFor(90, TimeUnit.SECONDS) || process.exitValue() != 0) {
			throw new IllegalStateException(String.join(" ", command) + " failed: " + output);
		}
		return output;
	}

	private static String rpk(String... args) throws Exception {
		var command = new java.util.ArrayList<>(List.of("docker", "exec", container, "rpk"));
		command.addAll(List.of(args));
		return run(command.toArray(String[]::new));
	}

	private static String adminRpk(String... args) throws Exception {
		var all = new java.util.ArrayList<>(List.of(args));
		all.addAll(List.of("-X", "user=admin", "-X", "pass=admin-secret", "-X", "sasl.mechanism=SCRAM-SHA-256"));
		return rpk(all.toArray(String[]::new));
	}

	@SuppressWarnings("unchecked")
	private static int register(String subject, String type, String schema) throws Exception {
		var body = new HashMap<String, Object>();
		body.put("schema", schema);
		if (!"AVRO".equals(type)) {
			body.put("schemaType", type);
		}
		HttpResponse<String> response = HttpClient.newHttpClient().send(HttpRequest
				.newBuilder(URI.create(registry + "/subjects/" + subject + "/versions"))
				.header("Content-Type", "application/vnd.schemaregistry.v1+json")
				.POST(HttpRequest.BodyPublishers.ofString(Json.compact(body))).build(), HttpResponse.BodyHandlers.ofString());
		assertEquals(200, response.statusCode(), response.body());
		return ((Number) ((Map<String, Object>) Json.parse(response.body())).get("id")).intValue();
	}

	private static Properties adminProperties() {
		var properties = new Properties();
		properties.put("bootstrap.servers", bootstrap);
		properties.put("security.protocol", "SASL_PLAINTEXT");
		properties.put("sasl.mechanism", "SCRAM-SHA-256");
		properties.put("sasl.jaas.config", "org.apache.kafka.common.security.scram.ScramLoginModule required "
				+ "username=\"admin\" password=\"admin-secret\";");
		return properties;
	}

	private static byte[] framed(int schemaId, byte[] payload) {
		return ByteBuffer.allocate(5 + payload.length).put((byte) 0).putInt(schemaId).put(payload).array();
	}

	/** Messages as a Confluent serializer writes them: a zero byte, the schema id, the encoded value. */
	private static void seed() throws Exception {
		Schema schema = new Schema.Parser().parse(ORDER_SCHEMA);
		try (var producer = new KafkaProducer<>(adminProperties(), new StringSerializer(), new ByteArraySerializer())) {
			for (int i = 0; i < 6; i++) {
				GenericRecord order = new GenericData.Record(schema);
				order.put("id", 1000L + i);
				order.put("customer", "cust-" + i);
				order.put("note", i % 2 == 0 ? null : "note " + i);
				order.put("tags", List.of("t" + i, "live"));
				var out = new ByteArrayOutputStream();
				BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
				new GenericDatumWriter<>(schema).write(order, encoder);
				encoder.flush();
				producer.send(new ProducerRecord<>("orders", i % 2, 1_700_000_000_000L + i, "order-" + i,
						framed(orderSchemaId, out.toByteArray()))).get(30, TimeUnit.SECONDS);
			}
			producer.send(new ProducerRecord<>("clicks", 0, 5L, "c1",
					framed(clickSchemaId, "{\"page\":\"/home\"}".getBytes(StandardCharsets.UTF_8)))).get(30, TimeUnit.SECONDS);
			producer.send(new ProducerRecord<>("clicks", 0, 6L, "c2", "just text".getBytes(StandardCharsets.UTF_8)))
					.get(30, TimeUnit.SECONDS);
			producer.send(new ProducerRecord<>("secret-plans", 0, 7L, "p", "hidden".getBytes(StandardCharsets.UTF_8)))
					.get(30, TimeUnit.SECONDS);
		}
	}

	private static KafkaConnectionProfile.KafkaConnectionProfileBuilder profile(String name, String user,
			SaslMechanism mechanism) {
		return KafkaConnectionProfile.builder().name(name).bootstrapServers(bootstrap)
				.securityProtocol(SecurityProtocol.SASL_PLAINTEXT).saslMechanism(mechanism).username(user)
				.registryUrl(registry);
	}

	private static ClientConfig.Secrets secret(String password) {
		return new ClientConfig.Secrets(password, null, null);
	}

	/** A plugin with two saved connections, their passwords in the credential store as Commander keeps them. */
	private static KafkaFilePanelPlugin plugin(FakeContext context) {
		var plugin = new KafkaFilePanelPlugin();
		plugin.preinit(context);
		plugin.init();
		var store = new ConnectionProfileStore(context.settings);
		context.credentials.secrets.put(store.add(profile("Admin", "admin", SaslMechanism.SCRAM_SHA_256).build()).getId(),
				"admin-secret");
		context.credentials.secrets.put(store.add(profile("Reader", "reader", SaslMechanism.SCRAM_SHA_512).build()).getId(),
				"reader-secret");
		return plugin;
	}

	private static List<NuclrResource> open(KafkaFilePanelPlugin plugin, NuclrResource resource) {
		return plugin.openResource(resource, new AtomicBoolean()).getEntries();
	}

	private static NuclrResource named(List<NuclrResource> entries, String name) {
		return entries.stream().filter(e -> e.getName().equals(name)).findFirst()
				.orElseThrow(() -> new AssertionError(name + " not in " + entries.stream().map(NuclrResource::getName).toList()));
	}

	private static String text(NuclrResource resource) throws Exception {
		try (InputStream in = resource.openInputStream()) {
			return new String(in.readAllBytes(), StandardCharsets.UTF_8);
		}
	}

	private static String profileId(FakeContext context, String name) {
		return new ConnectionProfileStore(context.settings).loadAll().stream().filter(p -> p.getName().equals(name))
				.findFirst().orElseThrow().getId();
	}

	// ------------------------------------------------------------------

	@Test
	void scram256AndScram512LoginsWork() throws Exception {
		try (KafkaSession admin = ClientSession.open(profile("a", "admin", SaslMechanism.SCRAM_SHA_256).build(),
				secret("admin-secret"))) {
			assertNotNull(admin.cluster().clusterId());
			var names = admin.topics().stream().map(KafkaSession.TopicEntry::name).toList();
			assertTrue(names.containsAll(List.of("orders", "clicks", "secret-plans")), names.toString());
		}
		try (KafkaSession reader = ClientSession.open(profile("r", "reader", SaslMechanism.SCRAM_SHA_512).build(),
				secret("reader-secret"))) {
			var names = reader.topics().stream().map(KafkaSession.TopicEntry::name).filter(n -> !n.startsWith("_")).toList();
			assertEquals(List.of("orders"), names, "a user sees only the topics its ACLs allow");
		}
	}

	@Test
	void aWrongPasswordOrMechanismIsAnAuthenticationFailureThatSaysSo() throws Exception {
		for (KafkaConnectionProfile wrong : List.of(profile("w", "admin", SaslMechanism.SCRAM_SHA_256).build(),
				profile("w", "reader", SaslMechanism.SCRAM_SHA_256).build())) {
			long started = System.nanoTime();
			Exception e = assertThrows(Exception.class, () -> {
				try (KafkaSession session = ClientSession.open(wrong, secret("not-the-password"))) {
					session.cluster();
				}
			});
			assertTrue(ErrorText.isAuthenticationFailure(e), e.toString());
			String message = ErrorText.describe(e);
			assertFalse(message.contains("not-the-password"), message);
			assertTrue((System.nanoTime() - started) / 1_000_000 < 30_000, "fails promptly, does not retry for minutes");
		}
	}

	@Test
	void connectingWithoutALoginToABrokerThatWantsOneFailsInsteadOfHanging() {
		KafkaConnectionProfile plain = KafkaConnectionProfile.builder().name("p").bootstrapServers(bootstrap).build();
		long started = System.nanoTime();
		Exception e = assertThrows(Exception.class, () -> {
			try (KafkaSession session = ClientSession.open(plain, new ClientConfig.Secrets(null, null, null))) {
				session.cluster();
			}
		});
		assertNotNull(ErrorText.describe(e));
		assertTrue((System.nanoTime() - started) / 1_000_000 < 40_000);
	}

	@Test
	void avroAndJsonSchemaMessagesAreDecodedThroughTheRegistry() throws Exception {
		var context = new FakeContext();
		KafkaFilePanelPlugin plugin = plugin(context);
		try {
			String admin = profileId(context, "Admin");
			List<NuclrResource> orders = open(plugin, KafkaResource.messages(admin, "orders"));
			assertEquals(7, orders.size());
			String newest = text(orders.get(1));
			assertTrue(newest.contains("\"valueEncoding\" : \"avro\""), newest);
			assertTrue(newest.contains("\"schemaId\" : " + orderSchemaId), newest);
			assertTrue(newest.contains("\"id\" : 1005") && newest.contains("\"customer\" : \"cust-5\"")
					&& newest.contains("\"note\" : \"note 5\"") && newest.contains("\"live\""), newest);
			assertFalse(newest.contains("decodeError"), newest);

			List<NuclrResource> clicks = open(plugin, KafkaResource.messages(admin, "clicks"));
			String plain = text(named(clicks, "0-1.json"));
			assertTrue(plain.contains("\"value\" : \"just text\"") && plain.contains("\"utf8\""), plain);
			String json = text(named(clicks, "0-0.json"));
			assertTrue(json.contains("\"jsonschema\"") && json.contains("\"page\" : \"/home\""), json);

			List<NuclrResource> topic = open(plugin, KafkaResource.topic(admin, "orders"));
			String schema = text(named(topic, "_schema.json"));
			assertTrue(schema.contains("orders-value") && schema.contains("AVRO") && schema.contains("customer"), schema);

			// An agent filters on the decoded text, not on the bytes.
			var callback = new RecordingCallback();
			plugin.act(null, KafkaActions.PEEK, List.of(), null,
					new HashMap<>(Map.of("connection", "Admin", "topic", "orders", "contains", "cust-3")), callback);
			assertNull(callback.error, callback.error);
			assertEquals(1, callback.result.get("returned"));
			assertTrue(String.valueOf(callback.result.get("messages")).contains("id=1003"), String.valueOf(callback.result));
		} finally {
			plugin.unload();
		}
	}

	/** May read one topic and nothing else: messages still browse, each refused lookup says so on its own. */
	@Test
	void aUserWithOnlyTopicReadStillBrowsesMessages() throws Exception {
		var context = new FakeContext();
		KafkaFilePanelPlugin plugin = plugin(context);
		try {
			String reader = profileId(context, "Reader");
			assertEquals(4, open(plugin, KafkaResource.connection(reader, "Reader")).size());
			List<String> topics = open(plugin, KafkaResource.topics(reader)).stream().map(NuclrResource::getName).toList();
			assertEquals(List.of("..", "orders"), topics);

			List<NuclrResource> topic = open(plugin, KafkaResource.topic(reader, "orders"));
			assertEquals(7, open(plugin, named(topic, "messages")).size(), "messages list without config or group rights");
			assertTrue(text(named(topic, "_partitions.json")).contains("\"partitions\""));
			String config = text(named(topic, "_config.json"));
			assertTrue(config.contains("\"error\""), "the config is refused, and the file says so: " + config);

			var callback = new RecordingCallback();
			plugin.act(null, KafkaActions.PEEK, List.of(), null,
					new HashMap<>(Map.of("connection", "Reader", "topic", "secret-plans")), callback);
			assertNotNull(callback.error, "a topic this user may not see is not readable");
			assertFalse(String.valueOf(callback.error).contains("hidden"));

			callback = new RecordingCallback();
			plugin.act(null, KafkaActions.TOPIC_DESCRIBE, List.of(), null,
					new HashMap<>(Map.of("connection", "Reader", "topic", "orders")), callback);
			assertNull(callback.error, callback.error);
			assertNull(callback.result.get("configs"));
			assertNotNull(callback.result.get("configsNote"));
			assertNotNull(callback.result.get("schema"));
		} finally {
			plugin.unload();
		}
	}

	@Test
	void zzReadingLeftNoConsumerGroup() throws Exception {
		try (Admin admin = Admin.create(adminProperties())) {
			var ids = new TreeSet<String>();
			for (GroupListing group : admin.listGroups().all().get(30, TimeUnit.SECONDS)) {
				ids.add(group.groupId());
			}
			assertTrue(ids.isEmpty(), ids.toString());
		}
	}
}
