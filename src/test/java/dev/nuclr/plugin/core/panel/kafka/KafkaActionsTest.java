package dev.nuclr.plugin.core.panel.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import dev.nuclr.plugin.core.panel.kafka.actions.KafkaActions;
import dev.nuclr.plugin.core.panel.kafka.connection.ClientConfig;
import dev.nuclr.plugin.core.panel.kafka.connection.ConnectionProfileStore;
import dev.nuclr.plugin.core.panel.kafka.connection.KafkaConnectionProfile;
import dev.nuclr.plugin.core.panel.kafka.connection.SaslMechanism;
import dev.nuclr.plugin.core.panel.kafka.connection.SecurityProtocol;
import dev.nuclr.plugin.core.panel.kafka.registry.SchemaSource.RegisteredSchema;
import dev.nuclr.plugin.core.panel.kafka.registry.SchemaSource.SubjectSchema;
import dev.nuclr.plugin.core.panel.kafka.support.FakeContext;
import dev.nuclr.plugin.core.panel.kafka.support.FakeSession;
import dev.nuclr.plugin.core.panel.kafka.support.FakeSession.FakeSchemas;
import dev.nuclr.plugin.core.panel.kafka.support.RecordingCallback;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * The actions over an in-memory cluster, run the way the commander runs them: on a
 * plugin instance that was only preinit-ed and init-ed, through {@code act} with no other
 * panel, no selection and no focused resource.
 */
class KafkaActionsTest {

	/** The schema keywords Commander accepts (its ActionSchema.KEYWORDS). */
	private static final Set<String> KEYWORDS = Set.of("type", "properties", "required", "enum", "items",
			"description", "default", "minimum", "maximum", "maxLength");

	private final ObjectMapper mapper = new ObjectMapper();
	private final List<ClientConfig.Secrets> secretsSeen = new ArrayList<>();
	private FakeSession session;
	private FakeContext context;
	private KafkaFilePanelPlugin plugin;
	private KafkaConnectionProfile profile;
	private int opened;

	@BeforeEach
	void setUp() {
		session = FakeSession.sample();
		context = new FakeContext();
		plugin = new KafkaFilePanelPlugin((p, secrets) -> {
			secretsSeen.add(secrets);
			opened++;
			return session;
		});
		plugin.preinit(context);
		plugin.init();
		profile = new ConnectionProfileStore(context.settings)
				.add(KafkaConnectionProfile.builder().name("Dev").bootstrapServers("localhost:9092").build());
	}

	@AfterEach
	void tearDown() {
		plugin.unload();
	}

	private RecordingCallback run(String id, Map<String, Object> args) {
		var callback = new RecordingCallback();
		plugin.act(null, id, List.of(), null, new HashMap<>(args), callback);
		return callback;
	}

	private Map<String, Object> ok(String id, Map<String, Object> args) {
		RecordingCallback callback = run(id, args);
		assertNull(callback.error, () -> id + " failed: " + callback.error);
		assertTrue(callback.completed, id + " should complete");
		assertNotNull(callback.result, id + " should report a result");
		return callback.result;
	}

	private String error(String id, Map<String, Object> args) {
		RecordingCallback callback = run(id, args);
		assertNotNull(callback.error, () -> id + " should fail, but returned " + callback.result);
		assertFalse(callback.completed);
		return callback.error;
	}

	@SuppressWarnings("unchecked")
	private static <T> T get(Map<String, Object> map, String key) {
		return (T) map.get(key);
	}

	private static Map<String, Object> orders(Map<String, Object> more) {
		var args = new HashMap<String, Object>(more);
		args.put("connection", "Dev");
		args.put("topic", "orders");
		return args;
	}

	private List<Object> keys(Map<String, Object> result) {
		List<Map<String, Object>> messages = get(result, "messages");
		return messages.stream().map(m -> m.get("key")).toList();
	}

	// ------------------------------------------------------------------
	// actions.json
	// ------------------------------------------------------------------

	@Test
	void actionsJsonDeclaresExactlyTheHandledActionsAllReadOnly() {
		String json = plugin.getActionsJson();
		assertNotNull(json, "actions.json should be found next to the plugin class");
		JsonNode root = mapper.readTree(json);
		assertEquals(1, root.get("schemaVersion").asInt());

		var ids = new HashSet<String>();
		for (JsonNode action : root.get("actions")) {
			String id = action.get("id").asString();
			ids.add(id);
			assertTrue(id.matches("[a-z0-9._-]{1,48}") && id.contains("."), id);
			assertEquals("read", action.get("class").asString(), id);
			String doc = action.get("doc").asString();
			assertNotNull(KafkaFilePanelPlugin.class.getResource(doc), id + ": missing doc " + doc);
			checkSchema(action.get("input"), id + ".input");
			checkSchema(action.get("output"), id + ".output");
		}
		assertEquals(KafkaActions.IDS, ids);
	}

	private static void checkSchema(JsonNode schema, String where) {
		for (var entry : schema.properties()) {
			assertTrue(KEYWORDS.contains(entry.getKey()), where + ": '" + entry.getKey() + "' is not supported");
		}
		for (var property : schema.path("properties").properties()) {
			checkSchema(property.getValue(), where + "." + property.getKey());
		}
		for (JsonNode name : schema.path("required")) {
			assertTrue(schema.path("properties").has(name.asString()), where + ": required " + name);
		}
		if (schema.has("items")) {
			checkSchema(schema.get("items"), where + "[]");
		}
	}

	// ------------------------------------------------------------------
	// Listing and describing
	// ------------------------------------------------------------------

	@Test
	void listsConnectionsWithoutSecretsAndWithoutConnecting() {
		context.credentials.secrets.put(profile.getId(), "s3cret");
		Map<String, Object> result = ok(KafkaActions.CONNECTIONS_LIST, Map.of());
		List<Map<String, Object>> connections = get(result, "connections");
		assertEquals(1, connections.size());
		assertEquals("Dev", connections.get(0).get("name"));
		assertEquals("localhost:9092", connections.get(0).get("bootstrapServers"));
		assertEquals("PLAINTEXT", connections.get(0).get("securityProtocol"));
		assertEquals("read_committed", connections.get(0).get("isolation"));
		assertFalse(String.valueOf(result).contains("s3cret"));
		assertEquals(0, opened, "listing saved connections connects to nothing");
	}

	@Test
	void listsTopicsHidingInternalOnesUnlessAsked() {
		Map<String, Object> result = ok(KafkaActions.TOPICS_LIST, Map.of("connection", profile.getId()));
		List<Map<String, Object>> topics = get(result, "topics");
		assertEquals(List.of("orders", "payments"), topics.stream().map(t -> t.get("name")).toList());
		assertEquals(3, topics.get(0).get("partitions"));
		assertFalse(topics.get(0).containsKey("offsetSpan"), "no counting unless asked");
		assertFalse(session.calls.contains("offsets:LATEST"));

		topics = get(ok(KafkaActions.TOPICS_LIST, Map.of("connection", "dev", "includeInternal", true)), "topics");
		assertEquals(3, topics.size());
		assertEquals(true, topics.get(0).get("internal"));

		result = ok(KafkaActions.TOPICS_LIST, Map.of("connection", "Dev", "nameLike", "ORD*", "withCounts", true));
		topics = get(result, "topics");
		assertEquals(1, topics.size());
		assertEquals(12L, topics.get(0).get("offsetSpan"));
		assertEquals(true, result.get("approximate"));

		result = ok(KafkaActions.TOPICS_LIST, Map.of("connection", "Dev", "limit", 1));
		assertEquals(1, result.get("returned"));
		assertEquals(true, result.get("truncated"));
		assertEquals(1, opened, "one session for every call");
	}

	@Test
	void describesATopicWithEachPartAnsweringOnItsOwn() {
		Map<String, Object> result = ok(KafkaActions.TOPIC_DESCRIBE, orders(Map.of()));
		List<Object> partitions = get(result, "partitions");
		assertEquals(3, partitions.size());
		assertTrue(String.valueOf(result.get("configs")).contains("retention.ms"));
		assertTrue(String.valueOf(result.get("schemaNote")).contains("no schema registry"));

		session.denied.add("config");
		result = ok(KafkaActions.TOPIC_DESCRIBE, orders(Map.of()));
		assertNull(result.get("configs"));
		assertNotNull(result.get("configsNote"));
		assertEquals(3, ((List<?>) result.get("partitions")).size(), "partitions still answer");

		var schemas = new FakeSchemas();
		schemas.subjects.put("orders-value",
				new SubjectSchema("orders-value", 12, 4, new RegisteredSchema("AVRO", "\"string\"", List.of())));
		session.schemas = schemas;
		result = ok(KafkaActions.TOPIC_DESCRIBE, orders(Map.of()));
		assertTrue(String.valueOf(result.get("schema")).contains("orders-value"), String.valueOf(result.get("schema")));
		schemas.down = true;
		result = ok(KafkaActions.TOPIC_DESCRIBE, orders(Map.of()));
		assertNull(result.get("schema"));
		assertTrue(String.valueOf(result.get("schemaNote")).contains("cannot be reached"));
	}

	@Test
	void aMissingTopicIsReportedAndNeverCreated() {
		for (String id : List.of(KafkaActions.TOPIC_DESCRIBE, KafkaActions.COUNT, KafkaActions.PEEK)) {
			String message = error(id, Map.of("connection", "Dev", "topic", "nope"));
			assertTrue(message.contains("kafka.topics.list"), message);
			assertTrue(message.toLowerCase().contains("nothing was created"), message);
		}
		assertFalse(session.topics.containsKey("nope"));
		assertEquals(0, session.readers.size(), "no consumer is opened for a topic that is not there");
	}

	@Test
	void unknownConnectionListsTheSavedOnes() {
		String message = error(KafkaActions.TOPICS_LIST, Map.of("connection", "prod"));
		assertTrue(message.contains("No saved connection 'prod'") && message.contains("Dev"), message);
	}

	// ------------------------------------------------------------------
	// Counting
	// ------------------------------------------------------------------

	@Test
	void countIsAnOffsetSpanAndSaysItIsApproximate() {
		Map<String, Object> result = ok(KafkaActions.COUNT, orders(Map.of()));
		assertEquals(12L, result.get("offsetSpan"));
		assertEquals(true, result.get("approximate"));
		assertFalse(result.containsKey("count"), "never called an exact count");
		List<Map<String, Object>> partitions = get(result, "partitions");
		assertEquals(3, partitions.size());
		assertEquals(4L, partitions.get(0).get("endOffset"));
		assertEquals(0, session.readers.size(), "counting reads no messages");

		assertEquals(4L, ok(KafkaActions.COUNT, orders(Map.of("partition", 1))).get("offsetSpan"));
		assertTrue(error(KafkaActions.COUNT, orders(Map.of("partition", 9))).contains("has no partition 9"));
	}

	@Test
	void countAfterRetentionUsesTheFirstOffsetNotZero() {
		session.expire("orders", 0, 3);
		Map<String, Object> result = ok(KafkaActions.COUNT, orders(Map.of("partition", 0)));
		assertEquals(1L, result.get("offsetSpan"));
		List<Map<String, Object>> partitions = get(result, "partitions");
		assertEquals(3L, partitions.get(0).get("beginOffset"));
	}

	@Test
	void countInATimeRangeTreatsNoMessageAfterThatTimeAsTheEnd() {
		// Orders 0..11 at 1000, 1010, ... 1110.
		Map<String, Object> result = ok(KafkaActions.COUNT, orders(Map.of("fromTime", 1060)));
		assertEquals(6L, result.get("offsetSpan"));
		assertEquals(3L, ok(KafkaActions.COUNT, orders(Map.of("fromTime", 1030, "toTime", 1060))).get("offsetSpan"));
		assertEquals(0L, ok(KafkaActions.COUNT, orders(Map.of("fromTime", 99_999))).get("offsetSpan"),
				"a null from offsetsForTime means the end, not the beginning");
		assertEquals(12L, ok(KafkaActions.COUNT, orders(Map.of("toTime", 99_999))).get("offsetSpan"));
		assertEquals(12L, ok(KafkaActions.COUNT, orders(Map.of("fromTime", "1970-01-01T00:00:01Z"))).get("offsetSpan"));
		assertTrue(error(KafkaActions.COUNT, orders(Map.of("fromTime", 2000, "toTime", 1000))).contains("before"));
		assertTrue(error(KafkaActions.COUNT, orders(Map.of("fromTime", "yesterday"))).contains("ISO-8601"));
	}

	// ------------------------------------------------------------------
	// Peeking
	// ------------------------------------------------------------------

	@Test
	void peekReturnsARecentSampleNewestFirstAndCallsItThat() {
		Map<String, Object> result = ok(KafkaActions.PEEK, orders(Map.of()));
		assertEquals("recent", result.get("mode"));
		assertEquals(12, result.get("returned"));
		assertEquals(true, result.get("complete"));
		assertEquals("order-11", keys(result).get(0));
		assertEquals("order-0", keys(result).get(11));
		assertTrue(String.valueOf(result.get("note")).contains("not a proven newest"));
		assertEquals("read_committed", result.get("isolation"));
		List<Map<String, Object>> messages = get(result, "messages");
		assertEquals(Map.of("id", 11), messages.get(0).get("value"));
		assertEquals("json", messages.get(0).get("valueEncoding"));

		assertEquals(List.of("order-11", "order-10", "order-9"), keys(ok(KafkaActions.PEEK, orders(Map.of("limit", 3)))));
		assertEquals(List.of("order-10", "order-7"),
				keys(ok(KafkaActions.PEEK, orders(Map.of("limit", 2, "partition", 1)))));
		assertEquals(0, session.openReaders());
	}

	@Test
	void peekFiltersByKeyAndByText() {
		assertEquals(List.of("order-5"), keys(ok(KafkaActions.PEEK, orders(Map.of("keyEquals", "order-5")))));
		assertEquals(List.of("order-7"), keys(ok(KafkaActions.PEEK, orders(Map.of("contains", "\"id\":7")))));
		Map<String, Object> none = ok(KafkaActions.PEEK, orders(Map.of("keyEquals", "nobody")));
		assertEquals(0, none.get("returned"));
		assertEquals(true, none.get("complete"), "the whole topic was read: there are no more matches");
	}

	@Test
	void peekFromAnOffsetReadsForwardAndNeverPassesAnotherMessageOffAsTheOneAskedFor() {
		// Partition 0 holds orders 0, 3, 6, 9 at offsets 0..3.
		Map<String, Object> result = ok(KafkaActions.PEEK, orders(Map.of("partition", 0, "offset", 1)));
		assertEquals("fromOffset", result.get("mode"));
		assertEquals(List.of("order-3", "order-6", "order-9"), keys(result));
		assertFalse(result.containsKey("requestedOffsetMissing"));

		session.compact("orders", 0, 1);
		result = ok(KafkaActions.PEEK, orders(Map.of("partition", 0, "offset", 1, "limit", 1)));
		assertEquals(List.of("order-6"), keys(result));
		assertEquals(true, result.get("requestedOffsetMissing"));
		assertTrue(String.valueOf(result.get("note")).contains("no message at offset 1"));

		result = ok(KafkaActions.PEEK, orders(Map.of("partition", 0, "offset", 4)));
		assertEquals(0, result.get("returned"));
		assertTrue(String.valueOf(result.get("note")).contains("ends at offset 4"));

		session.expire("orders", 0, 2);
		String gone = error(KafkaActions.PEEK, orders(Map.of("partition", 0, "offset", 0)));
		assertTrue(gone.contains("offset 0"), gone);

		assertTrue(error(KafkaActions.PEEK, orders(Map.of("offset", 1))).contains("needs 'partition'"));
		assertTrue(error(KafkaActions.PEEK, orders(Map.of("partition", 0, "offset", 1, "fromTime", 5))).contains("not both"));
		assertEquals(0, session.openReaders());
	}

	@Test
	void peekFromATimeReadsOldestFirst() {
		Map<String, Object> result = ok(KafkaActions.PEEK, orders(Map.of("fromTime", 1090)));
		assertEquals("fromTime", result.get("mode"));
		assertEquals(List.of("order-9", "order-10", "order-11"), keys(result));
		assertEquals(0, ok(KafkaActions.PEEK, orders(Map.of("fromTime", 99_999))).get("returned"));
	}

	@Test
	void longValuesAreCutAndSaidToBe() {
		session.topic("big", 1);
		session.produce("big", 0, "k", "x".repeat(10_000), 1L);
		Map<String, Object> result = ok(KafkaActions.PEEK, Map.of("connection", "Dev", "topic", "big", "maxValueChars", 100));
		List<Map<String, Object>> messages = get(result, "messages");
		assertEquals(100, String.valueOf(messages.get(0).get("value")).length());
		assertEquals(true, messages.get(0).get("truncated"));
		assertEquals(10_000, messages.get(0).get("valueSize"));
	}

	@Test
	void badArgumentsAreExplained() {
		assertTrue(error(KafkaActions.PEEK, orders(Map.of("limit", 5000))).contains("between 1 and 1000"));
		assertTrue(error(KafkaActions.PEEK, orders(Map.of("limit", 1.5))).contains("whole number"));
		assertTrue(error(KafkaActions.PEEK, orders(Map.of("partition", -1))).contains("negative"));
		assertTrue(error(KafkaActions.COUNT, Map.of("connection", "Dev")).contains("Missing argument 'topic'"));
		assertTrue(error(KafkaActions.TOPICS_LIST, Map.of("connection", "Dev", "withCounts", "yes")).contains("true or false"));
		assertEquals(0, session.readers.size());
	}

	// ------------------------------------------------------------------
	// Groups
	// ------------------------------------------------------------------

	@Test
	void listsGroupsAndReportsLagWithoutCallingAMissingCommitZero() {
		Map<String, Object> result = ok(KafkaActions.GROUPS_LIST, Map.of("connection", "Dev"));
		List<Map<String, Object>> groups = get(result, "groups");
		assertEquals(List.of("billing", "idle"), groups.stream().map(g -> g.get("group")).toList());
		assertEquals(1, ((List<?>) ok(KafkaActions.GROUPS_LIST, Map.of("connection", "Dev", "nameLike", "bill*"))
				.get("groups")).size());

		result = ok(KafkaActions.GROUP_LAG, Map.of("connection", "Dev", "group", "billing"));
		assertEquals("Stable", result.get("state"));
		assertEquals(2L, result.get("totalLag"));
		List<Map<String, Object>> offsets = get(result, "offsets");
		assertEquals(3, offsets.size());
		assertEquals(2L, offsets.get(0).get("lag"));
		assertEquals(0L, offsets.get(1).get("lag"));
		assertNull(offsets.get(2).get("committed"));
		assertNull(offsets.get(2).get("lag"), "no commit yet is not a lag of zero");

		assertEquals(0, ((List<?>) ok(KafkaActions.GROUP_LAG, Map.of("connection", "Dev", "group", "billing", "topic",
				"payments")).get("offsets")).size());
		assertNotNull(error(KafkaActions.GROUP_LAG, Map.of("connection", "Dev", "group", "nobody")));
		session.denied.add("groups");
		assertTrue(error(KafkaActions.GROUPS_LIST, Map.of("connection", "Dev")).startsWith("Dev: "));
		assertFalse(session.closed, "a missing permission is not a refused login");
	}

	// ------------------------------------------------------------------
	// Secrets, failures and cancelling
	// ------------------------------------------------------------------

	@Test
	void storedSecretsAreUsedAndNeverPrompted() {
		var secured = new ConnectionProfileStore(context.settings).add(KafkaConnectionProfile.builder().name("Secured")
				.bootstrapServers("b:9093").securityProtocol(SecurityProtocol.SASL_SSL)
				.saslMechanism(SaslMechanism.SCRAM_SHA_256).username("app").build());
		context.credentials.secrets.put(secured.getId(), "pw");
		Map<String, Object> result = ok(KafkaActions.TOPICS_LIST, Map.of("connection", "Secured"));
		assertEquals("pw", secretsSeen.getLast().main());
		assertFalse(String.valueOf(result).contains("pw\""));
	}

	@Test
	void aMissingSecretWithNoDisplayFailsAndSaysWhy() {
		new ConnectionProfileStore(context.settings).add(KafkaConnectionProfile.builder().name("Secured")
				.bootstrapServers("b:9093").securityProtocol(SecurityProtocol.SASL_SSL).username("app").build());
		String message = error(KafkaActions.TOPICS_LIST, Map.of("connection", "Secured"));
		assertTrue(message.contains("Remember"), message);
		assertEquals(0, opened);
	}

	@Test
	void refusedCredentialsDropTheSession() {
		ok(KafkaActions.TOPICS_LIST, Map.of("connection", "Dev"));
		session.failure = new SaslAuthenticationException("Authentication failed during authentication");
		String message = error(KafkaActions.TOPICS_LIST, Map.of("connection", "Dev"));
		assertTrue(message.startsWith("Dev: "), message);
		assertTrue(session.closed, "the refused session is closed so the next call connects afresh");
	}

	@Test
	void anAlreadyCancelledCallDoesNothing() {
		var callback = new RecordingCallback();
		callback.cancelled.set(true);
		plugin.act(null, KafkaActions.PEEK, List.of(), null, new HashMap<>(orders(Map.of())), callback);
		assertEquals("Cancelled.", callback.error);
		assertEquals(0, session.readers.size());
	}

	/** A broker that stops answering: Cancel ends the call quickly, and the reader is still closed by its own thread. */
	@Test
	void cancellingAStuckReadEndsItAndClosesTheReader() throws Exception {
		var callback = new RecordingCallback();
		session.silent = true;
		session.beforePoll = () -> callback.cancelled.set(true);
		long started = System.nanoTime();
		plugin.act(null, KafkaActions.PEEK, List.of(), null, new HashMap<>(orders(Map.of())), callback);
		assertTrue((System.nanoTime() - started) / 1_000_000 < 5_000, "cancel is answered at once");
		assertTrue("Cancelled.".equals(callback.error)
				|| callback.result != null && Boolean.FALSE.equals(callback.result.get("complete")),
				"either refused as cancelled or returned as an incomplete sample");
		for (int i = 0; i < 100 && session.openReaders() > 0; i++) {
			Thread.sleep(20);
		}
		assertEquals(0, session.openReaders());
		FakeSession.FakeReader reader = session.readers.get(0);
		assertEquals(reader.owner, reader.closedBy);
	}

	@Test
	void aSilentBrokerIsReportedAsATimeLimitNotAsAnEmptyTopic() {
		// Not run to the real 30 s budget: the sample ends when the caller's limit does.
		var callback = new RecordingCallback();
		session.silent = true;
		var polls = new int[1];
		session.beforePoll = () -> {
			if (++polls[0] > 3) {
				callback.cancelled.set(true);
			}
		};
		plugin.act(null, KafkaActions.PEEK, List.of(), null, new HashMap<>(orders(Map.of())), callback);
		if (callback.result != null) {
			assertEquals(false, callback.result.get("complete"));
			assertNotNull(callback.result.get("endedBy"));
		} else {
			assertEquals("Cancelled.", callback.error);
		}
	}
}
