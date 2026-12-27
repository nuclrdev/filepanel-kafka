package dev.nuclr.plugin.core.panel.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import dev.nuclr.platform.plugin.NuclrResource;
import dev.nuclr.plugin.core.panel.kafka.connection.ClientConfig;
import dev.nuclr.plugin.core.panel.kafka.connection.ConnectionProfileStore;
import dev.nuclr.plugin.core.panel.kafka.connection.CredentialStore;
import dev.nuclr.plugin.core.panel.kafka.connection.KafkaConnectionProfile;
import dev.nuclr.plugin.core.panel.kafka.connection.SaslMechanism;
import dev.nuclr.plugin.core.panel.kafka.connection.SecurityProtocol;
import dev.nuclr.plugin.core.panel.kafka.registry.SchemaSource.RegisteredSchema;
import dev.nuclr.plugin.core.panel.kafka.registry.SchemaSource.SubjectSchema;
import dev.nuclr.plugin.core.panel.kafka.resource.KafkaResource;
import dev.nuclr.plugin.core.panel.kafka.resource.ResourceKind;
import dev.nuclr.plugin.core.panel.kafka.support.FakeContext;
import dev.nuclr.plugin.core.panel.kafka.support.FakeSession;
import dev.nuclr.plugin.core.panel.kafka.support.FakeSession.FakeSchemas;

class KafkaFilePanelPluginTest {

	private FakeSession session;
	private FakeContext context;
	private KafkaFilePanelPlugin plugin;
	private final List<ClientConfig.Secrets> secretsSeen = new ArrayList<>();
	private int opened;

	@BeforeEach
	void setUp() {
		session = FakeSession.sample();
		context = new FakeContext();
		plugin = new KafkaFilePanelPlugin((profile, secrets) -> {
			opened++;
			secretsSeen.add(secrets);
			return session;
		});
		plugin.preinit(context);
		plugin.init();
	}

	@AfterEach
	void tearDown() {
		plugin.unload();
	}

	private KafkaConnectionProfile saveProfile() {
		return new ConnectionProfileStore(context.settings)
				.add(KafkaConnectionProfile.builder().name("Dev").bootstrapServers("localhost:9092").build());
	}

	private List<NuclrResource> open(NuclrResource resource) {
		return plugin.openResource(resource, new AtomicBoolean()).getEntries();
	}

	private static List<String> names(List<NuclrResource> entries) {
		return entries.stream().map(NuclrResource::getName).toList();
	}

	private static KafkaResource named(List<NuclrResource> entries, String name) {
		return (KafkaResource) entries.stream().filter(e -> e.getName().equals(name)).findFirst()
				.orElseThrow(() -> new AssertionError(name + " not in " + names(entries)));
	}

	private static String text(NuclrResource resource) throws Exception {
		try (InputStream in = resource.openInputStream()) {
			return new String(in.readAllBytes(), StandardCharsets.UTF_8);
		}
	}

	@Test
	void walksFromTheRootToAMessage() throws Exception {
		KafkaConnectionProfile profile = saveProfile();
		List<NuclrResource> root = open(KafkaResource.explorerRoot());
		KafkaResource connection = named(root, "Dev");
		assertEquals("localhost:9092", connection.getMetadata().get("Servers"));

		List<NuclrResource> inside = open(connection);
		assertEquals(List.of("..", "topics", "groups", "_cluster.json"), names(inside));
		assertTrue(text(named(inside, "_cluster.json")).contains("fake-cluster"));

		List<NuclrResource> topics = open(named(inside, "topics"));
		assertEquals(List.of("..", "orders", "payments"), names(topics), "internal topics are not listed");
		assertEquals("3", named(topics, "orders").getMetadata().get("Partitions"));
		assertEquals("Dev / topics", plugin.getCurrentLocationDisplayText());

		List<NuclrResource> orders = open(named(topics, "orders"));
		assertEquals(List.of("..", "messages", "_partitions.json", "_config.json", "_consumers.json"), names(orders),
				"no schema file without a registry");
		assertEquals(ResourceKind.MESSAGES, named(orders, "messages").getKind());

		List<NuclrResource> messages = open(named(orders, "messages"));
		assertEquals("Dev / topics / orders / messages", plugin.getCurrentLocationDisplayText());
		assertEquals(13, messages.size(), "the parent entry and all twelve messages, no limit marker");
		KafkaResource newest = (KafkaResource) messages.get(1);
		assertEquals("2-3.json", newest.getName(), "newest first: order 11 is partition 2, offset 3");
		assertEquals("2", newest.getMetadata().get("Partition"));
		assertEquals("3", newest.getMetadata().get("Offset"));
		assertEquals("order-11", newest.getMetadata().get("Key"));
		assertEquals("1970-01-01T00:00:01.110Z", newest.getMetadata().get("Timestamp"));
		String json = text(newest);
		assertTrue(json.contains("\"offset\" : 3") && json.contains("\"id\" : 11"), json);
		assertNull(newest.getPath(), "remote resources carry no local path");
		assertEquals(profile.getId(), newest.getProfileId());
		assertEquals("0-0.json", messages.getLast().getName(), "oldest last");
		assertEquals(1, opened, "one session for the whole walk");
	}

	/** Entering folders asks the broker for as little as possible; files ask when they are opened. */
	@Test
	void filesAreLookedUpOnlyWhenOpened() throws Exception {
		KafkaConnectionProfile profile = saveProfile();
		open(KafkaResource.connection(profile));
		assertEquals(List.of("cluster"), session.calls, "connecting is the only call for a connection folder");
		open(KafkaResource.topics(profile.getId()));
		assertEquals(List.of("cluster", "topics"), session.calls, "names only: no offsets for a topic list");
		List<NuclrResource> orders = open(KafkaResource.topic(profile.getId(), "orders"));
		assertEquals(List.of("cluster", "topics"), session.calls, "a topic folder costs nothing");

		assertTrue(text(named(orders, "_config.json")).contains("retention.ms"));
		assertEquals("config:orders", session.calls.getLast());
		int before = session.calls.size();
		text(named(orders, "_config.json"));
		assertEquals(before, session.calls.size(), "a file is looked up once");
	}

	/** A user who may read topics but not describe configs, groups or the cluster still browses messages. */
	@Test
	void refusedLookupsBecomeFilesThatSaySoAndNeverBreakAFolder() throws Exception {
		KafkaConnectionProfile profile = saveProfile();
		open(KafkaResource.connection(profile));
		session.denied.addAll(List.of("config", "groups", "committed", "cluster"));

		List<NuclrResource> inside = open(KafkaResource.connection(profile));
		assertEquals(List.of("..", "topics", "groups", "_cluster.json"), names(inside));
		assertTrue(text(named(inside, "_cluster.json")).contains("\"error\""));

		List<NuclrResource> orders = open(KafkaResource.topic(profile.getId(), "orders"));
		assertEquals(5, orders.size());
		String config = text(named(orders, "_config.json"));
		assertTrue(config.contains("\"error\""), config);
		assertTrue(text(named(orders, "_consumers.json")).contains("\"error\""));
		assertTrue(text(named(orders, "_partitions.json")).contains("\"partitions\""), "the rest still works");
		assertEquals(13, open(named(orders, "messages")).size());

		// The groups folder itself cannot be listed: it comes back empty, the session stays.
		assertTrue(open(KafkaResource.groups(profile.getId())).isEmpty());
		assertFalse(session.closed);
	}

	@Test
	void theSchemaFileAppearsWithARegistryAndShowsTheSubject() throws Exception {
		var schemas = new FakeSchemas();
		schemas.subjects.put("orders-value",
				new SubjectSchema("orders-value", 12, 4, new RegisteredSchema("AVRO", "\"string\"", List.of())));
		session.schemas = schemas;
		KafkaConnectionProfile profile = new ConnectionProfileStore(context.settings).add(KafkaConnectionProfile.builder()
				.name("Dev").bootstrapServers("localhost:9092").registryUrl("http://localhost:8081").build());

		List<NuclrResource> orders = open(KafkaResource.topic(profile.getId(), "orders"));
		assertEquals("_schema.json", orders.getLast().getName());
		assertEquals(0, schemas.requests, "nothing is asked until the file is opened");
		String schema = text(orders.getLast());
		assertTrue(schema.contains("orders-value") && schema.contains("AVRO"), schema);

		schemas.down = true;
		List<NuclrResource> again = open(KafkaResource.topic(profile.getId(), "orders"));
		assertTrue(text(again.getLast()).contains("cannot be reached"), "an outage is a file that says so");
		assertEquals(13, open(named(again, "messages")).size(), "and messages still list");
	}

	@Test
	void groupsAreFilesWithStateAndLag() throws Exception {
		KafkaConnectionProfile profile = saveProfile();
		List<NuclrResource> groups = open(KafkaResource.groups(profile.getId()));
		assertEquals(List.of("..", "billing.json", "idle.json"), names(groups));
		assertEquals("Stable", named(groups, "billing.json").getMetadata().get("State"));
		assertFalse(session.calls.contains("group:billing"), "a group is described when its file is opened");
		String billing = text(named(groups, "billing.json"));
		assertTrue(billing.contains("\"totalLag\" : 2"), billing);
		assertTrue(billing.contains("\"committed\" : null"), "no commit yet is not a lag of zero: " + billing);
	}

	/** Each read opens one reader and closes it on the thread that opened it. */
	@Test
	void everyReaderIsClosedByItsOwnThread() {
		KafkaConnectionProfile profile = saveProfile();
		open(KafkaResource.messages(profile.getId(), "orders"));
		open(KafkaResource.messages(profile.getId(), "payments"));
		assertEquals(2, session.readers.size());
		assertEquals(0, session.openReaders());
		for (FakeSession.FakeReader reader : session.readers) {
			assertSame(reader.owner, reader.closedBy);
		}
	}

	/** The file named 0-1.json is that message, even after the broker has dropped it. */
	@Test
	void aListedMessageKeepsItsIdentityAfterCompaction() throws Exception {
		KafkaConnectionProfile profile = saveProfile();
		List<NuclrResource> messages = open(KafkaResource.messages(profile.getId(), "orders"));
		KafkaResource row = named(messages, "0-1.json");
		session.compact("orders", 0, 1);
		session.expire("orders", 0, 3);
		int calls = session.calls.size();
		String json = text(row);
		assertTrue(json.contains("\"partition\" : 0") && json.contains("\"offset\" : 1,") && json.contains("\"id\" : 3"), json);
		assertEquals(calls, session.calls.size(), "opening it reads nothing more");
		assertFalse(names(open(KafkaResource.messages(profile.getId(), "orders"))).contains("0-1.json"));
	}

	@Test
	void aLargeTopicShowsASampleAndSaysSo() {
		KafkaConnectionProfile profile = saveProfile();
		session.topic("events", 2);
		for (int i = 0; i < KafkaFilePanelPlugin.MESSAGE_CAP + 100; i++) {
			session.produce("events", i % 2, "k" + i, "v" + i, 10_000L + i);
		}
		List<NuclrResource> messages = open(KafkaResource.messages(profile.getId(), "events"));
		assertEquals(KafkaFilePanelPlugin.MESSAGE_CAP + 2, messages.size());
		NuclrResource marker = messages.getLast();
		assertFalse(marker.isReadable());
		assertTrue(marker.getName().contains("500") && marker.getName().contains("600"), marker.getName());
		assertEquals("1-299.json", messages.get(1).getName(), "the newest message leads");
	}

	@Test
	void anEmptyTopicAndAMissingOneListNothing() {
		KafkaConnectionProfile profile = saveProfile();
		session.topic("empty", 2);
		assertEquals(List.of(".."), names(open(KafkaResource.messages(profile.getId(), "empty"))));
		assertTrue(open(KafkaResource.messages(profile.getId(), "nope")).isEmpty());
		assertFalse(session.topics.containsKey("nope"), "looking at a missing topic does not create it");
		assertEquals(0, session.openReaders());
	}

	@Test
	void aCancelledListingStopsAndClosesItsReader() {
		KafkaConnectionProfile profile = saveProfile();
		var cancelled = new AtomicBoolean();
		session.silent = true;
		session.beforePoll = () -> cancelled.set(true);
		long started = System.nanoTime();
		List<NuclrResource> messages = plugin.openResource(KafkaResource.messages(profile.getId(), "orders"), cancelled)
				.getEntries();
		assertTrue((System.nanoTime() - started) / 1_000_000 < 5_000);
		assertEquals("..", messages.get(0).getName());
		assertFalse(messages.getLast().isReadable(), "a partial sample is marked");
		assertEquals(0, session.openReaders());
	}

	@Test
	void storedSecretsAreUsedForTheSessionAndTheRegistry() {
		KafkaConnectionProfile profile = new ConnectionProfileStore(context.settings).add(KafkaConnectionProfile.builder()
				.name("Secured").bootstrapServers("b:9093").securityProtocol(SecurityProtocol.SASL_SSL)
				.saslMechanism(SaslMechanism.SCRAM_SHA_512).username("app").tlsCertificateFile("client.p12")
				.registryUrl("https://r").registryAuth(dev.nuclr.plugin.core.panel.kafka.connection.RegistryAuth.BASIC)
				.registryUsername("ru").build());
		context.credentials.secrets.put(profile.getId(), "pw");
		context.credentials.secrets.put(CredentialStore.tlsKey(profile.getId()), "cert");
		context.credentials.secrets.put(CredentialStore.registryKey(profile.getId()), "reg");
		assertEquals(4, open(KafkaResource.connection(profile)).size());
		assertEquals(new ClientConfig.Secrets("pw", "cert", "reg"), secretsSeen.getLast());
	}

	@Test
	void aMissingSecretWithNoDisplayListsNothingAndConnectsToNothing() {
		KafkaConnectionProfile profile = new ConnectionProfileStore(context.settings).add(KafkaConnectionProfile.builder()
				.name("Secured").bootstrapServers("b:9093").securityProtocol(SecurityProtocol.SASL_SSL).username("app")
				.build());
		assertTrue(open(KafkaResource.connection(profile)).isEmpty());
		assertEquals(0, opened);
	}

	@Test
	void aRefusedLoginLeavesAnEmptyListingAndNoSession() {
		KafkaConnectionProfile profile = saveProfile();
		session.failure = new SaslAuthenticationException("Authentication failed");
		assertTrue(open(KafkaResource.connection(profile)).isEmpty());
		assertTrue(session.closed, "a session that could not describe the cluster is closed, not kept");

		// And one refused later, mid-browse, is dropped so the next folder connects afresh.
		session.failure = null;
		session.closed = false;
		assertEquals(4, open(KafkaResource.connection(profile)).size());
		session.failure = new SaslAuthenticationException("Authentication failed");
		assertTrue(open(KafkaResource.topics(profile.getId())).isEmpty());
		assertTrue(session.closed);
	}

	@Test
	void deletingAConnectionForgetsItsSecrets() {
		KafkaConnectionProfile profile = saveProfile();
		context.credentials.secrets.put(profile.getId(), "pw");
		context.credentials.secrets.put(CredentialStore.tlsKey(profile.getId()), "cert");
		context.credentials.secrets.put(CredentialStore.registryKey(profile.getId()), "reg");
		plugin.deleteConnections(List.of(profile.getId()));
		assertTrue(context.credentials.secrets.isEmpty());
		assertTrue(open(KafkaResource.explorerRoot()).isEmpty());
	}

	@Test
	void menusOfferNewEditDeleteOnConnectionsAndOnlyCopyOnContent() {
		KafkaConnectionProfile profile = saveProfile();
		open(KafkaResource.explorerRoot());
		var connectionMenu = plugin.menuItems(KafkaResource.connection(profile)).stream().map(m -> m.getName()).toList();
		assertTrue(connectionMenu.containsAll(List.of("New", "Edit", "Delete")), connectionMenu.toString());

		List<NuclrResource> messages = open(KafkaResource.messages(profile.getId(), "orders"));
		var messageMenu = plugin.menuItems(messages.get(1)).stream().map(m -> m.getName()).toList();
		assertTrue(messageMenu.contains("Copy"), messageMenu.toString());
		for (String write : List.of("New", "Edit", "Delete")) {
			assertFalse(messageMenu.contains(write), "cluster content is read-only: " + messageMenu);
		}
		assertTrue(plugin.contextMenuItems(messages.get(1), List.of()).isEmpty());
		assertNotEquals(plugin.uuid(), new KafkaFilePanelPlugin().uuid(), "every instance has its own uuid");
	}

	@Test
	void groupFileNamesStaySafeAndDistinct() {
		assertEquals("billing.json", KafkaResource.groupFileName("billing"));
		assertTrue(KafkaResource.groupFileName("a/b").matches("a_b~[0-9a-f]{8}\\.json"), KafkaResource.groupFileName("a/b"));
		assertNotEquals(KafkaResource.groupFileName("a/b"), KafkaResource.groupFileName("a:b"));
		assertEquals("3-1042.json", KafkaResource.messageFileName(3, 1042));
	}
}
