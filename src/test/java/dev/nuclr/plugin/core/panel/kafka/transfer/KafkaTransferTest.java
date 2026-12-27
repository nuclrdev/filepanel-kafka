package dev.nuclr.plugin.core.panel.kafka.transfer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import dev.nuclr.plugin.core.panel.kafka.KafkaFilePanelPlugin;
import dev.nuclr.plugin.core.panel.kafka.PluginIds;
import dev.nuclr.plugin.core.panel.kafka.connection.ConnectionProfileStore;
import dev.nuclr.plugin.core.panel.kafka.connection.KafkaConnectionProfile;
import dev.nuclr.plugin.core.panel.kafka.connection.RegistryAuth;
import dev.nuclr.plugin.core.panel.kafka.connection.SaslMechanism;
import dev.nuclr.plugin.core.panel.kafka.connection.SecurityProtocol;
import dev.nuclr.plugin.core.panel.kafka.support.FakeContext;

class KafkaTransferTest {

	private final FakeContext context = new FakeContext();
	private final ConnectionProfileStore store = new ConnectionProfileStore(context.settings);
	private final KafkaFilePanelPlugin plugin = new KafkaFilePanelPlugin();

	KafkaTransferTest() {
		plugin.preinit(context);
	}

	/** One action through the plugin's act, as Commander sends it. */
	private Map<String, Object> act(String action, Map<String, Object> input) {
		var data = new HashMap<String, Object>(input);
		data.put("transfer.protocol", 1);
		if (!action.equals(KafkaTransfer.Describe)) {
			data.putIfAbsent("type", "connections");
		}
		plugin.act(null, action, List.of(), null, data, null);
		return data;
	}

	@SuppressWarnings("unchecked")
	private List<Map<String, Object>> rows() {
		return (List<Map<String, Object>>) act(KafkaTransfer.Snapshot, Map.of()).get("rows");
	}

	private static KafkaConnectionProfile.KafkaConnectionProfileBuilder full() {
		return KafkaConnectionProfile.builder().name("prod").bootstrapServers("b1:9093,b2:9093")
				.securityProtocol(SecurityProtocol.SASL_SSL).saslMechanism(SaslMechanism.OAUTHBEARER).username("client-id")
				.oauthTokenEndpoint("https://login.example.com/token").oauthScope("kafka").tlsCaFile("/certs/ca.pem")
				.tlsCertificateFile("/keys/client.p12").tlsAllowInvalidHostnames(true).showUncommitted(true)
				.registryUrl("https://registry.example.com").registryAuth(RegistryAuth.BASIC).registryUsername("reg");
	}

	@Test
	void describeDeclaresTheConnectionsCategoryWithEveryFieldTagged() {
		var data = act(KafkaTransfer.Describe, Map.of());

		@SuppressWarnings("unchecked")
		var providers = (List<Map<String, Object>>) data.get("transfer.providers");
		assertEquals(1, providers.size());
		var provider = providers.getFirst();
		assertEquals("connections", provider.get("type"));
		assertEquals(1, provider.get("version"));
		assertEquals("Kafka", provider.get("title"));
		var kinds = new HashMap<String, Object>();
		var suffixes = new HashMap<String, Object>();
		for (Object field : (List<?>) provider.get("fields")) {
			var map = (Map<?, ?>) field;
			String name = (String) map.get("name");
			assertTrue(name.matches("[A-Za-z][A-Za-z0-9_.-]{0,63}"), name);
			kinds.put(name, map.get("kind"));
			suffixes.put(name, map.get("credentialSuffix"));
		}
		// Anything that decides where a secret is sent, or whether it is protected on the way.
		for (String routing : List.of("bootstrapServers", "securityProtocol", "oauthTokenEndpoint",
				"tlsAllowInvalidHostnames", "registryUrl")) {
			assertEquals("ROUTING", kinds.get(routing), routing);
		}
		assertEquals("PRIVATE_KEY_PATH", kinds.get("tlsCertificateFile"));
		assertEquals("PATH", kinds.get("tlsCaFile"));
		assertEquals("PLAIN", kinds.get("username"));
		assertEquals("SECRET", kinds.get("password"));
		assertEquals("", suffixes.get("password"));
		assertEquals(":tls", suffixes.get("tlsPassword"));
		assertEquals(":registry", suffixes.get("registryPassword"));
		for (var entry : kinds.entrySet()) {
			assertEquals("SECRET".equals(entry.getValue()), suffixes.get(entry.getKey()) != null, entry.getKey());
		}
	}

	@Test
	void aSnapshotNeverCarriesASecret() {
		store.add(full().id("a").registryUrl("https://reg:hunter2@registry.example.com/").build());
		context.credentials.secrets.put("a", "client-secret");
		context.credentials.secrets.put("a:registry", "reg-secret");

		var row = rows().getFirst();

		assertEquals("a", row.get("rowId"));
		assertEquals("prod", row.get("label"));
		assertEquals(true, row.get("hasSecrets"));
		var fields = (Map<?, ?>) row.get("fields");
		assertEquals("b1:9093,b2:9093", fields.get("bootstrapServers"));
		assertEquals("SASL_SSL", fields.get("securityProtocol"));
		assertEquals("OAUTHBEARER", fields.get("saslMechanism"));
		assertEquals("https://registry.example.com", fields.get("registryUrl"), "a login in the URL is not exported");
		assertEquals("true", fields.get("tlsAllowInvalidHostnames"));
		assertEquals("true", fields.get("showUncommitted"));
		String all = fields.toString();
		assertFalse(all.contains("hunter2"));
		assertFalse(all.contains("client-secret"));
		assertFalse(all.contains("reg-secret"));
		for (Object value : fields.values()) {
			assertTrue(value instanceof String, "every value is a string");
		}
	}

	@Test
	void readSecretsGivesEveryStoredSecretUnderItsField() {
		store.add(KafkaConnectionProfile.builder().id("a").name("shop").bootstrapServers("b:9092").build());
		context.credentials.secrets.put("a", "sasl-password");
		context.credentials.secrets.put("a:tls", "cert-password");
		context.credentials.secrets.put("a:registry", "registry-password");
		rows();

		var secrets = (Map<?, ?>) act(KafkaTransfer.ReadSecrets, Map.of("rowId", "a")).get("secrets");

		assertEquals(Map.of("password", "sasl-password", "tlsPassword", "cert-password", "registryPassword",
				"registry-password"), secrets);
		assertEquals(Map.of(), act(KafkaTransfer.ReadSecrets, Map.of("rowId", "unknown")).get("secrets"));
	}

	@Test
	void anEntryWithoutAnIdIsStillExportable() {
		context.settings.putRaw(PluginIds.PLUGIN_ID, "profiles.json", "[{\"name\":\"legacy\"}]");

		var row = rows().getFirst();

		assertEquals("#1", row.get("rowId"));
		assertEquals(false, row.get("hasSecrets"));
		assertEquals(Map.of(), act(KafkaTransfer.ReadSecrets, Map.of("rowId", "#1")).get("secrets"));
	}

	@Test
	void findEmbeddedSecretsNamesARegistryUrlWithALogin() {
		assertEquals(List.of("registryUrl"), embedded(Map.of("registryUrl", "https://u:p@registry.example.com")));
		assertEquals(List.of(), embedded(Map.of("registryUrl", "https://registry.example.com/",
				"bootstrapServers", "b:9092")));
		assertEquals(List.of(), embedded(Map.of()));
	}

	private List<?> embedded(Map<String, String> fields) {
		return (List<?>) act(KafkaTransfer.FindEmbeddedSecrets, Map.of("fields", fields)).get("fieldNames");
	}

	@Test
	void applyAppendsUnderTheGivenIdsAndKeepsTheRest() {
		store.add(KafkaConnectionProfile.builder().id("existing").name("local").bootstrapServers("localhost:9092").build());

		var crafted = new HashMap<String, String>();
		crafted.put("name", "prod");
		crafted.put("bootstrapServers", "b1:9093");
		crafted.put("securityProtocol", "SASL_SSL");
		crafted.put("saslMechanism", "SCRAM_SHA_512");
		crafted.put("username", "app");
		crafted.put("tlsCertificateFile", "/elsewhere/client.p12");
		crafted.put("tlsCaFile", "/certs/ca.pem");
		crafted.put("tlsAllowInvalidHostnames", "true");
		crafted.put("showUncommitted", "true");
		crafted.put("registryUrl", "https://reg:crafted@registry.example.com/");
		crafted.put("registryAuth", "BEARER");
		act(KafkaTransfer.Apply, Map.of("items", List.of(
				item("new-1", crafted, Map.of("tlsCertificateFile", "/keys/client.p12")),
				item("new-2", Map.of("bootstrapServers", "other:9092", "securityProtocol", "nonsense"), Map.of()))));

		assertEquals(List.of("existing", "new-1", "new-2"),
				store.loadAll().stream().map(KafkaConnectionProfile::getId).toList());
		var prod = store.findById("new-1");
		assertEquals("b1:9093", prod.getBootstrapServers());
		assertEquals(SecurityProtocol.SASL_SSL, prod.getSecurityProtocol());
		assertEquals(SaslMechanism.SCRAM_SHA_512, prod.getSaslMechanism());
		assertEquals("app", prod.getUsername());
		assertEquals("/keys/client.p12", prod.getTlsCertificateFile(), "the key file is where the import put it");
		assertEquals("/certs/ca.pem", prod.getTlsCaFile());
		assertTrue(prod.isTlsAllowInvalidHostnames());
		assertTrue(prod.isShowUncommitted());
		assertEquals("https://registry.example.com", prod.getRegistryUrl(), "a crafted file cannot put a password back");
		assertEquals(RegistryAuth.BEARER, prod.getRegistryAuth());
		var other = store.findById("new-2");
		assertEquals("Imported connection", other.getName());
		assertEquals(SecurityProtocol.PLAINTEXT, other.effectiveProtocol());
		assertNull(other.getRegistryUrl());
		assertTrue(context.credentials.secrets.isEmpty(), "apply never writes the keychain");
	}

	@Test
	void whatIsExportedComesBackTheSame() {
		store.add(full().id("a").build());
		@SuppressWarnings("unchecked")
		var fields = (Map<String, String>) rows().getFirst().get("fields");

		act(KafkaTransfer.Apply, Map.of("items", List.of(item("b", fields, Map.of()))));

		assertEquals(full().id("b").build(), store.findById("b"));
	}

	@Test
	void applyOverAnUnreadableStoreThrowsAndChangesNothing() {
		context.settings.putRaw(PluginIds.PLUGIN_ID, "profiles.json", "{not json");

		assertThrows(IllegalStateException.class,
				() -> act(KafkaTransfer.Apply, Map.of("items", List.of(item("n", Map.of("name", "x"), Map.of())))));
		assertEquals("{not json", context.settings.get(PluginIds.PLUGIN_ID, "profiles.json"));
		assertThrows(IllegalStateException.class, () -> act(KafkaTransfer.Remove, Map.of("ids", List.of("n"))));
		assertEquals("{not json", context.settings.get(PluginIds.PLUGIN_ID, "profiles.json"));
	}

	@Test
	void aFailedWriteThrowsInsteadOfBeingSwallowed() {
		store.add(KafkaConnectionProfile.builder().id("existing").name("local").build());
		context.settings.failWrites = true;

		assertThrows(IllegalStateException.class,
				() -> act(KafkaTransfer.Apply, Map.of("items", List.of(item("n", Map.of("name", "x"), Map.of())))));
		assertThrows(IllegalStateException.class, () -> act(KafkaTransfer.Remove, Map.of("ids", List.of("existing"))));
		context.settings.failWrites = false;
		assertEquals(List.of("existing"), store.loadAll().stream().map(KafkaConnectionProfile::getId).toList());
	}

	@Test
	void removeDeletesOnlyTheGivenIds() {
		store.add(KafkaConnectionProfile.builder().id("keep").name("a").build());
		store.add(KafkaConnectionProfile.builder().id("drop").name("b").build());

		act(KafkaTransfer.Remove, Map.of("ids", List.of("drop", "unknown")));

		assertEquals(List.of("keep"), store.loadAll().stream().map(KafkaConnectionProfile::getId).toList());
	}

	@Test
	void anotherProtocolVersionOrCategoryIsNotAnswered() {
		var data = new HashMap<String, Object>();
		data.put("transfer.protocol", 2);
		plugin.act(null, KafkaTransfer.Describe, List.of(), null, data, null);
		assertFalse(data.containsKey("transfer.providers"));

		var other = act(KafkaTransfer.Snapshot, Map.of("type", "profiles"));
		assertFalse(other.containsKey("rows"));
	}

	@Test
	void everyExportedFieldIsDeclaredAndNotSecret() {
		var exported = new ArrayList<>(KafkaTransfer.fields(full().build()).keySet());
		assertTrue(KafkaTransfer.plainFieldNames().containsAll(exported), exported.toString());
		assertEquals(KafkaTransfer.plainFieldNames().size(), exported.size(), "every plain field is exported");
	}

	private static Map<String, Object> item(String id, Map<String, String> fields, Map<String, String> keyFiles) {
		return Map.of("newId", id, "fields", fields, "keyFiles", keyFiles);
	}
}
