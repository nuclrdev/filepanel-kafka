/*

	Copyright 2026 Sergio, Nuclr (https://nuclr.dev)

	Licensed under the Apache License, Version 2.0 (the "License");
	you may not use this file except in compliance with the License.
	You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

	Unless required by applicable law or agreed to in writing, software
	distributed under the License is distributed on an "AS IS" BASIS,
	WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
	See the License for the specific language governing permissions and
	limitations under the License.

*/
package dev.nuclr.plugin.core.panel.kafka.transfer;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import dev.nuclr.plugin.core.panel.kafka.connection.ConnectionProfileStore;
import dev.nuclr.plugin.core.panel.kafka.connection.CredentialStore;
import dev.nuclr.plugin.core.panel.kafka.connection.KafkaConnectionProfile;
import dev.nuclr.plugin.core.panel.kafka.connection.RegistryAuth;
import dev.nuclr.plugin.core.panel.kafka.connection.SaslMechanism;
import dev.nuclr.plugin.core.panel.kafka.connection.SecurityProtocol;
import dev.nuclr.plugin.core.panel.kafka.registry.HttpSchemaRegistry;
import lombok.extern.slf4j.Slf4j;

/**
 * This plugin's side of Commander's Configs - Export / Import, spoken over {@code act}
 * with plain maps (Commander's {@code TransferProtocol}). Saved connections are the
 * {@code connections} category.
 *
 * <p>Secrets never travel inside an ordinary field. The one place a password could hide
 * is a {@code user:password@} in the schema registry URL; it is taken out in a snapshot
 * and again on apply, so a crafted file cannot put one into {@code settings.json}. The
 * SASL password, the client certificate password and the registry password are only
 * read on request. Apply never writes the keychain.
 *
 * <p>Called off the EDT, on the instance Commander keeps for actions.
 */
@Slf4j
public final class KafkaTransfer {

	public static final String Describe = "transfer.describe";
	public static final String Snapshot = "transfer.snapshot";
	public static final String ReadSecrets = "transfer.readSecrets";
	public static final String FindEmbeddedSecrets = "transfer.findEmbeddedSecrets";
	public static final String Apply = "transfer.apply";
	public static final String Remove = "transfer.remove";

	static final int ProtocolVersion = 1;
	static final String Type = "connections";
	static final int SectionVersion = 1;

	// Field names, as they appear in the export file.
	static final String Name = "name";
	static final String BootstrapServers = "bootstrapServers";
	static final String SecurityProtocolField = "securityProtocol";
	static final String SaslMechanismField = "saslMechanism";
	static final String Username = "username";
	static final String OauthTokenEndpoint = "oauthTokenEndpoint";
	static final String OauthScope = "oauthScope";
	static final String TlsCaFile = "tlsCaFile";
	static final String TlsCertificateFile = "tlsCertificateFile";
	static final String TlsAllowInvalidHostnames = "tlsAllowInvalidHostnames";
	static final String ShowUncommitted = "showUncommitted";
	static final String RegistryUrl = "registryUrl";
	static final String RegistryAuthField = "registryAuth";
	static final String RegistryUsername = "registryUsername";
	static final String Password = "password";
	static final String TlsPassword = "tlsPassword";
	static final String RegistryPassword = "registryPassword";

	private final ConnectionProfileStore profiles;
	private final CredentialStore credentials;

	/** The rows of the last snapshot by row id, so an export reads secrets for exactly those. */
	private Map<String, KafkaConnectionProfile> lastSnapshot = Map.of();

	public KafkaTransfer(ConnectionProfileStore profiles, CredentialStore credentials) {
		this.profiles = profiles;
		this.credentials = credentials;
	}

	public static boolean handles(String action) {
		return switch (action) {
			case Describe, Snapshot, ReadSecrets, FindEmbeddedSecrets, Apply, Remove -> true;
			default -> false;
		};
	}

	/**
	 * Answer one transfer action into {@code data}. Throws on failure; Commander treats a
	 * throw as "the plugin failed" and, for apply, relies on the store being unchanged.
	 */
	public void handle(String action, Map<String, Object> data) {
		if (data == null || !(data.get("transfer.protocol") instanceof Integer version) || version != ProtocolVersion) {
			return; // a protocol this build does not speak: do not take part
		}
		if (!Describe.equals(action) && !Type.equals(data.get("type"))) {
			return;
		}
		switch (action) {
			case Describe -> data.put("transfer.providers", List.of(describe()));
			case Snapshot -> data.put("rows", snapshot());
			case ReadSecrets -> data.put("secrets", readSecrets(String.valueOf(data.get("rowId"))));
			case FindEmbeddedSecrets -> data.put("fieldNames", findEmbeddedSecrets(strings(data.get("fields"))));
			case Apply -> apply(items(data.get("items")));
			case Remove -> remove(ids(data.get("ids")));
			default -> {
			}
		}
	}

	static Map<String, Object> describe() {
		var fields = new ArrayList<Map<String, Object>>();
		fields.add(field(Name, "PLAIN"));
		fields.add(field(BootstrapServers, "ROUTING"));
		// Dropping to plaintext sends the credentials unencrypted.
		fields.add(field(SecurityProtocolField, "ROUTING"));
		fields.add(field(SaslMechanismField, "PLAIN"));
		fields.add(field(Username, "PLAIN"));
		// Where the client secret is sent to get a token.
		fields.add(field(OauthTokenEndpoint, "ROUTING"));
		fields.add(field(OauthScope, "PLAIN"));
		fields.add(field(TlsCaFile, "PATH"));
		fields.add(field(TlsCertificateFile, "PRIVATE_KEY_PATH"));
		// Turning the host name check off lets another server receive the credentials.
		fields.add(field(TlsAllowInvalidHostnames, "ROUTING"));
		fields.add(field(ShowUncommitted, "PLAIN"));
		fields.add(field(RegistryUrl, "ROUTING"));
		fields.add(field(RegistryAuthField, "PLAIN"));
		fields.add(field(RegistryUsername, "PLAIN"));
		fields.add(secret(Password, ""));
		fields.add(secret(TlsPassword, ":tls"));
		fields.add(secret(RegistryPassword, ":registry"));
		return Map.of("type", Type, "version", SectionVersion, "title", "Kafka", "fields", fields);
	}

	List<Map<String, Object>> snapshot() {
		var rows = new ArrayList<Map<String, Object>>();
		var byRow = new HashMap<String, KafkaConnectionProfile>();
		int index = 0;
		for (KafkaConnectionProfile profile : profiles.loadAll()) {
			index++;
			// An entry saved without an id keeps a row of its own; it just has no stored secrets.
			String rowId = !isBlank(profile.getId()) ? profile.getId() : "#" + index;
			byRow.put(rowId, profile);
			var row = new HashMap<String, Object>();
			row.put("rowId", rowId);
			row.put("label", isBlank(profile.getName()) ? rowId : profile.getName());
			row.put("fields", fields(profile));
			row.put("hasSecrets", !secrets(profile).isEmpty());
			rows.add(row);
		}
		lastSnapshot = byRow;
		return rows;
	}

	Map<String, String> readSecrets(String rowId) {
		KafkaConnectionProfile profile = lastSnapshot.get(rowId);
		if (profile == null) {
			profile = profiles.loadAll().stream().filter(p -> Objects.equals(p.getId(), rowId)).findFirst()
					.orElse(null);
		}
		return profile == null ? Map.of() : secrets(profile);
	}

	/** The fields whose value still carries a password: only a registry URL with {@code user:password@} in it. */
	static List<String> findEmbeddedSecrets(Map<String, String> fields) {
		var found = new ArrayList<String>();
		String url = fields.get(RegistryUrl);
		if (url != null && !url.equals(HttpSchemaRegistry.baseUrl(url)) && url.contains("@")) {
			found.add(RegistryUrl);
		}
		return found;
	}

	/** Add every item under its given id in one write. */
	void apply(List<Map<String, Object>> items) {
		var added = new ArrayList<KafkaConnectionProfile>();
		for (Map<String, Object> item : items) {
			String id = item.get("newId") instanceof String text ? text : null;
			if (isBlank(id)) {
				throw new IllegalArgumentException("An imported connection has no id");
			}
			Map<String, String> fields = strings(item.get("fields"));
			Map<String, String> keyFiles = strings(item.get("keyFiles"));
			String registry = fields.get(RegistryUrl);
			added.add(KafkaConnectionProfile.builder()
					.id(id)
					.name(blankTo(fields.get(Name), "Imported connection"))
					.bootstrapServers(fields.get(BootstrapServers))
					.securityProtocol(enumValue(SecurityProtocol.class, fields.get(SecurityProtocolField),
							SecurityProtocol.PLAINTEXT))
					.saslMechanism(enumValue(SaslMechanism.class, fields.get(SaslMechanismField), SaslMechanism.PLAIN))
					.username(fields.get(Username))
					.oauthTokenEndpoint(fields.get(OauthTokenEndpoint))
					.oauthScope(fields.get(OauthScope))
					.tlsCaFile(fields.get(TlsCaFile))
					.tlsCertificateFile(keyFiles.getOrDefault(TlsCertificateFile, fields.get(TlsCertificateFile)))
					.tlsAllowInvalidHostnames(Boolean.parseBoolean(fields.get(TlsAllowInvalidHostnames)))
					.showUncommitted(Boolean.parseBoolean(fields.get(ShowUncommitted)))
					.registryUrl(isBlank(registry) ? null : HttpSchemaRegistry.baseUrl(registry))
					.registryAuth(enumValue(RegistryAuth.class, fields.get(RegistryAuthField), RegistryAuth.NONE))
					.registryUsername(fields.get(RegistryUsername))
					.build());
		}
		profiles.addAll(added);
	}

	void remove(List<String> ids) {
		profiles.removeAll(new HashSet<>(ids));
	}

	/** A profile's non-secret fields; the registry URL without any user or password. */
	static Map<String, Object> fields(KafkaConnectionProfile profile) {
		var fields = new LinkedHashMap<String, Object>();
		put(fields, Name, profile.getName());
		put(fields, BootstrapServers, profile.getBootstrapServers());
		fields.put(SecurityProtocolField, profile.effectiveProtocol().name());
		fields.put(SaslMechanismField, profile.effectiveMechanism().name());
		put(fields, Username, profile.getUsername());
		put(fields, OauthTokenEndpoint, profile.getOauthTokenEndpoint());
		put(fields, OauthScope, profile.getOauthScope());
		put(fields, TlsCaFile, profile.getTlsCaFile());
		put(fields, TlsCertificateFile, profile.getTlsCertificateFile());
		fields.put(TlsAllowInvalidHostnames, String.valueOf(profile.isTlsAllowInvalidHostnames()));
		fields.put(ShowUncommitted, String.valueOf(profile.isShowUncommitted()));
		put(fields, RegistryUrl, isBlank(profile.getRegistryUrl()) ? null : HttpSchemaRegistry.baseUrl(profile.getRegistryUrl()));
		fields.put(RegistryAuthField, profile.effectiveRegistryAuth().name());
		put(fields, RegistryUsername, profile.getRegistryUsername());
		return fields;
	}

	/** Everything secret about a profile, as stored in the OS credential store. */
	private Map<String, String> secrets(KafkaConnectionProfile profile) {
		var secrets = new LinkedHashMap<String, String>();
		String id = profile.getId();
		if (isBlank(id)) {
			return secrets;
		}
		putSecret(secrets, Password, credentials.loadPassword(id));
		putSecret(secrets, TlsPassword, credentials.loadPassword(CredentialStore.tlsKey(id)));
		putSecret(secrets, RegistryPassword, credentials.loadPassword(CredentialStore.registryKey(id)));
		return secrets;
	}

	private static <E extends Enum<E>> E enumValue(Class<E> type, String name, E fallback) {
		if (isBlank(name)) {
			return fallback;
		}
		try {
			return Enum.valueOf(type, name.trim().toUpperCase(Locale.ROOT));
		} catch (IllegalArgumentException unknown) {
			log.warn("Imported Kafka connection has an unknown {} {}; using {}", type.getSimpleName(), name, fallback);
			return fallback;
		}
	}

	private static Map<String, Object> field(String name, String kind) {
		return Map.of("name", name, "kind", kind);
	}

	private static Map<String, Object> secret(String name, String suffix) {
		return Map.of("name", name, "kind", "SECRET", "credentialSuffix", suffix);
	}

	private static void put(Map<String, Object> fields, String name, String value) {
		if (!isBlank(value)) {
			fields.put(name, value);
		}
	}

	private static void putSecret(Map<String, String> secrets, String name, String value) {
		if (!isBlank(value)) {
			secrets.put(name, value);
		}
	}

	private static boolean isBlank(String text) {
		return text == null || text.isBlank();
	}

	private static String blankTo(String value, String fallback) {
		return isBlank(value) ? fallback : value;
	}

	private static Map<String, String> strings(Object raw) {
		var map = new HashMap<String, String>();
		if (raw instanceof Map<?, ?> values) {
			values.forEach((key, value) -> {
				if (key instanceof String name && value instanceof String text) {
					map.put(name, text);
				}
			});
		}
		return map;
	}

	@SuppressWarnings("unchecked")
	private static List<Map<String, Object>> items(Object raw) {
		var items = new ArrayList<Map<String, Object>>();
		if (raw instanceof List<?> list) {
			for (Object item : list) {
				if (item instanceof Map<?, ?> map) {
					items.add((Map<String, Object>) map);
				}
			}
		}
		return items;
	}

	private static List<String> ids(Object raw) {
		var ids = new ArrayList<String>();
		if (raw instanceof List<?> list) {
			for (Object id : list) {
				if (id instanceof String text) {
					ids.add(text);
				}
			}
		}
		return ids;
	}

	/** Declared non-secret field names, for tests. */
	static Set<String> plainFieldNames() {
		var names = new HashSet<String>();
		for (Object field : (List<?>) describe().get("fields")) {
			var map = (Map<?, ?>) field;
			if (!"SECRET".equals(map.get("kind"))) {
				names.add((String) map.get("name"));
			}
		}
		return names;
	}
}
