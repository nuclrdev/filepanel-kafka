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
package dev.nuclr.plugin.core.panel.kafka.connection;

import static dev.nuclr.plugin.core.panel.kafka.Messages.tr;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Turns a saved connection into Kafka client settings. Everything that keeps the plugin
 * read-only on the consumer side is set here, in one place, and
 * {@code ClientConfigTest} holds it to that:
 *
 * <ul>
 * <li>no {@code group.id}: no group is joined, nothing can be committed;</li>
 * <li>{@code enable.auto.commit=false};</li>
 * <li>{@code allow.auto.create.topics=false}: a stale topic name creates nothing, even
 * on a broker with {@code auto.create.topics.enable=true};</li>
 * <li>{@code auto.offset.reset=none}: every position comes from an explicit seek.</li>
 * </ul>
 *
 * <p>The maps hold secrets ({@code sasl.jaas.config}, key passwords), so they are never
 * logged; see {@code Redactor}.
 */
public final class ClientConfig {

	/** What a connection needs besides its profile; each may be {@code null}. */
	public record Secrets(String main, String tls, String registry) {

		public static final Secrets NONE = new Secrets(null, null, null);
	}

	/** Kafka's own request timeout is 30 s and its API timeout 60 s; a file panel should give up sooner. */
	public static final int TIMEOUT_MILLIS = 15_000;

	/** JVM-wide list of token endpoints Kafka's OAuth login may call; ours is added to it. */
	static final String ALLOWED_OAUTH_URLS = "org.apache.kafka.sasl.oauthbearer.allowed.urls";

	private static final AtomicLong CLIENT_SEQUENCE = new AtomicLong();
	private static final String INSTANCE = UUID.randomUUID().toString().substring(0, 8);

	private ClientConfig() {
	}

	/** Settings for the admin client, which this plugin only ever asks to describe and list. */
	public static Map<String, Object> admin(KafkaConnectionProfile profile, Secrets secrets) {
		Map<String, Object> config = common(profile, secrets);
		config.put("client.id", clientId("admin"));
		return config;
	}

	/** Settings for a consumer that is assigned partitions and seeks, and does nothing else. */
	public static Map<String, Object> consumer(KafkaConnectionProfile profile, Secrets secrets) {
		Map<String, Object> config = common(profile, secrets);
		config.put("client.id", clientId("reader"));
		config.put("enable.auto.commit", "false");
		config.put("allow.auto.create.topics", "false");
		config.put("auto.offset.reset", "none");
		config.put("isolation.level", profile.isolationLevel());
		config.put("key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
		config.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
		config.put("max.poll.records", "500");
		config.put("fetch.max.wait.ms", "250");
		// A CRC failure is a broken record; show what the broker has rather than fail the read.
		config.put("check.crcs", "true");
		return config;
	}

	/** A client id no other client of this JVM has, so Kafka's JMX registration never collides. */
	static String clientId(String role) {
		return "nuclr-" + role + "-" + INSTANCE + "-" + CLIENT_SEQUENCE.incrementAndGet();
	}

	static Map<String, Object> common(KafkaConnectionProfile profile, Secrets given) {
		Secrets secrets = given == null ? Secrets.NONE : given;
		String servers = profile.getBootstrapServers();
		if (servers == null || servers.isBlank()) {
			throw new IllegalArgumentException(tr("connect.error.no.servers"));
		}
		var config = new LinkedHashMap<String, Object>();
		config.put("bootstrap.servers", servers.trim());
		config.put("request.timeout.ms", String.valueOf(TIMEOUT_MILLIS));
		config.put("default.api.timeout.ms", String.valueOf(TIMEOUT_MILLIS));
		config.put("socket.connection.setup.timeout.ms", "8000");
		config.put("socket.connection.setup.timeout.max.ms", "8000");
		config.put("reconnect.backoff.ms", "200");
		config.put("reconnect.backoff.max.ms", "2000");
		config.put("retry.backoff.ms", "200");
		config.put("enable.metrics.push", "false");

		SecurityProtocol protocol = profile.effectiveProtocol();
		config.put("security.protocol", protocol.name());
		if (protocol.tls()) {
			tls(config, profile, secrets);
		}
		if (protocol.sasl()) {
			sasl(config, profile, secrets);
		}
		return config;
	}

	private static void tls(Map<String, Object> config, KafkaConnectionProfile profile, Secrets secrets) {
		String ca = profile.getTlsCaFile();
		if (!isBlank(ca)) {
			config.put("ssl.truststore.type", "PEM");
			config.put("ssl.truststore.location", existing(ca));
		}
		String certificate = profile.getTlsCertificateFile();
		if (!isBlank(certificate)) {
			String file = existing(certificate);
			String lower = file.toLowerCase(Locale.ROOT);
			if (lower.endsWith(".p12") || lower.endsWith(".pfx")) {
				config.put("ssl.keystore.type", "PKCS12");
				config.put("ssl.keystore.location", file);
				if (!isBlank(secrets.tls())) {
					config.put("ssl.keystore.password", secrets.tls());
					config.put("ssl.key.password", secrets.tls());
				}
			} else {
				config.put("ssl.keystore.type", "PEM");
				config.put("ssl.keystore.location", file);
				if (!isBlank(secrets.tls())) {
					config.put("ssl.key.password", secrets.tls());
				}
			}
		}
		if (profile.isTlsAllowInvalidHostnames()) {
			config.put("ssl.endpoint.identification.algorithm", "");
		}
	}

	private static void sasl(Map<String, Object> config, KafkaConnectionProfile profile, Secrets secrets) {
		SaslMechanism mechanism = profile.effectiveMechanism();
		String user = profile.getUsername();
		if (isBlank(user)) {
			throw new IllegalArgumentException(tr("connect.error.no.user"));
		}
		String secret = secrets.main() == null ? "" : secrets.main();
		config.put("sasl.mechanism", mechanism.kafkaName());
		switch (mechanism) {
			case PLAIN -> config.put("sasl.jaas.config",
					"org.apache.kafka.common.security.plain.PlainLoginModule required username=" + quoted(user)
							+ " password=" + quoted(secret) + ";");
			case SCRAM_SHA_256, SCRAM_SHA_512 -> config.put("sasl.jaas.config",
					"org.apache.kafka.common.security.scram.ScramLoginModule required username=" + quoted(user)
							+ " password=" + quoted(secret) + ";");
			case OAUTHBEARER -> {
				String endpoint = profile.getOauthTokenEndpoint();
				if (isBlank(endpoint)) {
					throw new IllegalArgumentException(tr("connect.error.no.token.endpoint"));
				}
				allowOauthEndpoint(endpoint.trim());
				config.put("sasl.oauthbearer.token.endpoint.url", endpoint.trim());
				config.put("sasl.login.callback.handler.class",
						"org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler");
				String scope = isBlank(profile.getOauthScope()) ? "" : " scope=" + quoted(profile.getOauthScope().trim());
				config.put("sasl.jaas.config",
						"org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required clientId="
								+ quoted(user) + " clientSecret=" + quoted(secret) + scope + ";");
			}
		}
	}

	/**
	 * Kafka refuses to call a token endpoint that is not in a JVM-wide allow list (empty by
	 * default). The user typed this endpoint into the connection, so it is added.
	 */
	static synchronized void allowOauthEndpoint(String endpoint) {
		var urls = new LinkedHashSet<String>();
		String current = System.getProperty(ALLOWED_OAUTH_URLS, "");
		for (String url : current.split(",")) {
			if (!url.isBlank()) {
				urls.add(url.trim());
			}
		}
		if (urls.add(endpoint)) {
			System.setProperty(ALLOWED_OAUTH_URLS, String.join(",", urls));
		}
	}

	/** A JAAS option value: in double quotes, with {@code \} and {@code "} escaped. */
	static String quoted(String value) {
		return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
	}

	private static String existing(String file) {
		String expanded = file.trim();
		if (expanded.equals("~") || expanded.startsWith("~/") || expanded.startsWith("~\\")) {
			expanded = System.getProperty("user.home") + expanded.substring(1);
		}
		if (!Files.isRegularFile(Path.of(expanded))) {
			throw new IllegalArgumentException(tr("tls.error.missing", file));
		}
		return expanded;
	}

	private static boolean isBlank(String text) {
		return text == null || text.isBlank();
	}
}
