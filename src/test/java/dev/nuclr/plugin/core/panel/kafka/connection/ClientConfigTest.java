package dev.nuclr.plugin.core.panel.kafka.connection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ClientConfigTest {

	private static KafkaConnectionProfile.KafkaConnectionProfileBuilder profile() {
		return KafkaConnectionProfile.builder().id("p1").name("Dev").bootstrapServers("localhost:9092");
	}

	/** The read-only promises, for every protocol and mechanism the editor offers. */
	@Test
	void everyConsumerIsReadOnlyWhateverTheSecurity() {
		for (SecurityProtocol protocol : new SecurityProtocol[] { SecurityProtocol.PLAINTEXT, SecurityProtocol.SASL_PLAINTEXT }) {
			for (SaslMechanism mechanism : SaslMechanism.values()) {
				KafkaConnectionProfile p = profile().securityProtocol(protocol).saslMechanism(mechanism).username("u")
						.oauthTokenEndpoint("https://idp.example.com/token").build();
				Map<String, Object> config = ClientConfig.consumer(p, new ClientConfig.Secrets("s", null, null));
				String where = protocol + "/" + mechanism;
				assertFalse(config.containsKey("group.id"), where + ": a consumer with a group could commit");
				assertFalse(config.containsKey("group.instance.id"), where);
				assertEquals("false", config.get("enable.auto.commit"), where);
				assertEquals("false", config.get("allow.auto.create.topics"), where);
				assertEquals("none", config.get("auto.offset.reset"), where);
				assertEquals("15000", config.get("request.timeout.ms"), where);
				assertEquals("15000", config.get("default.api.timeout.ms"), where);
				// Kafka itself accepts the settings: no unknown name, no bad value.
				new ConsumerConfig(config);
			}
		}
	}

	@Test
	void adminSettingsHaveNothingAConsumerNeeds() {
		Map<String, Object> config = ClientConfig.admin(profile().build(), ClientConfig.Secrets.NONE);
		assertFalse(config.containsKey("group.id"));
		assertEquals("localhost:9092", config.get("bootstrap.servers"));
		assertEquals("PLAINTEXT", config.get("security.protocol"));
		assertFalse(config.containsKey("sasl.jaas.config"));
	}

	@Test
	void isolationFollowsTheConnection() {
		assertEquals("read_committed",
				ClientConfig.consumer(profile().build(), ClientConfig.Secrets.NONE).get("isolation.level"));
		assertEquals("read_uncommitted", ClientConfig
				.consumer(profile().showUncommitted(true).build(), ClientConfig.Secrets.NONE).get("isolation.level"));
	}

	@Test
	void clientIdsNeverRepeat() {
		KafkaConnectionProfile p = profile().build();
		assertNotEquals(ClientConfig.consumer(p, null).get("client.id"), ClientConfig.consumer(p, null).get("client.id"));
		assertNotEquals(ClientConfig.admin(p, null).get("client.id"), ClientConfig.consumer(p, null).get("client.id"));
	}

	@Test
	void plainAndScramPutTheLoginInAPerClientJaasConfig() {
		KafkaConnectionProfile plain = profile().securityProtocol(SecurityProtocol.SASL_SSL)
				.saslMechanism(SaslMechanism.PLAIN).username("alice").build();
		Map<String, Object> config = ClientConfig.admin(plain, new ClientConfig.Secrets("pa\"ss\\word", null, null));
		assertEquals("PLAIN", config.get("sasl.mechanism"));
		assertEquals("org.apache.kafka.common.security.plain.PlainLoginModule required username=\"alice\" "
				+ "password=\"pa\\\"ss\\\\word\";", config.get("sasl.jaas.config"));

		KafkaConnectionProfile scram = profile().securityProtocol(SecurityProtocol.SASL_PLAINTEXT)
				.saslMechanism(SaslMechanism.SCRAM_SHA_512).username("bob").build();
		config = ClientConfig.admin(scram, new ClientConfig.Secrets("s", null, null));
		assertEquals("SCRAM-SHA-512", config.get("sasl.mechanism"));
		assertTrue(String.valueOf(config.get("sasl.jaas.config")).startsWith(
				"org.apache.kafka.common.security.scram.ScramLoginModule required username=\"bob\""));
	}

	@Test
	void oauthSetsTheEndpointAndAllowsIt() {
		KafkaConnectionProfile p = profile().securityProtocol(SecurityProtocol.SASL_SSL)
				.saslMechanism(SaslMechanism.OAUTHBEARER).username("client-1")
				.oauthTokenEndpoint("https://idp.example.com/oauth/token").oauthScope("kafka").build();
		Map<String, Object> config = ClientConfig.admin(p, new ClientConfig.Secrets("shh", null, null));
		assertEquals("OAUTHBEARER", config.get("sasl.mechanism"));
		assertEquals("https://idp.example.com/oauth/token", config.get("sasl.oauthbearer.token.endpoint.url"));
		assertEquals("org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler",
				config.get("sasl.login.callback.handler.class"));
		String jaas = String.valueOf(config.get("sasl.jaas.config"));
		assertTrue(jaas.contains("clientId=\"client-1\"") && jaas.contains("clientSecret=\"shh\"")
				&& jaas.contains("scope=\"kafka\""), jaas);
		assertTrue(System.getProperty(ClientConfig.ALLOWED_OAUTH_URLS).contains("https://idp.example.com/oauth/token"));
	}

	@Test
	void saslNeedsAUserAndOauthAnEndpoint() {
		KafkaConnectionProfile noUser = profile().securityProtocol(SecurityProtocol.SASL_SSL).build();
		assertThrows(IllegalArgumentException.class, () -> ClientConfig.admin(noUser, ClientConfig.Secrets.NONE));
		KafkaConnectionProfile noEndpoint = profile().securityProtocol(SecurityProtocol.SASL_SSL)
				.saslMechanism(SaslMechanism.OAUTHBEARER).username("c").build();
		assertThrows(IllegalArgumentException.class, () -> ClientConfig.admin(noEndpoint, ClientConfig.Secrets.NONE));
		assertThrows(IllegalArgumentException.class,
				() -> ClientConfig.admin(profile().bootstrapServers(" ").build(), ClientConfig.Secrets.NONE));
	}

	@Test
	void tlsTakesPemAndPkcs12(@TempDir Path dir) throws Exception {
		Path ca = Files.writeString(dir.resolve("ca.pem"), "-----BEGIN CERTIFICATE-----\n");
		Path pem = Files.writeString(dir.resolve("client.pem"), "-----BEGIN CERTIFICATE-----\n");
		Path p12 = Files.write(dir.resolve("client.p12"), new byte[] { 1 });

		KafkaConnectionProfile withPem = profile().securityProtocol(SecurityProtocol.SSL).tlsCaFile(ca.toString())
				.tlsCertificateFile(pem.toString()).tlsAllowInvalidHostnames(true).build();
		Map<String, Object> config = ClientConfig.admin(withPem, new ClientConfig.Secrets(null, "keypass", null));
		assertEquals("SSL", config.get("security.protocol"));
		assertEquals("PEM", config.get("ssl.truststore.type"));
		assertEquals(ca.toString(), config.get("ssl.truststore.location"));
		assertEquals("PEM", config.get("ssl.keystore.type"));
		assertEquals("keypass", config.get("ssl.key.password"));
		assertFalse(config.containsKey("ssl.keystore.password"));
		assertEquals("", config.get("ssl.endpoint.identification.algorithm"));

		KafkaConnectionProfile withP12 = profile().securityProtocol(SecurityProtocol.SASL_SSL).username("u")
				.tlsCertificateFile(p12.toString()).build();
		config = ClientConfig.admin(withP12, new ClientConfig.Secrets("s", "storepass", null));
		assertEquals("PKCS12", config.get("ssl.keystore.type"));
		assertEquals("storepass", config.get("ssl.keystore.password"));
		assertFalse(config.containsKey("ssl.truststore.location"), "no CA file: the system's certificates are used");
		assertFalse(config.containsKey("ssl.endpoint.identification.algorithm"), "host names are checked by default");
	}

	@Test
	void aMissingCertificateFileIsNamed() {
		KafkaConnectionProfile p = profile().securityProtocol(SecurityProtocol.SSL).tlsCaFile("/no/such/ca.pem").build();
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> ClientConfig.admin(p, ClientConfig.Secrets.NONE));
		assertTrue(e.getMessage().contains("/no/such/ca.pem"), e.getMessage());
	}

	@Test
	void tlsSettingsAreIgnoredOnAPlaintextConnection() {
		KafkaConnectionProfile p = profile().tlsCaFile("/no/such/ca.pem").build();
		assertFalse(ClientConfig.admin(p, ClientConfig.Secrets.NONE).containsKey("ssl.truststore.location"));
	}
}
