package dev.nuclr.plugin.core.panel.kafka.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.ExecutionException;

import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.junit.jupiter.api.Test;

class RedactorTest {

	@Test
	void jaasPasswordsAndClientSecretsAreHidden() {
		String text = Redactor.clean("Invalid config: org.apache.kafka.common.security.plain.PlainLoginModule required "
				+ "username=\"alice\" password=\"hunter2 with spaces\";");
		assertFalse(text.contains("hunter2"), text);
		assertTrue(text.contains("username=\"alice\""), text);
		text = Redactor.clean("OAuthBearerLoginModule required clientId=\"c\" clientSecret=\"s3cr\\\"et\" scope=\"x\";");
		assertFalse(text.contains("s3cr"), text);
	}

	@Test
	void wholeJaasConfigValuesAndKeyPasswordsAreHidden() {
		String text = Redactor.clean("sasl.jaas.config = ScramLoginModule required username=\"u\" password=\"p4ss\";\n"
				+ "ssl.key.password = k3y\nssl.keystore.password=st0re\nbootstrap.servers = b:9092");
		assertFalse(text.contains("p4ss") || text.contains("k3y") || text.contains("st0re"), text);
		assertTrue(text.contains("bootstrap.servers = b:9092"), text);
	}

	@Test
	void privateKeysUrlLoginsAndAuthHeadersAreHidden() {
		String text = Redactor.clean("key: -----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBg\n-----END PRIVATE KEY----- done");
		assertFalse(text.contains("MIIEvQ"), text);
		assertTrue(text.endsWith(" done"), text);
		assertEquals("GET https://[hidden]@registry.example.com/subjects failed",
				Redactor.clean("GET https://user:pa55@registry.example.com/subjects failed"));
		assertFalse(Redactor.clean("Authorization: Basic dXNlcjpwYTU1").contains("dXNlcjpwYTU1"));
		assertFalse(Redactor.clean("Authorization: Bearer eyJhbGciOi.abc.def").contains("eyJhbGci"));
	}

	@Test
	void ordinaryTextIsLeftAlone() {
		String plain = "Topic 'orders' does not exist. The partition ends at offset 10.";
		assertEquals(plain, Redactor.clean(plain));
		assertEquals(null, Redactor.clean(null));
	}

	@Test
	void errorTextsAreRedactedAndSayWhatToDo() {
		String text = ErrorText.describe(new ExecutionException(
				new SaslAuthenticationException("Authentication failed with password=\"hunter2\"")));
		assertTrue(text.startsWith("The broker refused the login"), text);
		assertFalse(text.contains("hunter2"), text);

		text = ErrorText.describe(new TimeoutException("Timed out waiting for a node assignment"));
		assertTrue(text.contains("advertised.listeners"), text);

		text = ErrorText.describe(new KafkaException(new TopicAuthorizationException(java.util.Set.of("orders"))));
		assertTrue(text.contains("Describe and Read") && text.contains("orders"), text);
	}

	@Test
	void anAuthenticationFailureIsRecognisedThroughItsWrappers() {
		assertTrue(ErrorText.isAuthenticationFailure(
				new ExecutionException(new KafkaException(new SaslAuthenticationException("no")))));
		assertFalse(ErrorText.isAuthenticationFailure(new TimeoutException("slow")));
	}
}
