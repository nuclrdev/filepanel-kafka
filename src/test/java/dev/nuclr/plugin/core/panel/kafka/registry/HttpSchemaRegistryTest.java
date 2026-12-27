package dev.nuclr.plugin.core.panel.kafka.registry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpServer;

import dev.nuclr.plugin.core.panel.kafka.connection.KafkaConnectionProfile;
import dev.nuclr.plugin.core.panel.kafka.connection.RegistryAuth;
import dev.nuclr.plugin.core.panel.kafka.registry.SchemaSource.RegisteredSchema;
import dev.nuclr.plugin.core.panel.kafka.registry.SchemaSource.SubjectSchema;

/** The registry client against a real HTTP server on localhost, answering as a Confluent registry does. */
class HttpSchemaRegistryTest {

	private HttpServer server;
	private final Map<String, String> pages = new HashMap<>();
	private final List<String> requests = new ArrayList<>();
	private final List<String> authorizations = new ArrayList<>();
	private final List<String> methods = new ArrayList<>();
	private int status = 200;

	@BeforeEach
	void setUp() throws IOException {
		server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext("/", exchange -> {
			requests.add(exchange.getRequestURI().getRawPath());
			methods.add(exchange.getRequestMethod());
			authorizations.add(exchange.getRequestHeaders().getFirst("Authorization"));
			String body = pages.get(exchange.getRequestURI().getRawPath());
			int code = status != 200 ? status : body == null ? 404 : 200;
			byte[] bytes = (body == null ? "{\"error_code\":40403,\"message\":\"not found\"}" : body)
					.getBytes(StandardCharsets.UTF_8);
			exchange.sendResponseHeaders(code, bytes.length);
			exchange.getResponseBody().write(bytes);
			exchange.close();
		});
		server.start();
	}

	@AfterEach
	void tearDown() {
		server.stop(0);
	}

	private String url() {
		return "http://127.0.0.1:" + server.getAddress().getPort();
	}

	private HttpSchemaRegistry registry(RegistryAuth auth, String user, String secret) throws Exception {
		return new HttpSchemaRegistry(KafkaConnectionProfile.builder().registryUrl(url() + "/").registryAuth(auth)
				.registryUsername(user).build(), secret);
	}

	@Test
	void readsASchemaByIdForDecoding() throws Exception {
		pages.put("/schemas/ids/12", "{\"schema\":\"{\\\"type\\\":\\\"string\\\"}\"}");
		RegisteredSchema schema = registry(RegistryAuth.NONE, null, null).byId(12);
		assertEquals("AVRO", schema.type(), "the registry leaves the type out for Avro");
		assertEquals("{\"type\":\"string\"}", schema.schema());
		assertTrue(schema.references().isEmpty());
		assertEquals(List.of("/schemas/ids/12"), requests);
		assertEquals(List.of("GET"), methods);
		assertNull(authorizations.get(0));
	}

	@Test
	void readsTypesAndReferences() throws Exception {
		pages.put("/schemas/ids/7", "{\"schemaType\":\"PROTOBUF\",\"schema\":\"syntax = \\\"proto3\\\";\","
				+ "\"references\":[{\"name\":\"money.proto\",\"subject\":\"money\",\"version\":3}]}");
		RegisteredSchema schema = registry(RegistryAuth.NONE, null, null).byId(7);
		assertEquals("PROTOBUF", schema.type());
		assertEquals(new SchemaSource.Reference("money.proto", "money", 3), schema.references().get(0));
	}

	@Test
	void readsTheLatestVersionOfASubjectForTheSchemaFile() throws Exception {
		pages.put("/subjects/orders-value/versions/latest",
				"{\"subject\":\"orders-value\",\"version\":4,\"id\":12,\"schemaType\":\"JSON\",\"schema\":\"{}\"}");
		pages.put("/subjects/orders-value/versions/2",
				"{\"subject\":\"orders-value\",\"version\":2,\"id\":9,\"schema\":\"\\\"string\\\"\"}");
		HttpSchemaRegistry registry = registry(RegistryAuth.NONE, null, null);
		SubjectSchema latest = registry.latest("orders-value");
		assertEquals(4, latest.version());
		assertEquals(12, latest.id());
		assertEquals("JSON", latest.schema().type());
		assertEquals(9, registry.version("orders-value", 2).id());
	}

	@Test
	void subjectNamesAreEncodedIntoThePath() throws Exception {
		registry(RegistryAuth.NONE, null, null).latest("my topic/a-value");
		assertEquals("/subjects/my%20topic%2Fa-value/versions/latest", requests.get(0));
	}

	@Test
	void anUnknownIdOrSubjectIsNullNotAnError() throws Exception {
		HttpSchemaRegistry registry = registry(RegistryAuth.NONE, null, null);
		assertNull(registry.byId(999));
		assertNull(registry.latest("nothing-value"));
	}

	@Test
	void basicAndBearerLoginsAreSent() throws Exception {
		pages.put("/schemas/ids/1", "{\"schema\":\"\\\"string\\\"\"}");
		registry(RegistryAuth.BASIC, "key", "secret").byId(1);
		assertEquals("Basic a2V5OnNlY3JldA==", authorizations.get(0));
		registry(RegistryAuth.BEARER, null, "tok-123").byId(1);
		assertEquals("Bearer tok-123", authorizations.get(1));
	}

	@Test
	void aRefusedLoginAndAServerErrorAreSaidPlainlyWithoutTheSecret() throws Exception {
		status = 401;
		IOException refused = assertThrows(IOException.class, () -> registry(RegistryAuth.BASIC, "key", "s3cret").byId(1));
		assertTrue(refused.getMessage().contains("refused the login"), refused.getMessage());
		assertFalse(refused.getMessage().contains("s3cret"));
		status = 503;
		IOException down = assertThrows(IOException.class, () -> registry(RegistryAuth.NONE, null, null).byId(1));
		assertTrue(down.getMessage().contains("503"), down.getMessage());
	}

	@Test
	void anUnreachableRegistryIsAnErrorThatNamesIt() throws Exception {
		HttpSchemaRegistry registry = registry(RegistryAuth.NONE, null, null);
		server.stop(0);
		IOException e = assertThrows(IOException.class, () -> registry.byId(1));
		assertTrue(e.getMessage().contains("cannot be reached"), e.getMessage());
	}

	@Test
	void somethingThatIsNotARegistryIsSaidSo() throws Exception {
		pages.put("/schemas/ids/1", "<html>hello</html>");
		IOException e = assertThrows(IOException.class, () -> registry(RegistryAuth.NONE, null, null).byId(1));
		assertTrue(e.getMessage().contains("did not answer with JSON"), e.getMessage());
	}

	@Test
	void aLoginInTheUrlIsDroppedFromIt() {
		assertEquals("https://registry.example.com:8081",
				HttpSchemaRegistry.baseUrl("https://user:pa55@registry.example.com:8081/"));
		assertEquals("https://registry.example.com/path@x",
				HttpSchemaRegistry.baseUrl("https://registry.example.com/path@x"));
		assertEquals("http://localhost:8081", HttpSchemaRegistry.baseUrl(" http://localhost:8081// "));
	}
}
