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
package dev.nuclr.plugin.core.panel.kafka.registry;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

import dev.nuclr.plugin.core.panel.kafka.Json;
import dev.nuclr.plugin.core.panel.kafka.client.Redactor;
import dev.nuclr.plugin.core.panel.kafka.connection.KafkaConnectionProfile;
import dev.nuclr.plugin.core.panel.kafka.connection.RegistryAuth;

/**
 * {@link SchemaSource} over HTTP, with only GET requests. Confluent's own client library
 * is not used: it is under the Confluent Community License and brings a large tree of
 * dependencies for what are three small calls.
 */
public final class HttpSchemaRegistry implements SchemaSource {

	private static final Duration TIMEOUT = Duration.ofSeconds(15);

	private final String base;
	private final String authorization;
	private final HttpClient http;

	public HttpSchemaRegistry(KafkaConnectionProfile profile, String secret) throws Exception {
		this.base = baseUrl(profile.getRegistryUrl());
		this.authorization = authorization(profile, secret);
		HttpClient.Builder builder = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10))
				.followRedirects(HttpClient.Redirect.NEVER);
		String ca = profile.getTlsCaFile();
		if (ca != null && !ca.isBlank() && base.startsWith("https://")) {
			builder.sslContext(trusting(Path.of(ca.trim())));
		}
		this.http = builder.build();
	}

	/** The URL without a trailing slash and without any user or password in it. */
	public static String baseUrl(String url) {
		String trimmed = url == null ? "" : url.trim();
		while (trimmed.endsWith("/")) {
			trimmed = trimmed.substring(0, trimmed.length() - 1);
		}
		int scheme = trimmed.indexOf("://");
		int at = trimmed.indexOf('@');
		int slash = scheme < 0 ? -1 : trimmed.indexOf('/', scheme + 3);
		if (scheme > 0 && at > scheme && (slash < 0 || at < slash)) {
			trimmed = trimmed.substring(0, scheme + 3) + trimmed.substring(at + 1);
		}
		return trimmed;
	}

	private static String authorization(KafkaConnectionProfile profile, String secret) {
		String value = secret == null ? "" : secret;
		return switch (profile.effectiveRegistryAuth()) {
			case NONE -> null;
			case BASIC -> "Basic " + Base64.getEncoder().encodeToString(
					((profile.getRegistryUsername() == null ? "" : profile.getRegistryUsername()) + ":" + value)
							.getBytes(StandardCharsets.UTF_8));
			case BEARER -> "Bearer " + value;
		};
	}

	/** The system's trusted certificates are replaced by the connection's own CA file, as for the brokers. */
	private static SSLContext trusting(Path caFile) throws Exception {
		KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
		store.load(null, null);
		try (InputStream in = Files.newInputStream(caFile)) {
			int index = 0;
			for (Certificate certificate : CertificateFactory.getInstance("X.509").generateCertificates(in)) {
				store.setCertificateEntry("ca-" + index++, certificate);
			}
		}
		TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
		trust.init(store);
		SSLContext context = SSLContext.getInstance("TLS");
		context.init(null, trust.getTrustManagers(), null);
		return context;
	}

	@Override
	public RegisteredSchema byId(int id) throws IOException {
		Map<String, Object> body = get("/schemas/ids/" + id);
		return body == null ? null : schema(body);
	}

	@Override
	public SubjectSchema latest(String subject) throws IOException {
		return subject(get("/subjects/" + encode(subject) + "/versions/latest"), subject);
	}

	@Override
	public SubjectSchema version(String subject, int version) throws IOException {
		return subject(get("/subjects/" + encode(subject) + "/versions/" + version), subject);
	}

	private static String encode(String subject) {
		return URLEncoder.encode(subject, StandardCharsets.UTF_8).replace("+", "%20");
	}

	private static SubjectSchema subject(Map<String, Object> body, String subject) {
		if (body == null) {
			return null;
		}
		return new SubjectSchema(subject, number(body.get("id")), number(body.get("version")), schema(body));
	}

	private static RegisteredSchema schema(Map<String, Object> body) {
		var references = new ArrayList<Reference>();
		if (body.get("references") instanceof List<?> list) {
			for (Object item : list) {
				if (item instanceof Map<?, ?> map) {
					references.add(new Reference(String.valueOf(map.get("name")), String.valueOf(map.get("subject")),
							number(map.get("version"))));
				}
			}
		}
		// The registry leaves the type out for Avro, its first and default format.
		String type = body.get("schemaType") instanceof String text && !text.isBlank() ? text : "AVRO";
		return new RegisteredSchema(type, String.valueOf(body.get("schema")), references);
	}

	private static int number(Object value) {
		return value instanceof Number number ? number.intValue() : -1;
	}

	/** @return the JSON object of a 200 answer, or {@code null} for a 404 */
	@SuppressWarnings("unchecked")
	private Map<String, Object> get(String path) throws IOException {
		HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(base + path)).timeout(TIMEOUT)
				.header("Accept", "application/vnd.schemaregistry.v1+json, application/json").GET();
		if (authorization != null) {
			request.header("Authorization", authorization);
		}
		HttpResponse<String> response;
		try {
			response = http.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IOException("Interrupted while asking the schema registry.");
		} catch (IOException e) {
			throw new IOException("The schema registry at " + base + " cannot be reached: "
					+ Redactor.clean(e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage()));
		}
		int status = response.statusCode();
		if (status == 404) {
			return null;
		}
		if (status == 401 || status == 403) {
			throw new IOException("The schema registry refused the login (HTTP " + status + ").");
		}
		if (status != 200) {
			throw new IOException("The schema registry answered HTTP " + status + ".");
		}
		try {
			if (Json.parse(response.body()) instanceof Map<?, ?> map) {
				return (Map<String, Object>) map;
			}
		} catch (RuntimeException e) {
			// falls through
		}
		throw new IOException("The schema registry at " + base + " did not answer with JSON; check its URL.");
	}
}
