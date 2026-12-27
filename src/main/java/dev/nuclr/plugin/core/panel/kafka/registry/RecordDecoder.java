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
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import dev.nuclr.plugin.core.panel.kafka.Json;
import dev.nuclr.plugin.core.panel.kafka.registry.SchemaSource.Reference;
import dev.nuclr.plugin.core.panel.kafka.registry.SchemaSource.RegisteredSchema;
import dev.nuclr.plugin.core.panel.kafka.registry.SchemaSource.SubjectSchema;

/**
 * Decodes keys and values that were written through a schema registry.
 *
 * <p>Bytes count as registry-framed only when all of this holds: they start with the
 * zero byte and are long enough, the schema id resolves in this connection's registry,
 * and the payload decodes completely with that schema. Anything else is left for the
 * caller to show as the text or bytes it is. When the id resolves but the payload does
 * not decode, the raw bytes are kept and the reason is reported; nothing is dropped.
 *
 * <p>One instance per connection, so the cache is tied to one registry and its
 * credentials. Schema ids never change meaning, so resolved schemas are kept for good;
 * failures are kept briefly, so an outage costs one request and not one per record.
 */
public final class RecordDecoder {

	public static final String AVRO = "avro";
	public static final String JSON_SCHEMA = "jsonschema";

	static final long FAILURE_MILLIS = 30_000;
	static final int MAX_REFERENCE_DEPTH = 8;

	/**
	 * @param value    the decoded value; {@code null} when {@code error} is set
	 * @param encoding {@link #AVRO} or {@link #JSON_SCHEMA}; {@code null} when {@code error} is set
	 * @param error    why bytes that carry this schema id could not be decoded; the caller shows them raw
	 */
	public record Decoded(Object value, String encoding, int schemaId, String error) {
	}

	private record Resolved(String type, AvroSchema avro) {
	}

	private record Failure(String message, long until) {
	}

	private final SchemaSource source;
	private final Map<Integer, Resolved> resolved = new ConcurrentHashMap<>();
	private final Map<Integer, Failure> failures = new ConcurrentHashMap<>();
	private final Set<Integer> unknown = ConcurrentHashMap.newKeySet();

	public RecordDecoder(SchemaSource source) {
		this.source = source;
	}

	/** @return {@code null} when the bytes are not registry-framed as far as can be told */
	public Decoded decode(byte[] bytes) {
		int id = WireFormat.schemaId(bytes);
		if (id < 0 || unknown.contains(id)) {
			return null;
		}
		Resolved schema = resolved.get(id);
		if (schema == null) {
			Failure failure = failures.get(id);
			if (failure != null && failure.until() > System.currentTimeMillis()) {
				return new Decoded(null, null, id, failure.message());
			}
			try {
				schema = resolve(id);
			} catch (IOException | RuntimeException e) {
				String message = "These bytes start like a schema registry message (schema id " + id
						+ "), but the schema could not be fetched: " + e.getMessage();
				failures.put(id, new Failure(message, System.currentTimeMillis() + FAILURE_MILLIS));
				return new Decoded(null, null, id, message);
			}
			if (schema == null) {
				// The registry has no such id: these are just bytes that begin with a zero.
				if (unknown.size() < 10_000) {
					unknown.add(id);
				}
				return null;
			}
			resolved.put(id, schema);
			failures.remove(id);
		}
		int offset = WireFormat.HEADER_BYTES;
		int length = bytes.length - offset;
		switch (schema.type()) {
			case "AVRO":
				try {
					return new Decoded(AvroDecoder.decode(schema.avro(), bytes, offset, length), AVRO, id, null);
				} catch (AvroDecoder.DecodeException e) {
					return new Decoded(null, null, id,
							"Does not decode with Avro schema id " + id + ": " + e.getMessage() + ".");
				}
			case "JSON":
				try {
					return new Decoded(Json.parse(new String(bytes, offset, length, StandardCharsets.UTF_8)), JSON_SCHEMA,
							id, null);
				} catch (RuntimeException e) {
					return new Decoded(null, null, id, "Schema id " + id + " is a JSON schema, but the payload is not JSON.");
				}
			case "PROTOBUF":
				return new Decoded(null, null, id, "Protobuf (schema id " + id + ") is not decoded; the bytes are shown as they are.");
			default:
				return new Decoded(null, null, id, "Schema id " + id + " has the unknown type " + schema.type() + ".");
		}
	}

	private Resolved resolve(int id) throws IOException {
		RegisteredSchema schema = source.byId(id);
		if (schema == null) {
			return null;
		}
		if (!"AVRO".equals(schema.type())) {
			return new Resolved(schema.type(), null);
		}
		var names = new HashMap<String, AvroSchema>();
		loadReferences(schema, names, new HashSet<>(), 0);
		return new Resolved("AVRO", AvroSchema.parse(schema.schema(), names));
	}

	/** Parses every schema this one refers to, deepest first, so its named types are known. */
	private void loadReferences(RegisteredSchema schema, Map<String, AvroSchema> names, Set<String> seen, int depth)
			throws IOException {
		for (Reference reference : schema.references()) {
			String key = reference.subject() + "/" + reference.version();
			if (!seen.add(key)) {
				continue;
			}
			if (depth >= MAX_REFERENCE_DEPTH) {
				throw new IOException("schema references are nested more than " + MAX_REFERENCE_DEPTH + " deep");
			}
			SubjectSchema referenced = source.version(reference.subject(), reference.version());
			if (referenced == null) {
				throw new IOException("the referenced schema " + key + " is not in the registry");
			}
			loadReferences(referenced.schema(), names, seen, depth + 1);
			AvroSchema.parse(referenced.schema().schema(), names);
		}
	}
}
