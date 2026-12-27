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
package dev.nuclr.plugin.core.panel.kafka.topic;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.nuclr.plugin.core.panel.kafka.Json;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaRecord;
import dev.nuclr.plugin.core.panel.kafka.registry.RecordDecoder;

/**
 * One message as a JSON object: where it sits, its key, headers and value, and how each
 * was read. Nothing about the message is lost on the way:
 *
 * <ul>
 * <li>a tombstone (null value) is {@code "tombstone": true} with {@code "value": null};
 * an empty value is {@code ""} with {@code "valueSize": 0};</li>
 * <li>headers are a list, in order, so repeated keys survive, and a header value may be
 * null;</li>
 * <li>keys, values and header values that are not text are base64, and the
 * {@code ...Encoding} field says which reading was used;</li>
 * <li>bytes that carry a schema id but do not decode stay as base64, with
 * {@code decodeError} saying why.</li>
 * </ul>
 *
 * <p>Sizes are limited in characters as they will be shown, so after base64 has made
 * binary a third longer. A cut field is marked {@code truncated}, and {@code valueSize}
 * always gives the real size in bytes.
 */
public final class MessageEnvelope {

	public static final String UTF8 = "utf8";
	public static final String JSON = "json";
	public static final String BASE64 = "base64";

	/** A field as shown: {@code value} is a string, number, boolean, map, list or null. */
	public record Field(Object value, String encoding, Integer schemaId, boolean truncated, String decodeError) {
	}

	private MessageEnvelope() {
	}

	/**
	 * @param decoder  the connection's registry decoder, or {@code null} when it has none
	 * @param maxChars the most characters a key or value may take; header values get a tenth of it
	 */
	public static Map<String, Object> of(KafkaRecord record, RecordDecoder decoder, int maxChars) {
		var envelope = new LinkedHashMap<String, Object>();
		envelope.put("topic", record.topic());
		envelope.put("partition", record.partition());
		envelope.put("offset", record.offset());
		envelope.put("timestamp", timestamp(record.timestamp()));
		envelope.put("timestampType", record.timestampType());

		Field key = field(record.key(), decoder, maxChars);
		envelope.put("key", key.value());
		if (record.key() != null) {
			envelope.put("keyEncoding", key.encoding());
		}
		if (key.schemaId() != null) {
			envelope.put("keySchemaId", key.schemaId());
		}
		if (key.truncated()) {
			envelope.put("keyTruncated", true);
		}
		if (key.decodeError() != null) {
			envelope.put("keyDecodeError", key.decodeError());
		}

		var headers = new ArrayList<Map<String, Object>>();
		int headerChars = Math.max(256, maxChars / 10);
		for (KafkaRecord.Header header : record.headers() == null ? List.<KafkaRecord.Header>of() : record.headers()) {
			var entry = new LinkedHashMap<String, Object>();
			entry.put("key", header.key());
			Field value = field(header.value(), null, headerChars);
			entry.put("value", value.value());
			if (header.value() != null) {
				entry.put("encoding", value.encoding());
			}
			if (value.truncated()) {
				entry.put("truncated", true);
			}
			headers.add(entry);
		}
		envelope.put("headers", headers);

		envelope.put("tombstone", record.value() == null);
		Field value = field(record.value(), decoder, maxChars);
		envelope.put("value", value.value());
		if (record.value() != null) {
			envelope.put("valueEncoding", value.encoding());
		}
		if (value.schemaId() != null) {
			envelope.put("schemaId", value.schemaId());
		}
		envelope.put("valueSize", record.value() == null ? 0 : record.value().length);
		if (value.truncated()) {
			envelope.put("truncated", true);
		}
		if (value.decodeError() != null) {
			envelope.put("decodeError", value.decodeError());
		}
		return envelope;
	}

	/** ISO-8601 in UTC; an empty string when the record has no timestamp. */
	public static String timestamp(long millis) {
		return millis < 0 ? "" : Instant.ofEpochMilli(millis).toString();
	}

	/** The reading of a key, value or header value. */
	public static Field field(byte[] bytes, RecordDecoder decoder, int maxChars) {
		if (bytes == null) {
			return new Field(null, null, null, false, null);
		}
		Integer schemaId = null;
		String error = null;
		if (decoder != null) {
			RecordDecoder.Decoded decoded = decoder.decode(bytes);
			if (decoded != null) {
				schemaId = decoded.schemaId();
				if (decoded.error() == null) {
					return fitted(decoded.value(), decoded.encoding(), schemaId, maxChars);
				}
				// Carries a schema id but did not decode: keep every byte, say why.
				error = decoded.error();
				return base64(bytes, schemaId, error, maxChars);
			}
		}
		String text = text(bytes);
		if (text == null) {
			return base64(bytes, null, null, maxChars);
		}
		if (text.length() > maxChars) {
			return new Field(text.substring(0, maxChars), UTF8, null, true, null);
		}
		String trimmed = text.stripLeading();
		if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
			try {
				return new Field(Json.parse(text), JSON, null, false, null);
			} catch (RuntimeException notJson) {
				// text that merely starts like JSON
			}
		}
		return new Field(text, UTF8, null, false, null);
	}

	/** A decoded value, or its JSON text cut to the limit when it is longer. */
	private static Field fitted(Object value, String encoding, Integer schemaId, int maxChars) {
		String json = Json.compact(value);
		if (json.length() <= maxChars) {
			return new Field(value, encoding, schemaId, false, null);
		}
		return new Field(json.substring(0, maxChars), encoding, schemaId, true, null);
	}

	private static Field base64(byte[] bytes, Integer schemaId, String error, int maxChars) {
		// Four characters per three bytes: cut the bytes so the text fits the limit.
		int maxBytes = Math.max(3, maxChars / 4 * 3);
		boolean cut = bytes.length > maxBytes;
		byte[] shown = cut ? Arrays.copyOf(bytes, maxBytes) : bytes;
		return new Field(Base64.getEncoder().encodeToString(shown), BASE64, schemaId, cut, error);
	}

	/**
	 * The bytes as text when they are valid UTF-8 without control characters other than
	 * tab and line breaks; {@code null} otherwise.
	 */
	static String text(byte[] bytes) {
		String text;
		try {
			text = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
					.onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes)).toString();
		} catch (CharacterCodingException e) {
			return null;
		}
		for (int i = 0; i < text.length(); i++) {
			char c = text.charAt(i);
			if (c < 0x20 && c != '\t' && c != '\n' && c != '\r') {
				return null;
			}
		}
		return text;
	}

	/** The key as one line for the Key column: text as it is, anything else as a short note. */
	public static String keyLabel(KafkaRecord record, RecordDecoder decoder) {
		if (record.key() == null) {
			return "";
		}
		Field key = field(record.key(), decoder, 120);
		String label = key.value() instanceof String text ? text : Json.compact(key.value());
		label = label.replace('\n', ' ').replace('\r', ' ').replace('\t', ' ');
		if (BASE64.equals(key.encoding())) {
			return "(" + record.key().length + " bytes)";
		}
		return label.length() > 80 ? label.substring(0, 80) + "..." : label;
	}
}
