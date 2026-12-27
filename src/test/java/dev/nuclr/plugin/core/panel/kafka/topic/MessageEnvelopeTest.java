package dev.nuclr.plugin.core.panel.kafka.topic;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import dev.nuclr.plugin.core.panel.kafka.Json;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaRecord;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaRecord.Header;

class MessageEnvelopeTest {

	private static byte[] utf8(String text) {
		return text.getBytes(StandardCharsets.UTF_8);
	}

	private static KafkaRecord record(byte[] key, byte[] value, List<Header> headers) {
		return new KafkaRecord("orders", 3, 1042, 1_798_362_843_120L, "CreateTime", key, value, headers);
	}

	@Test
	void aJsonMessageKeepsItsPlaceAndItsParts() {
		Map<String, Object> envelope = MessageEnvelope.of(
				record(utf8("order-77"), utf8("{\"id\":77,\"items\":[1,2]}"), List.of()), null, 10_000);
		assertEquals("orders", envelope.get("topic"));
		assertEquals(3, envelope.get("partition"));
		assertEquals(1042L, envelope.get("offset"));
		assertEquals("2026-12-27T09:14:03.120Z", envelope.get("timestamp"));
		assertEquals("order-77", envelope.get("key"));
		assertEquals("utf8", envelope.get("keyEncoding"));
		assertEquals("json", envelope.get("valueEncoding"));
		assertEquals(Map.of("id", 77, "items", List.of(1, 2)), envelope.get("value"));
		assertEquals(false, envelope.get("tombstone"));
		assertEquals(23, envelope.get("valueSize"));
		assertFalse(envelope.containsKey("truncated"));
	}

	@Test
	void aTombstoneIsNotAnEmptyValue() {
		Map<String, Object> tombstone = MessageEnvelope.of(record(utf8("k"), null, List.of()), null, 100);
		assertEquals(true, tombstone.get("tombstone"));
		assertNull(tombstone.get("value"));
		assertTrue(tombstone.containsKey("value"));
		assertFalse(tombstone.containsKey("valueEncoding"));
		assertEquals(0, tombstone.get("valueSize"));

		Map<String, Object> empty = MessageEnvelope.of(record(utf8("k"), new byte[0], List.of()), null, 100);
		assertEquals(false, empty.get("tombstone"));
		assertEquals("", empty.get("value"));
		assertEquals("utf8", empty.get("valueEncoding"));
		assertEquals(0, empty.get("valueSize"));
	}

	@Test
	void aMissingKeyIsNull() {
		Map<String, Object> envelope = MessageEnvelope.of(record(null, utf8("v"), List.of()), null, 100);
		assertNull(envelope.get("key"));
		assertFalse(envelope.containsKey("keyEncoding"));
	}

	@Test
	@SuppressWarnings("unchecked")
	void headersKeepTheirOrderRepeatsNullsAndBinary() {
		var headers = new ArrayList<Header>();
		headers.add(new Header("trace", utf8("abc")));
		headers.add(new Header("trace", utf8("def")));
		headers.add(new Header("empty", null));
		headers.add(new Header("bin", new byte[] { (byte) 0xFF, 0x00, 0x01 }));
		Map<String, Object> envelope = MessageEnvelope.of(record(null, utf8("v"), headers), null, 10_000);
		List<Map<String, Object>> shown = (List<Map<String, Object>>) envelope.get("headers");
		assertEquals(List.of("trace", "trace", "empty", "bin"), shown.stream().map(h -> h.get("key")).toList());
		assertEquals("abc", shown.get(0).get("value"));
		assertEquals("def", shown.get(1).get("value"));
		assertNull(shown.get(2).get("value"));
		assertTrue(shown.get(2).containsKey("value"));
		assertFalse(shown.get(2).containsKey("encoding"));
		assertEquals("base64", shown.get(3).get("encoding"));
		assertEquals("/wAB", shown.get(3).get("value"));
	}

	@Test
	void binaryKeysAndValuesAreBase64() {
		byte[] binary = { 0x00, 0x01, 0x02, (byte) 0xFE };
		Map<String, Object> envelope = MessageEnvelope.of(record(binary, binary, List.of()), null, 10_000);
		assertEquals("base64", envelope.get("keyEncoding"));
		assertEquals("base64", envelope.get("valueEncoding"));
		assertEquals(Base64.getEncoder().encodeToString(binary), envelope.get("value"));
		assertEquals(4, envelope.get("valueSize"));
	}

	@Test
	void textThatOnlyLooksLikeJsonStaysText() {
		Map<String, Object> envelope = MessageEnvelope.of(record(null, utf8("{not json"), List.of()), null, 100);
		assertEquals("utf8", envelope.get("valueEncoding"));
		assertEquals("{not json", envelope.get("value"));
	}

	@Test
	void aLongTextValueIsCutAndMarkedWithItsRealSize() {
		String text = "y".repeat(5_000);
		Map<String, Object> envelope = MessageEnvelope.of(record(null, utf8(text), List.of()), null, 1_000);
		assertEquals(1_000, ((String) envelope.get("value")).length());
		assertEquals(true, envelope.get("truncated"));
		assertEquals(5_000, envelope.get("valueSize"));
	}

	/** The limit counts the characters shown, so base64's extra third is inside it. */
	@Test
	void aLongBinaryValueIsCutSoItsBase64FitsTheLimit() {
		byte[] binary = new byte[9_000];
		binary[0] = (byte) 0xFF;
		Map<String, Object> envelope = MessageEnvelope.of(record(null, binary, List.of()), null, 1_000);
		String shown = (String) envelope.get("value");
		assertTrue(shown.length() <= 1_000, "base64 text is " + shown.length() + " characters");
		assertEquals(true, envelope.get("truncated"));
		assertEquals(9_000, envelope.get("valueSize"));
	}

	@Test
	void aLongJsonValueIsCutAsText() {
		String json = "{\"a\":\"" + "z".repeat(3_000) + "\"}";
		Map<String, Object> envelope = MessageEnvelope.of(record(null, utf8(json), List.of()), null, 500);
		assertEquals(500, ((String) envelope.get("value")).length());
		assertEquals(true, envelope.get("truncated"));
	}

	@Test
	void theEnvelopeIsValidJson() {
		var headers = List.of(new Header("h", null));
		String json = Json.pretty(MessageEnvelope.of(record(utf8("k"), null, headers), null, 100));
		assertTrue(Json.parse(json) instanceof Map<?, ?>);
		assertTrue(json.contains("\"tombstone\" : true"), json);
	}

	@Test
	void theKeyColumnShowsTextAndSummarisesBinary() {
		assertEquals("order-77", MessageEnvelope.keyLabel(record(utf8("order-77"), null, List.of()), null));
		assertEquals("", MessageEnvelope.keyLabel(record(null, null, List.of()), null));
		assertEquals("(3 bytes)", MessageEnvelope.keyLabel(record(new byte[] { 0, 1, 2 }, null, List.of()), null));
		assertEquals("a b", MessageEnvelope.keyLabel(record(utf8("a\nb"), null, List.of()), null));
	}
}
