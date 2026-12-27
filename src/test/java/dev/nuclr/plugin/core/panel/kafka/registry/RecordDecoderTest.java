package dev.nuclr.plugin.core.panel.kafka.registry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import dev.nuclr.plugin.core.panel.kafka.client.KafkaRecord;
import dev.nuclr.plugin.core.panel.kafka.registry.SchemaSource.Reference;
import dev.nuclr.plugin.core.panel.kafka.registry.SchemaSource.RegisteredSchema;
import dev.nuclr.plugin.core.panel.kafka.registry.SchemaSource.SubjectSchema;
import dev.nuclr.plugin.core.panel.kafka.support.FakeSession.FakeSchemas;
import dev.nuclr.plugin.core.panel.kafka.topic.MessageEnvelope;

class RecordDecoderTest {

	private static final String USER = "{\"type\":\"record\",\"name\":\"User\",\"fields\":"
			+ "[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"age\",\"type\":\"int\"}]}";

	private FakeSchemas schemas;
	private RecordDecoder decoder;

	@BeforeEach
	void setUp() {
		schemas = new FakeSchemas();
		schemas.byId.put(12, new RegisteredSchema("AVRO", USER, List.of()));
		schemas.byId.put(20, new RegisteredSchema("JSON", "{\"type\":\"object\"}", List.of()));
		schemas.byId.put(30, new RegisteredSchema("PROTOBUF", "syntax = \"proto3\";", List.of()));
		decoder = new RecordDecoder(schemas);
	}

	/** Magic byte, schema id, payload. */
	static byte[] framed(int id, byte[] payload) {
		return ByteBuffer.allocate(5 + payload.length).put((byte) 0).putInt(id).put(payload).array();
	}

	/** Avro for {"name": "Ann", "age": 30}: a string (length 3, zigzag 6) and an int (30, zigzag 60). */
	private static byte[] ann() {
		return new byte[] { 6, 'A', 'n', 'n', 60 };
	}

	@Test
	void decodesAnAvroValueByItsSchemaId() {
		RecordDecoder.Decoded decoded = decoder.decode(framed(12, ann()));
		assertEquals(Map.of("name", "Ann", "age", 30), decoded.value());
		assertEquals("avro", decoded.encoding());
		assertEquals(12, decoded.schemaId());
		assertNull(decoded.error());
	}

	@Test
	void aSchemaIsFetchedOnceHoweverManyRecordsUseIt() {
		for (int i = 0; i < 50; i++) {
			assertNotNull(decoder.decode(framed(12, ann())));
		}
		assertEquals(1, schemas.requests);
	}

	@Test
	void jsonSchemaPayloadsAreReadAsJson() {
		RecordDecoder.Decoded decoded = decoder.decode(framed(20, "{\"a\":1}".getBytes(StandardCharsets.UTF_8)));
		assertEquals(Map.of("a", 1), decoded.value());
		assertEquals("jsonschema", decoded.encoding());
	}

	@Test
	void protobufIsLeftAsBytesWithItsSchemaIdAndAReason() {
		RecordDecoder.Decoded decoded = decoder.decode(framed(30, new byte[] { 0, 8, 1 }));
		assertEquals(30, decoded.schemaId());
		assertNull(decoded.value());
		assertTrue(decoded.error().contains("Protobuf"), decoded.error());
	}

	/** Plenty of binary data starts with a zero byte. Without a matching schema it is just bytes. */
	@Test
	void aZeroFirstByteIsNotProofOfFraming() {
		byte[] binary = { 0, 0, 0, 3, (byte) 0xE7, 1, 2, 3 }; // would be schema id 999
		assertNull(decoder.decode(binary), "id 999 is not in the registry");
		assertNull(decoder.decode(new byte[] { 0, 1, 2 }), "too short to carry an id");
		assertNull(decoder.decode(new byte[] { 1, 0, 0, 0, 12, 6 }), "wrong first byte");
		assertNull(decoder.decode("plain text".getBytes(StandardCharsets.UTF_8)));

		Map<String, Object> envelope = MessageEnvelope.of(
				new KafkaRecord("t", 0, 1, 1, "CreateTime", null, binary, List.of()), decoder, 10_000);
		assertEquals("base64", envelope.get("valueEncoding"));
		assertFalse(envelope.containsKey("schemaId"));
		assertFalse(envelope.containsKey("decodeError"));
	}

	@Test
	void anUnknownIdIsAskedForOnceNotPerRecord() {
		byte[] binary = { 0, 0, 0, 3, (byte) 0xE7, 1, 2, 3 };
		for (int i = 0; i < 20; i++) {
			assertNull(decoder.decode(binary));
		}
		assertEquals(1, schemas.requests);
	}

	/** The id resolves but the payload is not data of that schema: every byte is kept, and the reason given. */
	@Test
	void aPayloadThatDoesNotDecodeKeepsItsBytes() {
		byte[] bad = framed(12, new byte[] { 6, 'A' }); // the string is cut short
		RecordDecoder.Decoded decoded = decoder.decode(bad);
		assertNull(decoded.value());
		assertTrue(decoded.error().contains("schema id 12"), decoded.error());

		Map<String, Object> envelope = MessageEnvelope.of(
				new KafkaRecord("t", 0, 1, 1, "CreateTime", null, bad, List.of()), decoder, 10_000);
		assertEquals("base64", envelope.get("valueEncoding"));
		assertEquals(Base64.getEncoder().encodeToString(bad), envelope.get("value"), "the raw bytes, header included");
		assertEquals(12, envelope.get("schemaId"));
		assertTrue(String.valueOf(envelope.get("decodeError")).contains("Does not decode"));
	}

	@Test
	void bytesLeftOverAfterTheSchemaMeanItIsNotThatSchema() {
		byte[] extra = framed(12, new byte[] { 6, 'A', 'n', 'n', 60, 1, 2 });
		assertTrue(decoder.decode(extra).error().contains("left over"));
	}

	/** A registry outage never blocks reading, and costs one request, not one per record. */
	@Test
	void anOutageLeavesRecordsUndecodedWithANote() {
		schemas.down = true;
		byte[] bytes = framed(12, ann());
		for (int i = 0; i < 30; i++) {
			RecordDecoder.Decoded decoded = decoder.decode(bytes);
			assertNull(decoded.value());
			assertTrue(decoded.error().contains("could not be fetched"), decoded.error());
		}
		assertEquals(1, schemas.requests, "the failure is remembered for a while");

		Map<String, Object> envelope = MessageEnvelope.of(
				new KafkaRecord("t", 0, 1, 1, "CreateTime", null, bytes, List.of()), decoder, 10_000);
		assertEquals("base64", envelope.get("valueEncoding"));
		assertEquals(Base64.getEncoder().encodeToString(bytes), envelope.get("value"));
	}

	@Test
	void avroKeysAreDecodedToo() {
		Map<String, Object> envelope = MessageEnvelope.of(
				new KafkaRecord("t", 0, 1, 1, "CreateTime", framed(12, ann()), framed(12, ann()), List.of()), decoder,
				10_000);
		assertEquals("avro", envelope.get("keyEncoding"));
		assertEquals(12, envelope.get("keySchemaId"));
		assertEquals(Map.of("name", "Ann", "age", 30), envelope.get("key"));
		assertEquals("{\"name\":\"Ann\",\"age\":30}", MessageEnvelope.keyLabel(
				new KafkaRecord("t", 0, 1, 1, "CreateTime", framed(12, ann()), null, List.of()), decoder));
	}

	@Test
	void referencedSchemasAreFetchedAndResolved() {
		String money = "{\"type\":\"record\",\"name\":\"Money\",\"namespace\":\"com.acme\",\"fields\":"
				+ "[{\"name\":\"amount\",\"type\":\"long\"}]}";
		String invoice = "{\"type\":\"record\",\"name\":\"Invoice\",\"namespace\":\"com.acme\",\"fields\":"
				+ "[{\"name\":\"total\",\"type\":\"Money\"}]}";
		schemas.subjects.put("money/3", new SubjectSchema("money", 40, 3, new RegisteredSchema("AVRO", money, List.of())));
		schemas.byId.put(41, new RegisteredSchema("AVRO", invoice, List.of(new Reference("com.acme.Money", "money", 3))));
		RecordDecoder.Decoded decoded = decoder.decode(framed(41, new byte[] { 100 })); // zigzag 100 = 50
		assertEquals(Map.of("total", Map.of("amount", 50L)), decoded.value());
	}

	@Test
	void aMissingOrCircularReferenceIsReportedNotLoopedOn() {
		String a = "{\"type\":\"record\",\"name\":\"A\",\"fields\":[{\"name\":\"x\",\"type\":\"int\"}]}";
		schemas.byId.put(50, new RegisteredSchema("AVRO", a, List.of(new Reference("B", "gone", 1))));
		assertTrue(decoder.decode(framed(50, new byte[] { 2 })).error().contains("not in the registry"));

		// a and b refer to each other.
		schemas.subjects.put("a/1", new SubjectSchema("a", 60, 1, new RegisteredSchema("AVRO", a, List.of(new Reference("B", "b", 1)))));
		schemas.subjects.put("b/1", new SubjectSchema("b", 61, 1, new RegisteredSchema("AVRO",
				"{\"type\":\"record\",\"name\":\"B\",\"fields\":[{\"name\":\"y\",\"type\":\"int\"}]}",
				List.of(new Reference("A", "a", 1)))));
		schemas.byId.put(62, new RegisteredSchema("AVRO",
				"{\"type\":\"record\",\"name\":\"C\",\"fields\":[{\"name\":\"b\",\"type\":\"B\"}]}",
				List.of(new Reference("B", "b", 1))));
		assertEquals(Map.of("b", Map.of("y", 1)), decoder.decode(framed(62, new byte[] { 2 })).value());
	}
}
