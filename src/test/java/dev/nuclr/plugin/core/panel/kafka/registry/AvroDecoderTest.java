package dev.nuclr.plugin.core.panel.kafka.registry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.junit.jupiter.api.Test;

import dev.nuclr.plugin.core.panel.kafka.Json;

/** Our decoder, checked against bytes written by Apache Avro itself. */
class AvroDecoderTest {

	private static final String ORDER = """
			{"type":"record","name":"Order","namespace":"com.acme","fields":[
			  {"name":"id","type":"long"},
			  {"name":"customer","type":"string"},
			  {"name":"paid","type":"boolean"},
			  {"name":"total","type":"double"},
			  {"name":"ratio","type":"float"},
			  {"name":"count","type":"int"},
			  {"name":"note","type":["null","string"],"default":null},
			  {"name":"status","type":{"type":"enum","name":"Status","symbols":["NEW","PAID","SENT"]}},
			  {"name":"tags","type":{"type":"array","items":"string"}},
			  {"name":"attributes","type":{"type":"map","values":"long"}},
			  {"name":"blob","type":"bytes"},
			  {"name":"hash","type":{"type":"fixed","name":"Hash","size":4}},
			  {"name":"price","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}},
			  {"name":"address","type":{"type":"record","name":"Address","fields":[
			      {"name":"city","type":"string"},{"name":"zip","type":["null","string"]}]}},
			  {"name":"billing","type":["null","Address"]},
			  {"name":"lines","type":{"type":"array","items":{"type":"record","name":"Line","fields":[
			      {"name":"sku","type":"string"},{"name":"qty","type":"int"},{"name":"status","type":"Status"}]}}}
			]}""";

	private static byte[] write(Schema schema, Object datum) throws Exception {
		var out = new ByteArrayOutputStream();
		BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
		new GenericDatumWriter<>(schema).write(datum, encoder);
		encoder.flush();
		return out.toByteArray();
	}

	private static Object decode(String schema, byte[] bytes) throws Exception {
		return AvroDecoder.decode(AvroSchema.parse(schema, new HashMap<>()), bytes, 0, bytes.length);
	}

	@Test
	@SuppressWarnings("unchecked")
	void decodesEveryTypeAsApacheAvroWroteIt() throws Exception {
		Schema schema = new Schema.Parser().parse(ORDER);
		Schema addressSchema = schema.getField("address").schema();
		Schema lineSchema = schema.getField("lines").schema().getElementType();
		Schema statusSchema = schema.getField("status").schema();

		GenericRecord address = new GenericData.Record(addressSchema);
		address.put("city", "Brisbane");
		address.put("zip", null);
		GenericRecord billing = new GenericData.Record(addressSchema);
		billing.put("city", "Sydney");
		billing.put("zip", "2000");
		GenericRecord line = new GenericData.Record(lineSchema);
		line.put("sku", "A-1");
		line.put("qty", -3);
		line.put("status", new GenericData.EnumSymbol(statusSchema, "SENT"));

		GenericRecord order = new GenericData.Record(schema);
		order.put("id", 9_007_199_254_740_993L);
		order.put("customer", "Zo\u00eb \u4e16\u754c");
		order.put("paid", true);
		order.put("total", 1234.5);
		order.put("ratio", 0.25f);
		order.put("count", -42);
		order.put("note", "fragile");
		order.put("status", new GenericData.EnumSymbol(statusSchema, "PAID"));
		order.put("tags", List.of("a", "b"));
		order.put("attributes", Map.of("weight", 12L));
		order.put("blob", ByteBuffer.wrap(new byte[] { 1, 2, 3 }));
		order.put("hash", new GenericData.Fixed(schema.getField("hash").schema(), new byte[] { 9, 8, 7, 6 }));
		order.put("price", ByteBuffer.wrap(new BigDecimal("-19.99").unscaledValue().toByteArray()));
		order.put("address", address);
		order.put("billing", billing);
		order.put("lines", List.of(line));

		Map<String, Object> decoded = (Map<String, Object>) decode(ORDER, write(schema, order));
		assertEquals(9_007_199_254_740_993L, decoded.get("id"));
		assertEquals("Zo\u00eb \u4e16\u754c", decoded.get("customer"));
		assertEquals(true, decoded.get("paid"));
		assertEquals(1234.5, decoded.get("total"));
		assertEquals(0.25f, decoded.get("ratio"));
		assertEquals(-42, decoded.get("count"));
		assertEquals("fragile", decoded.get("note"), "a union shows its value, not a wrapper");
		assertEquals("PAID", decoded.get("status"));
		assertEquals(List.of("a", "b"), decoded.get("tags"));
		assertEquals(Map.of("weight", 12L), decoded.get("attributes"));
		assertEquals("AQID", decoded.get("blob"));
		assertEquals("CQgHBg==", decoded.get("hash"));
		assertEquals(new BigDecimal("-19.99"), decoded.get("price"));
		assertEquals("Brisbane", ((Map<String, Object>) decoded.get("address")).get("city"));
		assertEquals(null, ((Map<String, Object>) decoded.get("address")).get("zip"));
		assertEquals("2000", ((Map<String, Object>) decoded.get("billing")).get("zip"));
		assertEquals(Map.of("sku", "A-1", "qty", -3, "status", "SENT"), ((List<Object>) decoded.get("lines")).get(0));
		assertEquals(List.of("id", "customer", "paid", "total", "ratio", "count", "note", "status", "tags", "attributes",
				"blob", "hash", "price", "address", "billing", "lines"), List.copyOf(decoded.keySet()),
				"fields keep the schema's order");
		// And the whole thing is showable as JSON.
		assertTrue(Json.compact(decoded).contains("\"city\":\"Brisbane\""));
	}

	@Test
	void decodesARecursiveType() throws Exception {
		String schemaText = """
				{"type":"record","name":"Node","fields":[
				  {"name":"value","type":"int"},{"name":"next","type":["null","Node"]}]}""";
		Schema schema = new Schema.Parser().parse(schemaText);
		GenericRecord tail = new GenericData.Record(schema);
		tail.put("value", 2);
		tail.put("next", null);
		GenericRecord head = new GenericData.Record(schema);
		head.put("value", 1);
		head.put("next", tail);
		assertEquals("{\"value\":1,\"next\":{\"value\":2,\"next\":null}}", Json.compact(decode(schemaText, write(schema, head))));
	}

	@Test
	void decodesPrimitiveAndLongArraysWrittenInBlocks() throws Exception {
		assertEquals("hello", decode("\"string\"", write(Schema.create(Schema.Type.STRING), "hello")));
		assertEquals(Long.MIN_VALUE, decode("\"long\"", write(Schema.create(Schema.Type.LONG), Long.MIN_VALUE)));
		assertEquals(Long.MAX_VALUE, decode("\"long\"", write(Schema.create(Schema.Type.LONG), Long.MAX_VALUE)));

		String arrayText = "{\"type\":\"array\",\"items\":\"int\"}";
		Schema array = new Schema.Parser().parse(arrayText);
		var numbers = new java.util.ArrayList<Integer>();
		for (int i = 0; i < 5_000; i++) {
			numbers.add(i - 2_500);
		}
		assertEquals(numbers, decode(arrayText, write(array, numbers)));
	}

	@Test
	void namedTypesFromAReferencedSchemaAreUsed() throws Exception {
		var names = new HashMap<String, AvroSchema>();
		AvroSchema.parse("{\"type\":\"record\",\"name\":\"Money\",\"namespace\":\"com.acme\",\"fields\":"
				+ "[{\"name\":\"amount\",\"type\":\"long\"},{\"name\":\"currency\",\"type\":\"string\"}]}", names);
		String invoiceText = "{\"type\":\"record\",\"name\":\"Invoice\",\"namespace\":\"com.acme\",\"fields\":"
				+ "[{\"name\":\"total\",\"type\":\"Money\"},{\"name\":\"tax\",\"type\":\"com.acme.Money\"}]}";
		AvroSchema invoice = AvroSchema.parse(invoiceText, names);

		Schema.Parser parser = new Schema.Parser();
		Schema money = parser.parse("{\"type\":\"record\",\"name\":\"Money\",\"namespace\":\"com.acme\",\"fields\":"
				+ "[{\"name\":\"amount\",\"type\":\"long\"},{\"name\":\"currency\",\"type\":\"string\"}]}");
		Schema schema = parser.parse(invoiceText);
		GenericRecord total = new GenericData.Record(money);
		total.put("amount", 500L);
		total.put("currency", "AUD");
		GenericRecord tax = new GenericData.Record(money);
		tax.put("amount", 50L);
		tax.put("currency", "AUD");
		GenericRecord record = new GenericData.Record(schema);
		record.put("total", total);
		record.put("tax", tax);
		byte[] bytes = write(schema, record);
		assertEquals("{\"total\":{\"amount\":500,\"currency\":\"AUD\"},\"tax\":{\"amount\":50,\"currency\":\"AUD\"}}",
				Json.compact(AvroDecoder.decode(invoice, bytes, 0, bytes.length)));
	}

	@Test
	void anUndefinedTypeIsASchemaError() {
		AvroSchema.SchemaException e = assertThrows(AvroSchema.SchemaException.class, () -> AvroSchema.parse(
				"{\"type\":\"record\",\"name\":\"A\",\"fields\":[{\"name\":\"b\",\"type\":\"Missing\"}]}", new HashMap<>()));
		assertTrue(e.getMessage().contains("Missing"), e.getMessage());
	}

	@Test
	void bytesThatDoNotFitTheSchemaAreRefusedNotGuessedAt() throws Exception {
		Schema schema = new Schema.Parser().parse(ORDER);
		String simple = "{\"type\":\"record\",\"name\":\"S\",\"fields\":[{\"name\":\"a\",\"type\":\"string\"}]}";
		byte[] good = write(new Schema.Parser().parse(simple), new org.apache.avro.generic.GenericRecordBuilder(
				new Schema.Parser().parse(simple)).set("a", "hello").build());

		// Cut short.
		assertThrows(AvroDecoder.DecodeException.class, () -> decode(simple, Arrays.copyOf(good, good.length - 2)));
		// Bytes left over.
		byte[] longer = Arrays.copyOf(good, good.length + 3);
		AvroDecoder.DecodeException left = assertThrows(AvroDecoder.DecodeException.class, () -> decode(simple, longer));
		assertTrue(left.getMessage().contains("left over"), left.getMessage());
		// A length far beyond the data: no huge allocation, just a refusal.
		assertThrows(AvroDecoder.DecodeException.class,
				() -> decode(simple, new byte[] { (byte) 0xFE, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x0F }));
		// Random bytes against a rich schema.
		var random = new java.util.Random(7);
		for (int i = 0; i < 200; i++) {
			byte[] noise = new byte[1 + random.nextInt(64)];
			random.nextBytes(noise);
			try {
				decode(ORDER, noise);
			} catch (AvroDecoder.DecodeException expected) {
				// refused is the right answer; succeeding is possible but rare, and harmless
			}
		}
		assertTrue(schema.getFields().size() > 10);
	}

	@Test
	void anArrayClaimingAbsurdlyManyItemsIsRefusedQuickly() {
		// An array of nulls: every item takes no bytes, so only the count can stop it.
		byte[] bytes = { (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x10 };
		long started = System.nanoTime();
		assertThrows(AvroDecoder.DecodeException.class, () -> decode("{\"type\":\"array\",\"items\":\"null\"}", bytes));
		assertTrue((System.nanoTime() - started) / 1_000_000 < 2_000);
	}
}
