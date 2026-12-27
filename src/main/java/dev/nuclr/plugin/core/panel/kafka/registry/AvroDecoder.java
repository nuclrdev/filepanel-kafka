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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Reads Avro binary data into plain maps, lists, strings and numbers, ready to be shown
 * as JSON. Unions come out as their value (not wrapped in their type name), bytes and
 * fixed as base64, and a {@code decimal} as a number.
 *
 * <p>The input is untrusted: every length is checked against what is left, and nesting
 * is limited, so damaged or hostile bytes end in a {@link DecodeException} rather than
 * in a huge allocation or a stack overflow.
 */
public final class AvroDecoder {

	/** The bytes are not data of this schema. */
	public static final class DecodeException extends Exception {

		private static final long serialVersionUID = 1L;

		public DecodeException(String message) {
			super(message);
		}
	}

	private static final int MAX_DEPTH = 100;
	private static final long MAX_BLOCK_ITEMS = 1_000_000L;

	private final ByteBuffer in;

	private AvroDecoder(ByteBuffer in) {
		this.in = in.order(ByteOrder.LITTLE_ENDIAN);
	}

	/**
	 * Decodes {@code length} bytes from {@code offset} as one datum of {@code schema}.
	 *
	 * @throws DecodeException if the bytes do not fit the schema, or bytes are left over
	 */
	public static Object decode(AvroSchema schema, byte[] bytes, int offset, int length) throws DecodeException {
		var decoder = new AvroDecoder(ByteBuffer.wrap(bytes, offset, length));
		Object value;
		try {
			value = decoder.read(schema, 0);
		} catch (java.nio.BufferUnderflowException e) {
			throw new DecodeException("the data ends before the schema is satisfied");
		}
		if (decoder.in.hasRemaining()) {
			throw new DecodeException(decoder.in.remaining() + " bytes are left over after the schema is satisfied");
		}
		return value;
	}

	private Object read(AvroSchema schema, int depth) throws DecodeException {
		if (depth > MAX_DEPTH) {
			throw new DecodeException("the data is nested more than " + MAX_DEPTH + " levels deep");
		}
		switch (schema.kind) {
			case NULL:
				return null;
			case BOOLEAN: {
				byte b = in.get();
				if (b != 0 && b != 1) {
					throw new DecodeException("a boolean is neither 0 nor 1");
				}
				return b == 1;
			}
			case INT: {
				long value = readLong();
				if (value < Integer.MIN_VALUE || value > Integer.MAX_VALUE) {
					throw new DecodeException("an int is out of range");
				}
				return (int) value;
			}
			case LONG:
				return readLong();
			case FLOAT: {
				float value = in.getFloat();
				return Float.isNaN(value) || Float.isInfinite(value) ? String.valueOf(value) : (Object) value;
			}
			case DOUBLE: {
				double value = in.getDouble();
				return Double.isNaN(value) || Double.isInfinite(value) ? String.valueOf(value) : (Object) value;
			}
			case BYTES:
				return bytes(schema, readBytes(length()));
			case FIXED:
				return bytes(schema, readBytes(schema.size));
			case STRING: {
				byte[] raw = readBytes(length());
				try {
					return StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
							.onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(raw)).toString();
				} catch (CharacterCodingException e) {
					throw new DecodeException("a string is not valid UTF-8");
				}
			}
			case ENUM: {
				long index = readLong();
				if (index < 0 || index >= schema.symbols.size()) {
					throw new DecodeException("an enum index is out of range");
				}
				return schema.symbols.get((int) index);
			}
			case UNION: {
				long index = readLong();
				if (index < 0 || index >= schema.branches.size()) {
					throw new DecodeException("a union index is out of range");
				}
				return read(schema.branches.get((int) index), depth + 1);
			}
			case RECORD: {
				Map<String, Object> record = new LinkedHashMap<>();
				for (AvroSchema.Field field : schema.fields) {
					record.put(field.name(), read(field.schema(), depth + 1));
				}
				return record;
			}
			case ARRAY: {
				List<Object> list = new ArrayList<>();
				for (long count = blockCount(); count != 0; count = blockCount()) {
					for (long i = 0; i < count; i++) {
						list.add(read(schema.element, depth + 1));
					}
				}
				return list;
			}
			case MAP: {
				Map<String, Object> map = new LinkedHashMap<>();
				AvroSchema string = AvroSchema.STRING;
				for (long count = blockCount(); count != 0; count = blockCount()) {
					for (long i = 0; i < count; i++) {
						String key = (String) read(string, depth + 1);
						map.put(key, read(schema.element, depth + 1));
					}
				}
				return map;
			}
			default:
				throw new DecodeException("unsupported type " + schema.kind);
		}
	}

	/** Items in the next block of an array or map; a negative count is followed by the block's size in bytes. */
	private long blockCount() throws DecodeException {
		long count = readLong();
		if (count < 0) {
			readLong();
			count = -count;
		}
		// An item can take no bytes at all (an array of nulls), so the bytes left do not
		// bound the count; a plain cap keeps damaged data from looping for minutes.
		if (count > MAX_BLOCK_ITEMS) {
			throw new DecodeException("an array or map claims " + count + " items");
		}
		return count;
	}

	private int length() throws DecodeException {
		long length = readLong();
		if (length < 0 || length > in.remaining()) {
			throw new DecodeException("a length of " + length + " does not fit the " + in.remaining() + " bytes left");
		}
		return (int) length;
	}

	private byte[] readBytes(int length) throws DecodeException {
		if (length < 0 || length > in.remaining()) {
			throw new DecodeException("a fixed of " + length + " bytes does not fit the " + in.remaining() + " bytes left");
		}
		byte[] bytes = new byte[length];
		in.get(bytes);
		return bytes;
	}

	private static Object bytes(AvroSchema schema, byte[] bytes) {
		if ("decimal".equals(schema.logicalType) && bytes.length > 0) {
			return new BigDecimal(new BigInteger(bytes), schema.scale);
		}
		return Base64.getEncoder().encodeToString(bytes);
	}

	/** A zigzag-encoded variable-length long, at most ten bytes. */
	private long readLong() throws DecodeException {
		long raw = 0;
		int shift = 0;
		while (true) {
			byte b = in.get();
			raw |= (long) (b & 0x7F) << shift;
			if ((b & 0x80) == 0) {
				break;
			}
			shift += 7;
			if (shift > 63) {
				throw new DecodeException("a number is longer than ten bytes");
			}
		}
		return (raw >>> 1) ^ -(raw & 1);
	}
}
