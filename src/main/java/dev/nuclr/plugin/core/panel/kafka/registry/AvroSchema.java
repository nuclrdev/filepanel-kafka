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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import dev.nuclr.plugin.core.panel.kafka.Json;

/**
 * An Avro schema, parsed just far enough to read data written with it. Records are
 * always decoded with the schema they were written with, so there is no schema
 * resolution, no defaults and no aliases to apply.
 */
public final class AvroSchema {

	public enum Kind {
		NULL, BOOLEAN, INT, LONG, FLOAT, DOUBLE, BYTES, STRING, RECORD, ENUM, ARRAY, MAP, UNION, FIXED
	}

	public record Field(String name, AvroSchema schema) {
	}

	/** The schema text is not valid Avro, or uses a type that is not defined. */
	public static final class SchemaException extends RuntimeException {

		private static final long serialVersionUID = 1L;

		public SchemaException(String message) {
			super(message);
		}
	}

	/** The plain string type, as map keys are. */
	static final AvroSchema STRING = new AvroSchema(Kind.STRING);

	final Kind kind;
	String name;
	List<Field> fields = List.of();
	List<String> symbols = List.of();
	/** Element type of an array, value type of a map. */
	AvroSchema element;
	List<AvroSchema> branches = List.of();
	int size;
	String logicalType;
	int scale;

	private AvroSchema(Kind kind) {
		this.kind = kind;
	}

	public Kind kind() {
		return kind;
	}

	/**
	 * @param names named types already known (from referenced schemas); this schema's own are added
	 */
	public static AvroSchema parse(String text, Map<String, AvroSchema> names) {
		Object json;
		try {
			json = Json.parse(text);
		} catch (RuntimeException e) {
			// A bare type name such as string or com.acme.Order is valid schema text but not JSON.
			json = text.trim();
		}
		return parse(json, null, names);
	}

	private static AvroSchema parse(Object json, String namespace, Map<String, AvroSchema> names) {
		if (json instanceof String type) {
			return named(type, namespace, names);
		}
		if (json instanceof List<?> union) {
			var schema = new AvroSchema(Kind.UNION);
			var branches = new ArrayList<AvroSchema>();
			for (Object branch : union) {
				branches.add(parse(branch, namespace, names));
			}
			schema.branches = branches;
			return schema;
		}
		if (!(json instanceof Map<?, ?> map)) {
			throw new SchemaException("unexpected schema element: " + json);
		}
		Object type = map.get("type");
		if (!(type instanceof String typeName)) {
			// {"type": {...}} and {"type": [...]} wrap another schema.
			return parse(type, namespace, names);
		}
		switch (typeName) {
			case "record", "error" -> {
				var schema = new AvroSchema(Kind.RECORD);
				String space = register(schema, map, namespace, names);
				var fields = new ArrayList<Field>();
				if (map.get("fields") instanceof List<?> list) {
					for (Object item : list) {
						if (item instanceof Map<?, ?> field) {
							fields.add(new Field(String.valueOf(field.get("name")), parse(field.get("type"), space, names)));
						}
					}
				}
				schema.fields = fields;
				return schema;
			}
			case "enum" -> {
				var schema = new AvroSchema(Kind.ENUM);
				register(schema, map, namespace, names);
				var symbols = new ArrayList<String>();
				if (map.get("symbols") instanceof List<?> list) {
					for (Object symbol : list) {
						symbols.add(String.valueOf(symbol));
					}
				}
				schema.symbols = symbols;
				return schema;
			}
			case "fixed" -> {
				var schema = new AvroSchema(Kind.FIXED);
				register(schema, map, namespace, names);
				schema.size = map.get("size") instanceof Number number ? number.intValue() : 0;
				logical(schema, map);
				return schema;
			}
			case "array" -> {
				var schema = new AvroSchema(Kind.ARRAY);
				schema.element = parse(map.get("items"), namespace, names);
				return schema;
			}
			case "map" -> {
				var schema = new AvroSchema(Kind.MAP);
				schema.element = parse(map.get("values"), namespace, names);
				return schema;
			}
			default -> {
				AvroSchema base = named(typeName, namespace, names);
				if (map.get("logicalType") == null || base.kind == Kind.RECORD || base.kind == Kind.ENUM) {
					return base;
				}
				// A primitive with a logical type: a copy, so the shared primitive stays plain.
				var schema = new AvroSchema(base.kind);
				schema.size = base.size;
				schema.name = base.name;
				logical(schema, map);
				return schema;
			}
		}
	}

	private static void logical(AvroSchema schema, Map<?, ?> map) {
		if (map.get("logicalType") instanceof String logical) {
			schema.logicalType = logical;
			schema.scale = map.get("scale") instanceof Number number ? number.intValue() : 0;
		}
	}

	/** Registers a named type under its full name before its fields are parsed, so it may refer to itself. */
	private static String register(AvroSchema schema, Map<?, ?> map, String enclosing, Map<String, AvroSchema> names) {
		String name = String.valueOf(map.get("name"));
		String space = map.get("namespace") instanceof String text ? text : enclosing;
		int dot = name.lastIndexOf('.');
		if (dot >= 0) {
			space = name.substring(0, dot);
		}
		String full = dot >= 0 || space == null || space.isEmpty() ? name : space + "." + name;
		schema.name = full;
		names.put(full, schema);
		return space;
	}

	private static AvroSchema named(String type, String namespace, Map<String, AvroSchema> names) {
		switch (type) {
			case "null":
				return new AvroSchema(Kind.NULL);
			case "boolean":
				return new AvroSchema(Kind.BOOLEAN);
			case "int":
				return new AvroSchema(Kind.INT);
			case "long":
				return new AvroSchema(Kind.LONG);
			case "float":
				return new AvroSchema(Kind.FLOAT);
			case "double":
				return new AvroSchema(Kind.DOUBLE);
			case "bytes":
				return new AvroSchema(Kind.BYTES);
			case "string":
				return new AvroSchema(Kind.STRING);
			default:
				break;
		}
		AvroSchema known = null;
		if (type.indexOf('.') < 0 && namespace != null && !namespace.isEmpty()) {
			known = names.get(namespace + "." + type);
		}
		if (known == null) {
			known = names.get(type);
		}
		if (known == null) {
			throw new SchemaException("the schema uses type '" + type + "', which is not defined in it or its references");
		}
		return known;
	}
}
