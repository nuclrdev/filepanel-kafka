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
import java.util.List;

/**
 * A schema registry with the Confluent API, as far as reading needs it: a schema by id
 * to decode a record, and a subject's schema by version for the schema file and for
 * references.
 */
public interface SchemaSource {

	/** Another schema this one uses by name. */
	record Reference(String name, String subject, int version) {
	}

	/** @param type {@code AVRO}, {@code JSON} or {@code PROTOBUF} */
	record RegisteredSchema(String type, String schema, List<Reference> references) {
	}

	record SubjectSchema(String subject, int id, int version, RegisteredSchema schema) {
	}

	/**
	 * @return the schema, or {@code null} when the registry has no such id
	 * @throws IOException if the registry cannot be reached or refuses the login
	 */
	RegisteredSchema byId(int id) throws IOException;

	/** @return the subject's latest version, or {@code null} when there is no such subject */
	SubjectSchema latest(String subject) throws IOException;

	/** @return that version of the subject, or {@code null} when there is none */
	SubjectSchema version(String subject, int version) throws IOException;
}
