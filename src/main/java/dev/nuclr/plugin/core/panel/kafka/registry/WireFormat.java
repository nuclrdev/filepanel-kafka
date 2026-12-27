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

/**
 * The framing registry-aware producers put before a payload: one zero byte, then the
 * schema id as four bytes, big-endian.
 *
 * <p>A zero first byte proves nothing by itself: plenty of binary data starts with one.
 * {@link RecordDecoder} treats bytes as framed only when the id also resolves in the
 * registry and the payload decodes completely with that schema.
 */
public final class WireFormat {

	public static final int HEADER_BYTES = 5;

	private WireFormat() {
	}

	/** @return the schema id the bytes would carry if they are framed, or -1 when they cannot be */
	public static int schemaId(byte[] bytes) {
		if (bytes == null || bytes.length < HEADER_BYTES || bytes[0] != 0) {
			return -1;
		}
		int id = (bytes[1] & 0xFF) << 24 | (bytes[2] & 0xFF) << 16 | (bytes[3] & 0xFF) << 8 | (bytes[4] & 0xFF);
		return id < 0 ? -1 : id;
	}
}
