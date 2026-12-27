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
package dev.nuclr.plugin.core.panel.kafka.resource;

/**
 * Where a {@link KafkaResource} sits in
 * {@code Explorer -> Connection -> topics / groups -> Topic -> files / messages -> message}.
 */
public enum ResourceKind {
	EXPLORER_ROOT,
	CONNECTION,
	/** The {@code topics/} folder of a connection. */
	TOPICS,
	TOPIC,
	/** The {@code messages/} folder inside a topic. */
	MESSAGES,
	/** One message, as {@code <partition>-<offset>.json}. */
	MESSAGE,
	/** The {@code groups/} folder of a connection. */
	GROUPS,
	/** A virtual file such as {@code _config.json} or a group's file. */
	FILE,
	/** Non-selectable last row saying what the message listing is a sample of. */
	LIMIT_MARKER
}
