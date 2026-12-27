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
package dev.nuclr.plugin.core.panel.kafka.client;

import java.util.List;

import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.TopicPart;

/**
 * A consumer for one read operation, used by one thread and closed by that thread.
 * {@code KafkaConsumer} is not thread-safe, so readers are never shared or pooled: F3,
 * quick view, a copy and an agent call each get their own.
 *
 * <p>It can only be pointed at a partition and offset and polled. There is no
 * subscribe, no commit and no group.
 */
public interface RecordReader extends AutoCloseable {

	/** Read this partition, and only it, from {@code offset}. */
	void seek(TopicPart part, long offset);

	/**
	 * @return the next records of the partition last sought, possibly none
	 * @throws OffsetGoneException if the position is outside what the partition holds
	 */
	List<KafkaRecord> poll(long timeoutMillis) throws OffsetGoneException;

	/** The offset the next poll reads from. It moves past aborted records and transaction markers without returning them. */
	long position();

	@Override
	void close();

	/** The position asked for is below the partition's first offset or above its last. */
	final class OffsetGoneException extends Exception {

		private static final long serialVersionUID = 1L;

		public OffsetGoneException(String message) {
			super(message, null, false, false);
		}
	}
}
