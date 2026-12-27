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
import java.util.Map;
import java.util.function.BooleanSupplier;

import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.OffsetKind;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.TopicPart;
import dev.nuclr.plugin.core.panel.kafka.client.RecordReader.OffsetGoneException;

/**
 * Fetches exactly one message: the one at a given partition and offset, or none.
 *
 * <p>After a seek the broker returns the next record it has, which after compaction is
 * a higher offset, and after retention nothing at all. Another message is never
 * returned in place of the one asked for.
 *
 * <p>An empty poll proves nothing: the fetch may just not have arrived. Absence is
 * reported only when confirmed, by a record with a higher offset, by the reader's
 * position having passed the offset (an aborted record or a transaction marker), by
 * the seek being out of range, or by the partition's bounds, read again, excluding the
 * offset. Running out of time without any of these is a timeout, which says nothing
 * about the message.
 */
public final class MessageFetch {

	/** Confirmed: the partition does not hold a message at this offset. */
	public static final class MessageGoneException extends Exception {

		private static final long serialVersionUID = 1L;

		public MessageGoneException(String message) {
			super(message);
		}
	}

	/** The broker did not answer in time; whether the message exists is unknown. */
	public static final class FetchTimeoutException extends Exception {

		private static final long serialVersionUID = 1L;

		public FetchTimeoutException(String message) {
			super(message);
		}
	}

	private MessageFetch() {
	}

	public static KafkaRecord fetch(KafkaSession session, RecordReader reader, TopicPart part, long offset,
			long timeoutMillis, BooleanSupplier cancelled) throws Exception {
		long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
		String where = part.topic() + " partition " + part.partition() + " offset " + offset;
		boolean boundsChecked = false;
		reader.seek(part, offset);
		while (true) {
			if (cancelled != null && cancelled.getAsBoolean()) {
				throw new FetchTimeoutException("Cancelled.");
			}
			long left = (deadline - System.nanoTime()) / 1_000_000L;
			if (left <= 0) {
				throw new FetchTimeoutException("The broker did not answer in time for " + where
						+ ". Whether the message still exists is not known; try again.");
			}
			List<KafkaRecord> polled;
			try {
				polled = reader.poll(Math.min(250, left));
			} catch (OffsetGoneException gone) {
				throw new MessageGoneException(describeGone(session, part, offset, where));
			}
			for (KafkaRecord record : polled) {
				if (record.offset() == offset) {
					return record;
				}
				if (record.offset() > offset) {
					throw new MessageGoneException("The message at " + where + " no longer exists: it was removed by "
							+ "compaction. The next message in the partition is at offset " + record.offset() + ".");
				}
			}
			if (reader.position() > offset) {
				throw new MessageGoneException("There is no readable message at " + where
						+ ": the offset belongs to an aborted transaction or a transaction marker.");
			}
			if (!boundsChecked) {
				// Asked once, after the first empty poll: an offset at the very end of the
				// partition is not out of range for the broker, it just never arrives.
				boundsChecked = true;
				Long end = session.offsets(List.of(part), OffsetKind.LATEST).get(part);
				if (end != null && offset >= end) {
					throw new MessageGoneException("There is no message at " + where
							+ " yet: the partition ends at offset " + end + " (exclusive).");
				}
			}
		}
	}

	/** Why an out-of-range offset holds no message: expired, or beyond the end. */
	public static String describeGone(KafkaSession session, TopicPart part, long offset, String where) {
		try {
			Map<TopicPart, Long> begin = session.offsets(List.of(part), OffsetKind.EARLIEST);
			Map<TopicPart, Long> end = session.offsets(List.of(part), OffsetKind.LATEST);
			Long first = begin.get(part);
			Long last = end.get(part);
			if (first != null && offset < first) {
				return "The message at " + where + " no longer exists: it expired. The partition now starts at offset "
						+ first + ".";
			}
			if (last != null && offset >= last) {
				return "There is no message at " + where + ": the partition ends at offset " + last + " (exclusive).";
			}
		} catch (Exception ignored) {
			// The reason could not be looked up; the absence itself is still confirmed.
		}
		return "The message at " + where + " no longer exists (compacted or expired).";
	}
}
