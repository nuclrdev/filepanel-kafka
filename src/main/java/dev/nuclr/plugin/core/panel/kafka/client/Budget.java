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

import java.util.function.BooleanSupplier;

/**
 * What one read may cost: records scanned, bytes fetched and wall-clock time. It
 * applies to every read, filtered or not, so memory and I/O never grow with the number
 * of partitions or the size of a topic.
 */
public final class Budget {

	public static final String RECORDS = "records";
	public static final String BYTES = "bytes";
	public static final String TIME = "time";
	public static final String CANCELLED = "cancelled";

	private final long maxRecords;
	private final long maxBytes;
	private final long deadlineNanos;
	private final BooleanSupplier cancelled;

	private long records;
	private long bytes;

	public Budget(long maxRecords, long maxBytes, long timeoutMillis, BooleanSupplier cancelled) {
		this.maxRecords = maxRecords;
		this.maxBytes = maxBytes;
		this.deadlineNanos = System.nanoTime() + timeoutMillis * 1_000_000L;
		this.cancelled = cancelled == null ? () -> false : cancelled;
	}

	public void count(KafkaRecord record) {
		records++;
		bytes += record.size();
	}

	public long scanned() {
		return records;
	}

	/** @return {@code null} while there is budget left, else which limit ended it */
	public String exhausted() {
		if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) {
			return CANCELLED;
		}
		if (records >= maxRecords) {
			return RECORDS;
		}
		if (bytes >= maxBytes) {
			return BYTES;
		}
		if (System.nanoTime() - deadlineNanos >= 0) {
			return TIME;
		}
		return null;
	}

	/** Milliseconds a single poll may take: short, so cancel and the deadline are noticed between polls. */
	public long pollMillis() {
		long left = (deadlineNanos - System.nanoTime()) / 1_000_000L;
		return Math.max(1, Math.min(250, left));
	}
}
