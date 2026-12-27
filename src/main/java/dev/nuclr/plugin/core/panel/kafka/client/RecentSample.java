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

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import dev.nuclr.plugin.core.panel.kafka.client.Bounds.Range;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.OffsetKind;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.TopicPart;
import dev.nuclr.plugin.core.panel.kafka.client.RecordReader.OffsetGoneException;

/**
 * A bounded recent sample of a topic: about the newest {@code n} messages across its
 * partitions.
 *
 * <p>Kafka has no order across partitions, and timestamps inside a partition can go
 * backwards, so "the newest n" cannot be proven without reading everything. This reads
 * a tail of each partition, merges by timestamp (newest first, then partition, then
 * offset, so the same data always gives the same order), and reads further back only
 * in partitions that may still hold one of the newest n: those whose oldest record
 * read so far is newer than the current n-th. A topic where one partition has all the
 * recent traffic is therefore handled without reading n records of every partition.
 *
 * <p>That pruning is a heuristic for the reason above. With a filter, n counts
 * matches: while there are fewer, every partition not yet read to its beginning is
 * extended, in rounds, until there are n, nothing is left, or the {@link Budget} ends.
 */
public final class RecentSample {

	/** Newest first; partition then offset break ties, so the order is deterministic. */
	public static final Comparator<KafkaRecord> NEWEST_FIRST = Comparator.comparingLong(KafkaRecord::timestamp)
			.reversed().thenComparingInt(KafkaRecord::partition)
			.thenComparing(Comparator.comparingLong(KafkaRecord::offset).reversed());

	/** n matches were found and no partition can hold a newer one. */
	public static final String ENOUGH = "enough";
	/** Every partition was read back to its beginning. */
	public static final String EXHAUSTED = "exhausted";

	static final int MIN_CHUNK = 16;
	static final int MAX_CHUNK = 5_000;

	/**
	 * @param endedBy {@link #ENOUGH}, {@link #EXHAUSTED}, or the {@link Budget} limit that stopped the read
	 * @param scanned records read from the broker, matching or not
	 */
	public record Result(List<KafkaRecord> records, String endedBy, long scanned) {

		/** False when a budget ended the read: there may be newer or more matches that were not seen. */
		public boolean complete() {
			return ENOUGH.equals(endedBy) || EXHAUSTED.equals(endedBy);
		}
	}

	private static final class Part {

		final TopicPart id;
		long begin;
		/** Everything from here up to the captured end has been read. */
		long low;
		long chunk;
		/** Timestamp of the lowest-offset record read so far; {@code null} until one was read. */
		Long oldestTimestamp;

		Part(TopicPart id, Range range, long chunk) {
			this.id = id;
			this.begin = range.begin();
			this.low = range.end();
			this.chunk = chunk;
		}

		boolean exhausted() {
			return low <= begin;
		}
	}

	private RecentSample() {
	}

	/**
	 * @param bounds each partition's range, captured once up front; nothing produced later is read
	 * @param filter which records count, or {@code null} for all
	 */
	public static Result take(KafkaSession session, RecordReader reader, String topic, Map<Integer, Range> bounds,
			int n, Predicate<KafkaRecord> filter, Budget budget) throws Exception {
		var parts = new ArrayList<Part>();
		long chunk = Math.max(MIN_CHUNK, bounds.isEmpty() ? n : (n + bounds.size() - 1) / bounds.size());
		for (Map.Entry<Integer, Range> entry : bounds.entrySet()) {
			parts.add(new Part(new TopicPart(topic, entry.getKey()), entry.getValue(), chunk));
		}
		var top = new ArrayList<KafkaRecord>();
		while (true) {
			Long nth = top.size() >= n ? top.get(n - 1).timestamp() : null;
			var targets = new ArrayList<Part>();
			for (Part part : parts) {
				if (!part.exhausted() && (nth == null || part.oldestTimestamp == null || part.oldestTimestamp > nth)) {
					targets.add(part);
				}
			}
			if (targets.isEmpty()) {
				return new Result(top, top.size() >= n ? ENOUGH : EXHAUSTED, budget.scanned());
			}
			for (Part part : targets) {
				String stopped = budget.exhausted();
				if (stopped != null) {
					return new Result(top, stopped, budget.scanned());
				}
				long from = Math.max(part.begin, part.low - part.chunk);
				List<KafkaRecord> read = readRange(session, reader, part, from, part.low, budget);
				if (read == null) {
					// The budget ended inside the range. What was read is its older end, with a
					// gap up to the tail, so it is left out rather than shown as recent.
					return new Result(top, String.valueOf(budget.exhausted()), budget.scanned());
				}
				if (!read.isEmpty()) {
					part.oldestTimestamp = read.get(0).timestamp();
				}
				part.low = Math.max(from, part.begin);
				part.chunk = Math.min(MAX_CHUNK, part.chunk * 2);
				for (KafkaRecord record : read) {
					if (filter == null || filter.test(record)) {
						top.add(record);
					}
				}
			}
			top.sort(NEWEST_FIRST);
			while (top.size() > n) {
				top.remove(top.size() - 1);
			}
		}
	}

	/**
	 * The records of {@code [from, to)} in offset order, or {@code null} when the budget
	 * ended first. If retention has deleted the start of the range meanwhile, the
	 * partition's beginning is read again and the range is clamped to it.
	 */
	private static List<KafkaRecord> readRange(KafkaSession session, RecordReader reader, Part part, long from, long to,
			Budget budget) throws Exception {
		var out = new ArrayList<KafkaRecord>();
		long start = from;
		reader.seek(part.id, start);
		while (true) {
			if (budget.exhausted() != null) {
				return null;
			}
			List<KafkaRecord> polled;
			try {
				polled = reader.poll(budget.pollMillis());
			} catch (OffsetGoneException gone) {
				long begin = session.offsets(List.of(part.id), OffsetKind.EARLIEST).getOrDefault(part.id, to);
				part.begin = Math.max(part.begin, begin);
				if (begin >= to || begin <= start) {
					// Nothing below the tail is left (or the broker gives no usable beginning):
					// this partition has no more to offer.
					part.begin = Math.max(part.begin, to);
					return out;
				}
				start = begin;
				reader.seek(part.id, start);
				continue;
			}
			for (KafkaRecord record : polled) {
				if (record.offset() >= to) {
					return out;
				}
				budget.count(record);
				out.add(record);
			}
			if (reader.position() >= to) {
				return out;
			}
		}
	}
}
