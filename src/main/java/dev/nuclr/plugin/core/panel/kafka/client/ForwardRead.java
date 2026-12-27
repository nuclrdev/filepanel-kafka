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
import java.util.List;
import java.util.function.Predicate;

import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.TopicPart;
import dev.nuclr.plugin.core.panel.kafka.client.RecordReader.OffsetGoneException;

/** Reads one partition forwards from an offset, up to a captured end, within a {@link Budget}. */
public final class ForwardRead {

	/** The partition was read up to the captured end. */
	public static final String END = "end";
	/** The asked number of matches was found. */
	public static final String LIMIT = "limit";

	/** @param endedBy {@link #END}, {@link #LIMIT}, or the {@link Budget} limit that stopped the read */
	public record Result(List<KafkaRecord> records, String endedBy) {
	}

	private ForwardRead() {
	}

	/**
	 * @param to exclusive end, captured before reading
	 * @throws OffsetGoneException if {@code from} is outside what the partition holds
	 */
	public static Result read(RecordReader reader, TopicPart part, long from, long to, int limit,
			Predicate<KafkaRecord> filter, Budget budget) throws OffsetGoneException {
		var out = new ArrayList<KafkaRecord>();
		if (from >= to) {
			return new Result(out, END);
		}
		reader.seek(part, from);
		while (true) {
			String stopped = budget.exhausted();
			if (stopped != null) {
				return new Result(out, stopped);
			}
			for (KafkaRecord record : reader.poll(budget.pollMillis())) {
				if (record.offset() >= to) {
					return new Result(out, END);
				}
				budget.count(record);
				if (filter == null || filter.test(record)) {
					out.add(record);
					if (out.size() >= limit) {
						return new Result(out, LIMIT);
					}
				}
			}
			if (reader.position() >= to) {
				return new Result(out, END);
			}
		}
	}
}
