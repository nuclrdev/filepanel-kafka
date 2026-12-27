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
import java.util.Map;
import java.util.TreeMap;

import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.OffsetKind;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.PartitionEntry;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.TopicPart;

/**
 * The first offset and the exclusive end offset of a topic's partitions.
 *
 * <p>Kafka gives one kind of offset per call, so these are two calls and not one
 * snapshot: retention can delete the head of a partition between them. The end is
 * captured first and the beginning is clamped to it, so a span is never negative.
 */
public final class Bounds {

	/** One partition's readable range: {@code begin} inclusive, {@code end} exclusive. */
	public record Range(long begin, long end) {

		public long span() {
			return Math.max(0, end - begin);
		}
	}

	private Bounds() {
	}

	/** Every partition of {@code topic}, or only {@code onlyPartition} when it is not {@code null}. */
	public static Map<Integer, Range> capture(KafkaSession session, String topic, Integer onlyPartition) throws Exception {
		List<PartitionEntry> partitions = session.partitions(topic);
		var parts = new ArrayList<TopicPart>();
		for (PartitionEntry partition : partitions) {
			if (onlyPartition == null || onlyPartition == partition.partition()) {
				parts.add(new TopicPart(topic, partition.partition()));
			}
		}
		return capture(session, parts);
	}

	public static Map<Integer, Range> capture(KafkaSession session, List<TopicPart> parts) throws Exception {
		var ranges = new TreeMap<Integer, Range>();
		if (parts.isEmpty()) {
			return ranges;
		}
		Map<TopicPart, Long> ends = session.offsets(parts, OffsetKind.LATEST);
		Map<TopicPart, Long> begins = session.offsets(parts, OffsetKind.EARLIEST);
		for (TopicPart part : parts) {
			long end = ends.getOrDefault(part, 0L);
			long begin = Math.min(begins.getOrDefault(part, 0L), end);
			ranges.put(part.partition(), new Range(begin, end));
		}
		return ranges;
	}

	public static long totalSpan(Map<Integer, Range> ranges) {
		long total = 0;
		for (Range range : ranges.values()) {
			total += range.span();
		}
		return total;
	}
}
