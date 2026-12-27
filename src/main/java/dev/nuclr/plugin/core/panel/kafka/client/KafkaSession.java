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

import java.util.Collection;
import java.util.List;
import java.util.Map;

import dev.nuclr.plugin.core.panel.kafka.registry.RecordDecoder;
import dev.nuclr.plugin.core.panel.kafka.registry.SchemaSource;

/**
 * Everything the plugin can ask of a cluster. There is no method that writes: no
 * produce, no create or delete, no commit, no offset reset. The admin client behind
 * the lookups is shared and thread-safe; readers are per operation (see
 * {@link RecordReader}).
 *
 * <p>The types here are the plugin's own, so tests answer from memory without a broker.
 */
public interface KafkaSession extends AutoCloseable {

	record Broker(int id, String host, int port, String rack) {
	}

	record ClusterInfo(String clusterId, Integer controllerId, List<Broker> brokers) {
	}

	/** {@code partitions} is -1 when the cluster has too many topics to describe them all in a listing. */
	record TopicEntry(String name, boolean internal, int partitions) {
	}

	record PartitionEntry(int partition, Integer leader, List<Integer> replicas, List<Integer> isr) {
	}

	record TopicPart(String topic, int partition) implements Comparable<TopicPart> {

		@Override
		public int compareTo(TopicPart other) {
			int byTopic = topic.compareTo(other.topic);
			return byTopic != 0 ? byTopic : Integer.compare(partition, other.partition);
		}
	}

	/** {@code overridden} marks a value set on the topic itself rather than inherited. */
	record ConfigItem(String name, String value, boolean overridden) {
	}

	record GroupEntry(String id, String state, String type) {
	}

	record Member(String memberId, String clientId, String host, List<TopicPart> assignment) {
	}

	record GroupDetail(String id, String state, String type, String assignor, Integer coordinatorId,
			List<Member> members) {
	}

	enum OffsetKind {
		/** The first offset the partition still holds. */
		EARLIEST,
		/** The exclusive end: one past the last readable message, under the session's isolation level. */
		LATEST
	}

	/** The topic does not exist. Nothing was created by asking. */
	final class TopicMissingException extends Exception {

		private static final long serialVersionUID = 1L;

		public TopicMissingException(String topic) {
			super("Topic '" + topic + "' does not exist.");
		}
	}

	ClusterInfo cluster() throws Exception;

	List<TopicEntry> topics() throws Exception;

	/** @throws TopicMissingException if there is no such topic */
	List<PartitionEntry> partitions(String topic) throws Exception;

	List<ConfigItem> topicConfig(String topic) throws Exception;

	/** One batched call. Beginning and end are two calls, so together they are never one snapshot. */
	Map<TopicPart, Long> offsets(Collection<TopicPart> parts, OffsetKind kind) throws Exception;

	/**
	 * The first offset at or after {@code timestampMillis} per partition. A partition with
	 * no such message maps to {@code null}.
	 */
	Map<TopicPart, Long> offsetsForTime(Collection<TopicPart> parts, long timestampMillis) throws Exception;

	List<GroupEntry> groups() throws Exception;

	GroupDetail group(String groupId) throws Exception;

	/** Committed offsets of several groups in one call. A partition a group never committed is simply absent. */
	Map<String, Map<TopicPart, Long>> committed(Collection<String> groupIds) throws Exception;

	/** A consumer for one operation; the caller closes it on the thread that used it. */
	RecordReader openReader() throws Exception;

	/** {@code read_committed} or {@code read_uncommitted}: what readers and end offsets go by. */
	String isolationLevel();

	/** The connection's schema registry, or {@code null} when it has none. */
	SchemaSource schemas();

	/** Decodes registry-framed keys and values, or {@code null} when there is no registry. */
	RecordDecoder decoder();

	@Override
	void close();
}
