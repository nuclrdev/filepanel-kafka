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

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.TopicListing;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.header.Header;

import dev.nuclr.plugin.core.panel.kafka.connection.ClientConfig;
import dev.nuclr.plugin.core.panel.kafka.connection.KafkaConnectionProfile;
import dev.nuclr.plugin.core.panel.kafka.registry.HttpSchemaRegistry;
import dev.nuclr.plugin.core.panel.kafka.registry.RecordDecoder;
import dev.nuclr.plugin.core.panel.kafka.registry.SchemaSource;

/**
 * {@link KafkaSession} over the Apache Kafka client. The admin client is created once
 * and only asked to describe and list. Each {@link #openReader} makes a new consumer
 * with the read-only settings of {@link ClientConfig}; no producer is ever created.
 */
public final class ClientSession implements KafkaSession {

	/** Above this many topics a listing does not describe them all to learn partition counts. */
	static final int DESCRIBE_LIMIT = 2_000;

	/** A little above the client's own timeouts, so its error is the one reported. */
	private static final long WAIT_MILLIS = ClientConfig.TIMEOUT_MILLIS + 5_000L;

	private final KafkaConnectionProfile profile;
	private final ClientConfig.Secrets secrets;
	private final Admin admin;
	private final SchemaSource schemas;
	private final RecordDecoder decoder;

	private ClientSession(KafkaConnectionProfile profile, ClientConfig.Secrets secrets) throws Exception {
		this.profile = profile;
		this.secrets = secrets == null ? ClientConfig.Secrets.NONE : secrets;
		Map<String, Object> config = ClientConfig.admin(profile, this.secrets);
		this.admin = ContextLoader.call(() -> Admin.create(config));
		this.schemas = profile.hasRegistry() ? new HttpSchemaRegistry(profile, this.secrets.registry()) : null;
		this.decoder = schemas == null ? null : new RecordDecoder(schemas);
	}

	public static KafkaSession open(KafkaConnectionProfile profile, ClientConfig.Secrets secrets) throws Exception {
		return new ClientSession(profile, secrets);
	}

	private static <T> T get(KafkaFuture<T> future) throws Exception {
		try {
			return future.get(WAIT_MILLIS, TimeUnit.MILLISECONDS);
		} catch (ExecutionException e) {
			Throwable cause = e.getCause();
			if (cause instanceof Exception exception) {
				throw exception;
			}
			throw e;
		}
	}

	@Override
	public ClusterInfo cluster() throws Exception {
		DescribeClusterResult result = admin.describeCluster();
		Collection<Node> nodes = get(result.nodes());
		Node controller = get(result.controller());
		var brokers = new ArrayList<Broker>();
		for (Node node : nodes) {
			brokers.add(new Broker(node.id(), node.host(), node.port(), node.rack()));
		}
		brokers.sort(Comparator.comparingInt(Broker::id));
		return new ClusterInfo(get(result.clusterId()), controller == null || controller.id() < 0 ? null : controller.id(),
				brokers);
	}

	@Override
	public List<TopicEntry> topics() throws Exception {
		Collection<TopicListing> listings = get(admin.listTopics(new ListTopicsOptions().listInternal(true)).listings());
		Map<String, Integer> counts = new HashMap<>();
		if (!listings.isEmpty() && listings.size() <= DESCRIBE_LIMIT) {
			var names = new ArrayList<String>();
			for (TopicListing listing : listings) {
				names.add(listing.name());
			}
			// Per topic, not all-or-nothing: a topic this user may list but not describe
			// still shows, without a partition count.
			for (Map.Entry<String, KafkaFuture<TopicDescription>> entry : admin.describeTopics(names).topicNameValues()
					.entrySet()) {
				try {
					counts.put(entry.getKey(), get(entry.getValue()).partitions().size());
				} catch (Exception ignored) {
					// left without a count
				}
			}
		}
		var topics = new ArrayList<TopicEntry>();
		for (TopicListing listing : listings) {
			topics.add(new TopicEntry(listing.name(), listing.isInternal(), counts.getOrDefault(listing.name(), -1)));
		}
		topics.sort(Comparator.comparing(TopicEntry::name, String.CASE_INSENSITIVE_ORDER));
		return topics;
	}

	@Override
	public List<PartitionEntry> partitions(String topic) throws Exception {
		TopicDescription description;
		try {
			// The admin client's metadata request never asks the broker to create a topic.
			description = get(admin.describeTopics(List.of(topic)).topicNameValues().get(topic));
		} catch (UnknownTopicOrPartitionException missing) {
			throw new TopicMissingException(topic);
		}
		var partitions = new ArrayList<PartitionEntry>();
		for (TopicPartitionInfo info : description.partitions()) {
			partitions.add(new PartitionEntry(info.partition(), info.leader() == null ? null : info.leader().id(),
					ids(info.replicas()), ids(info.isr())));
		}
		partitions.sort(Comparator.comparingInt(PartitionEntry::partition));
		return partitions;
	}

	private static List<Integer> ids(List<Node> nodes) {
		var ids = new ArrayList<Integer>();
		if (nodes != null) {
			for (Node node : nodes) {
				ids.add(node.id());
			}
		}
		return ids;
	}

	@Override
	public List<ConfigItem> topicConfig(String topic) throws Exception {
		var resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
		Config config = get(admin.describeConfigs(List.of(resource)).values().get(resource));
		var items = new ArrayList<ConfigItem>();
		for (ConfigEntry entry : config.entries()) {
			items.add(new ConfigItem(entry.name(), entry.isSensitive() ? null : entry.value(),
					entry.source() == ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG));
		}
		items.sort(Comparator.comparing(ConfigItem::name));
		return items;
	}

	private IsolationLevel isolation() {
		return profile.isShowUncommitted() ? IsolationLevel.READ_UNCOMMITTED : IsolationLevel.READ_COMMITTED;
	}

	@Override
	public Map<TopicPart, Long> offsets(Collection<TopicPart> parts, OffsetKind kind) throws Exception {
		return listOffsets(parts, kind == OffsetKind.EARLIEST ? OffsetSpec.earliest() : OffsetSpec.latest());
	}

	@Override
	public Map<TopicPart, Long> offsetsForTime(Collection<TopicPart> parts, long timestampMillis) throws Exception {
		return listOffsets(parts, OffsetSpec.forTimestamp(timestampMillis));
	}

	private Map<TopicPart, Long> listOffsets(Collection<TopicPart> parts, OffsetSpec spec) throws Exception {
		var out = new TreeMap<TopicPart, Long>();
		if (parts.isEmpty()) {
			return out;
		}
		var request = new HashMap<TopicPartition, OffsetSpec>();
		for (TopicPart part : parts) {
			request.put(new TopicPartition(part.topic(), part.partition()), spec);
		}
		Map<TopicPartition, ListOffsetsResultInfo> result = get(
				admin.listOffsets(request, new ListOffsetsOptions(isolation())).all());
		for (Map.Entry<TopicPartition, ListOffsetsResultInfo> entry : result.entrySet()) {
			long offset = entry.getValue().offset();
			// The broker answers -1 when no message is at or after the timestamp asked for.
			out.put(new TopicPart(entry.getKey().topic(), entry.getKey().partition()), offset < 0 ? null : offset);
		}
		return out;
	}

	@Override
	public List<GroupEntry> groups() throws Exception {
		// "valid": the groups of the brokers that answered, rather than nothing when one did not.
		Collection<GroupListing> listings = get(admin.listGroups().valid());
		var groups = new ArrayList<GroupEntry>();
		for (GroupListing listing : listings) {
			groups.add(new GroupEntry(listing.groupId(),
					listing.groupState().map(state -> state.toString()).orElse(""),
					listing.type().map(type -> type.toString()).orElse("")));
		}
		groups.sort(Comparator.comparing(GroupEntry::id, String.CASE_INSENSITIVE_ORDER));
		return groups;
	}

	@Override
	public GroupDetail group(String groupId) throws Exception {
		ConsumerGroupDescription description = get(
				admin.describeConsumerGroups(List.of(groupId)).describedGroups().get(groupId));
		var members = new ArrayList<Member>();
		for (MemberDescription member : description.members()) {
			var assignment = new ArrayList<TopicPart>();
			if (member.assignment() != null) {
				for (TopicPartition partition : member.assignment().topicPartitions()) {
					assignment.add(new TopicPart(partition.topic(), partition.partition()));
				}
			}
			assignment.sort(null);
			members.add(new Member(member.consumerId(), member.clientId(), member.host(), assignment));
		}
		Node coordinator = description.coordinator();
		return new GroupDetail(description.groupId(), String.valueOf(description.groupState()),
				String.valueOf(description.type()), description.partitionAssignor(),
				coordinator == null || coordinator.id() < 0 ? null : coordinator.id(), members);
	}

	@Override
	public Map<String, Map<TopicPart, Long>> committed(Collection<String> groupIds) throws Exception {
		var out = new LinkedHashMap<String, Map<TopicPart, Long>>();
		if (groupIds.isEmpty()) {
			return out;
		}
		var request = new HashMap<String, ListConsumerGroupOffsetsSpec>();
		for (String id : groupIds) {
			request.put(id, new ListConsumerGroupOffsetsSpec());
		}
		Map<String, Map<TopicPartition, OffsetAndMetadata>> result = get(admin.listConsumerGroupOffsets(request).all());
		for (Map.Entry<String, Map<TopicPartition, OffsetAndMetadata>> group : result.entrySet()) {
			var offsets = new TreeMap<TopicPart, Long>();
			for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : group.getValue().entrySet()) {
				if (entry.getValue() != null) {
					offsets.put(new TopicPart(entry.getKey().topic(), entry.getKey().partition()),
							entry.getValue().offset());
				}
			}
			out.put(group.getKey(), offsets);
		}
		return out;
	}

	@Override
	public RecordReader openReader() throws Exception {
		Map<String, Object> config = ClientConfig.consumer(profile, secrets);
		KafkaConsumer<byte[], byte[]> consumer = ContextLoader.call(() -> new KafkaConsumer<>(config));
		return new ConsumerReader(consumer);
	}

	@Override
	public String isolationLevel() {
		return profile.isolationLevel();
	}

	@Override
	public SchemaSource schemas() {
		return schemas;
	}

	@Override
	public RecordDecoder decoder() {
		return decoder;
	}

	@Override
	public void close() {
		try {
			admin.close(Duration.ofSeconds(2));
		} catch (RuntimeException ignored) {
			// closing a client whose brokers are gone
		}
	}

	/** One consumer, one thread: created, used and closed by the operation that asked for it. */
	private static final class ConsumerReader implements RecordReader {

		private final KafkaConsumer<byte[], byte[]> consumer;
		private TopicPartition current;

		ConsumerReader(KafkaConsumer<byte[], byte[]> consumer) {
			this.consumer = consumer;
		}

		@Override
		public void seek(TopicPart part, long offset) {
			var partition = new TopicPartition(part.topic(), part.partition());
			if (!partition.equals(current)) {
				consumer.assign(Set.of(partition));
				current = partition;
			}
			consumer.seek(partition, offset);
		}

		@Override
		public List<KafkaRecord> poll(long timeoutMillis) throws OffsetGoneException {
			var out = new ArrayList<KafkaRecord>();
			try {
				for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(timeoutMillis))) {
					var headers = new ArrayList<KafkaRecord.Header>();
					for (Header header : record.headers()) {
						headers.add(new KafkaRecord.Header(header.key(), header.value()));
					}
					out.add(new KafkaRecord(record.topic(), record.partition(), record.offset(), record.timestamp(),
							String.valueOf(record.timestampType()), record.key(), record.value(), headers));
				}
			} catch (OffsetOutOfRangeException outOfRange) {
				throw new OffsetGoneException(String.valueOf(outOfRange.getMessage()));
			}
			return out;
		}

		@Override
		public long position() {
			return consumer.position(current, Duration.ofMillis(ClientConfig.TIMEOUT_MILLIS));
		}

		@Override
		public void close() {
			// A cancelled operation arrives here interrupted, and Kafka refuses to close on an
			// interrupted thread. The flag is put back once the consumer is released.
			boolean interrupted = Thread.interrupted();
			try {
				consumer.close(Duration.ofSeconds(2));
			} catch (RuntimeException ignored) {
				// closing a consumer whose brokers are gone
			} finally {
				if (interrupted) {
					Thread.currentThread().interrupt();
				}
			}
		}
	}
}
