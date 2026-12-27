package dev.nuclr.plugin.core.panel.kafka.support;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import org.apache.kafka.common.errors.ClusterAuthorizationException;
import org.apache.kafka.common.errors.GroupAuthorizationException;

import dev.nuclr.plugin.core.panel.kafka.client.KafkaRecord;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession;
import dev.nuclr.plugin.core.panel.kafka.client.RecordReader;
import dev.nuclr.plugin.core.panel.kafka.registry.RecordDecoder;
import dev.nuclr.plugin.core.panel.kafka.registry.SchemaSource;

/**
 * An in-memory cluster. Partitions behave as a broker's do where the plugin depends on
 * it: a seek below the first offset or above the end is out of range, a compaction gap
 * returns the next higher record, offsets without a record at the tail (aborted
 * records, transaction markers) are skipped by moving the position, and the first and
 * last offsets are separate lookups that data can change between.
 */
public final class FakeSession implements KafkaSession {

	public static final class Partition {

		public long begin;
		public long end;
		public final TreeMap<Long, KafkaRecord> records = new TreeMap<>();
	}

	public final Map<String, Map<Integer, Partition>> topics = new TreeMap<>();
	public final Set<String> internal = new HashSet<>();
	public final Map<String, GroupDetail> groups = new LinkedHashMap<>();
	public final Map<String, Map<TopicPart, Long>> committed = new HashMap<>();
	public final Map<String, List<ConfigItem>> configs = new HashMap<>();

	/** Lookups that are refused, as missing ACLs are: "config", "groups", "committed", "cluster". */
	public final Set<String> denied = new HashSet<>();
	/** Every lookup made, in order, e.g. "topics", "partitions:orders", "offsets:LATEST". */
	public final List<String> calls = new ArrayList<>();
	public final List<FakeReader> readers = new ArrayList<>();

	/** Polls that come back empty before any record does, as a fetch still in flight. */
	public int emptyPolls;
	/** Records per poll. */
	public int batch = 100;
	/** Run before each poll, to change the partition under a read. */
	public Runnable beforePoll;
	/** Run between the end-offset and the begin-offset lookup of one capture. */
	public Runnable betweenOffsetCalls;
	/** When set, every poll returns nothing and the position never moves: a broker that does not answer. */
	public boolean silent;
	public String isolation = "read_committed";
	public SchemaSource schemas;
	public boolean closed;
	/** When set, every metadata lookup fails with it, as a broker that refuses the login does. */
	public RuntimeException failure;

	private RecordDecoder decoder;

	/** Two topics, an internal one and a consumer group. */
	public static FakeSession sample() {
		var session = new FakeSession();
		session.topic("orders", 3);
		for (int i = 0; i < 12; i++) {
			session.produce("orders", i % 3, "order-" + i, "{\"id\":" + i + "}", 1_000L + i * 10);
		}
		session.topic("payments", 1);
		session.produce("payments", 0, "p1", "paid", 5_000L);
		session.topic("__consumer_offsets", 1);
		session.internal.add("__consumer_offsets");
		session.configs.put("orders", List.of(new ConfigItem("cleanup.policy", "delete", false),
				new ConfigItem("retention.ms", "86400000", true)));
		session.groups.put("billing", new GroupDetail("billing", "Stable", "Classic", "range", 1,
				List.of(new Member("m1", "billing-1", "/10.0.0.5", List.of(new TopicPart("orders", 0),
						new TopicPart("orders", 1), new TopicPart("orders", 2))))));
		var offsets = new TreeMap<TopicPart, Long>();
		offsets.put(new TopicPart("orders", 0), 2L);
		offsets.put(new TopicPart("orders", 1), 4L);
		session.committed.put("billing", offsets);
		session.groups.put("idle", new GroupDetail("idle", "Empty", "Classic", "", 1, List.of()));
		session.committed.put("idle", new TreeMap<>());
		return session;
	}

	public void topic(String name, int partitions) {
		var map = new TreeMap<Integer, Partition>();
		for (int i = 0; i < partitions; i++) {
			map.put(i, new Partition());
		}
		topics.put(name, map);
	}

	public Partition partition(String topic, int partition) {
		return topics.get(topic).get(partition);
	}

	public KafkaRecord produce(String topic, int partition, String key, String value, long timestamp) {
		return produce(topic, partition, key == null ? null : key.getBytes(StandardCharsets.UTF_8),
				value == null ? null : value.getBytes(StandardCharsets.UTF_8), timestamp, List.of());
	}

	public KafkaRecord produce(String topic, int partition, byte[] key, byte[] value, long timestamp,
			List<KafkaRecord.Header> headers) {
		Partition p = partition(topic, partition);
		var record = new KafkaRecord(topic, partition, p.end, timestamp, "CreateTime", key, value, headers);
		p.records.put(p.end, record);
		p.end++;
		return record;
	}

	/** Takes an offset without leaving a readable record there: an aborted record or a transaction marker. */
	public void skipOffset(String topic, int partition) {
		partition(topic, partition).end++;
	}

	/** Removes a record, as compaction does; its offset stays inside the partition's range. */
	public void compact(String topic, int partition, long offset) {
		partition(topic, partition).records.remove(offset);
	}

	/** Deletes everything below {@code newBegin}, as retention does. */
	public void expire(String topic, int partition, long newBegin) {
		Partition p = partition(topic, partition);
		p.records.headMap(newBegin).clear();
		p.begin = Math.max(p.begin, newBegin);
	}

	private void check(String what) {
		if (failure != null) {
			throw failure;
		}
		if (denied.contains(what)) {
			throw "committed".equals(what) || "groups".equals(what) ? new GroupAuthorizationException("denied")
					: new ClusterAuthorizationException("denied");
		}
	}

	@Override
	public ClusterInfo cluster() {
		calls.add("cluster");
		check("cluster");
		return new ClusterInfo("fake-cluster", 1, List.of(new Broker(1, "broker-1", 9092, null)));
	}

	@Override
	public List<TopicEntry> topics() {
		calls.add("topics");
		check("topics");
		var out = new ArrayList<TopicEntry>();
		for (Map.Entry<String, Map<Integer, Partition>> topic : topics.entrySet()) {
			out.add(new TopicEntry(topic.getKey(), internal.contains(topic.getKey()), topic.getValue().size()));
		}
		return out;
	}

	@Override
	public List<PartitionEntry> partitions(String topic) throws TopicMissingException {
		calls.add("partitions:" + topic);
		Map<Integer, Partition> partitions = topics.get(topic);
		if (partitions == null) {
			throw new TopicMissingException(topic);
		}
		var out = new ArrayList<PartitionEntry>();
		for (Integer id : partitions.keySet()) {
			out.add(new PartitionEntry(id, 1, List.of(1), List.of(1)));
		}
		return out;
	}

	@Override
	public List<ConfigItem> topicConfig(String topic) {
		calls.add("config:" + topic);
		check("config");
		return configs.getOrDefault(topic, List.of());
	}

	@Override
	public Map<TopicPart, Long> offsets(Collection<TopicPart> parts, OffsetKind kind) {
		calls.add("offsets:" + kind);
		var out = new TreeMap<TopicPart, Long>();
		for (TopicPart part : parts) {
			Partition p = partition(part.topic(), part.partition());
			out.put(part, kind == OffsetKind.EARLIEST ? p.begin : p.end);
		}
		if (kind == OffsetKind.LATEST && betweenOffsetCalls != null) {
			Runnable run = betweenOffsetCalls;
			betweenOffsetCalls = null;
			run.run();
		}
		return out;
	}

	@Override
	public Map<TopicPart, Long> offsetsForTime(Collection<TopicPart> parts, long timestampMillis) {
		calls.add("offsetsForTime");
		var out = new TreeMap<TopicPart, Long>();
		for (TopicPart part : parts) {
			Long found = null;
			for (KafkaRecord record : partition(part.topic(), part.partition()).records.values()) {
				if (record.timestamp() >= timestampMillis) {
					found = record.offset();
					break;
				}
			}
			out.put(part, found);
		}
		return out;
	}

	@Override
	public List<GroupEntry> groups() {
		calls.add("groups");
		check("groups");
		var out = new ArrayList<GroupEntry>();
		for (GroupDetail group : groups.values()) {
			out.add(new GroupEntry(group.id(), group.state(), group.type()));
		}
		return out;
	}

	@Override
	public GroupDetail group(String groupId) {
		calls.add("group:" + groupId);
		check("groups");
		GroupDetail detail = groups.get(groupId);
		if (detail == null) {
			throw new org.apache.kafka.common.errors.GroupIdNotFoundException("no group " + groupId);
		}
		return detail;
	}

	@Override
	public Map<String, Map<TopicPart, Long>> committed(Collection<String> groupIds) {
		calls.add("committed:" + groupIds.size());
		check("committed");
		var out = new LinkedHashMap<String, Map<TopicPart, Long>>();
		for (String id : groupIds) {
			out.put(id, committed.getOrDefault(id, Map.of()));
		}
		return out;
	}

	@Override
	public RecordReader openReader() {
		calls.add("openReader");
		var reader = new FakeReader();
		readers.add(reader);
		return reader;
	}

	@Override
	public String isolationLevel() {
		return isolation;
	}

	@Override
	public SchemaSource schemas() {
		return schemas;
	}

	@Override
	public RecordDecoder decoder() {
		if (schemas != null && decoder == null) {
			decoder = new RecordDecoder(schemas);
		}
		return decoder;
	}

	@Override
	public void close() {
		closed = true;
	}

	/** Readers opened and not closed: must be zero after every operation. */
	public long openReaders() {
		return readers.stream().filter(reader -> !reader.closed).count();
	}

	public final class FakeReader implements RecordReader {

		public boolean closed;
		public final Thread owner = Thread.currentThread();
		public Thread closedBy;
		public int polls;
		private TopicPart part;
		private long position;

		@Override
		public void seek(TopicPart part, long offset) {
			this.part = part;
			this.position = offset;
		}

		@Override
		public List<KafkaRecord> poll(long timeoutMillis) throws OffsetGoneException {
			polls++;
			if (beforePoll != null) {
				beforePoll.run();
			}
			if (silent) {
				return List.of();
			}
			if (emptyPolls > 0) {
				emptyPolls--;
				return List.of();
			}
			Partition p = partition(part.topic(), part.partition());
			if (position < p.begin || position > p.end) {
				throw new OffsetGoneException("offset " + position + " is out of range [" + p.begin + ", " + p.end + "]");
			}
			var out = new ArrayList<KafkaRecord>();
			for (KafkaRecord record : p.records.tailMap(position, true).values()) {
				out.add(record);
				if (out.size() >= batch) {
					break;
				}
			}
			// Past the last record returned; when nothing is left, past the offsets that hold
			// no readable record, up to the end.
			position = out.isEmpty() ? p.end : out.get(out.size() - 1).offset() + 1;
			return out;
		}

		@Override
		public long position() {
			return position;
		}

		@Override
		public void close() {
			closed = true;
			closedBy = Thread.currentThread();
		}
	}

	/** A registry answering from memory, counting its requests, optionally down. */
	public static final class FakeSchemas implements SchemaSource {

		public final Map<Integer, RegisteredSchema> byId = new HashMap<>();
		public final Map<String, SubjectSchema> subjects = new HashMap<>();
		public boolean down;
		public int requests;

		@Override
		public RegisteredSchema byId(int id) throws IOException {
			requests++;
			if (down) {
				throw new IOException("The schema registry cannot be reached: connection refused");
			}
			return byId.get(id);
		}

		@Override
		public SubjectSchema latest(String subject) throws IOException {
			requests++;
			if (down) {
				throw new IOException("The schema registry cannot be reached: connection refused");
			}
			return subjects.get(subject);
		}

		@Override
		public SubjectSchema version(String subject, int version) throws IOException {
			requests++;
			if (down) {
				throw new IOException("The schema registry cannot be reached: connection refused");
			}
			SubjectSchema found = subjects.get(subject + "/" + version);
			return found != null ? found : subjects.get(subject);
		}
	}
}
