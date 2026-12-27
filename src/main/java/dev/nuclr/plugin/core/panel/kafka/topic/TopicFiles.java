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
package dev.nuclr.plugin.core.panel.kafka.topic;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import dev.nuclr.plugin.core.panel.kafka.Json;
import dev.nuclr.plugin.core.panel.kafka.client.Bounds;
import dev.nuclr.plugin.core.panel.kafka.client.Bounds.Range;
import dev.nuclr.plugin.core.panel.kafka.client.ErrorText;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.Broker;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.ClusterInfo;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.ConfigItem;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.GroupDetail;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.GroupEntry;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.Member;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.OffsetKind;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.PartitionEntry;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.TopicPart;
import dev.nuclr.plugin.core.panel.kafka.registry.SchemaSource;
import dev.nuclr.plugin.core.panel.kafka.registry.SchemaSource.Reference;
import dev.nuclr.plugin.core.panel.kafka.registry.SchemaSource.SubjectSchema;

/**
 * What the virtual files hold: {@code _cluster.json}, a topic's {@code _partitions.json},
 * {@code _config.json}, {@code _consumers.json} and {@code _schema.json}, and a group's
 * file. The same maps answer the agent tools.
 *
 * <p>Each is one lookup, made when the file is opened and not when its folder is listed,
 * and each fails on its own: a user who may read a topic but not its configuration or
 * the consumer groups still browses the messages. {@link #text} turns a failure into a
 * file that says what was refused.
 */
public final class TopicFiles {

	/** Groups whose committed offsets one {@code _consumers.json} asks for. */
	public static final int GROUP_LIMIT = 500;
	/** Groups per batched offsets request. */
	static final int GROUP_BATCH = 50;

	/** Why an offset span is not a message count. */
	public static final String SPAN_NOTE = "offsetSpan is the last offset minus the first, per partition. It is an "
			+ "upper bound, not an exact count: compaction leaves gaps, transaction markers and aborted records take "
			+ "offsets, and the first and last offsets are read in two calls, not one snapshot.";

	/** A lookup that produces a file's content. */
	@FunctionalInterface
	public interface Lookup {
		Object run() throws Exception;
	}

	private TopicFiles() {
	}

	/** The lookup's result as pretty JSON, or a JSON object with the reason it failed. */
	public static String text(Lookup lookup) {
		Object content;
		try {
			content = lookup.run();
		} catch (Exception e) {
			content = Map.of("error", ErrorText.describe(e));
		}
		return Json.pretty(content) + "\n";
	}

	public static Map<String, Object> cluster(KafkaSession session) throws Exception {
		ClusterInfo info = session.cluster();
		var out = new LinkedHashMap<String, Object>();
		out.put("clusterId", info.clusterId());
		out.put("controller", info.controllerId());
		var brokers = new ArrayList<Map<String, Object>>();
		for (Broker broker : info.brokers()) {
			var entry = new LinkedHashMap<String, Object>();
			entry.put("id", broker.id());
			entry.put("host", broker.host());
			entry.put("port", broker.port());
			if (broker.rack() != null) {
				entry.put("rack", broker.rack());
			}
			brokers.add(entry);
		}
		out.put("brokers", brokers);
		out.put("isolation", session.isolationLevel());
		return out;
	}

	public static Map<String, Object> partitions(KafkaSession session, String topic) throws Exception {
		List<PartitionEntry> partitions = session.partitions(topic);
		var parts = new ArrayList<TopicPart>();
		for (PartitionEntry partition : partitions) {
			parts.add(new TopicPart(topic, partition.partition()));
		}
		Map<Integer, Range> ranges = Bounds.capture(session, parts);
		var out = new LinkedHashMap<String, Object>();
		out.put("topic", topic);
		var rows = new ArrayList<Map<String, Object>>();
		for (PartitionEntry partition : partitions) {
			Range range = ranges.getOrDefault(partition.partition(), new Range(0, 0));
			var row = new LinkedHashMap<String, Object>();
			row.put("partition", partition.partition());
			row.put("leader", partition.leader());
			row.put("replicas", partition.replicas());
			row.put("isr", partition.isr());
			row.put("beginOffset", range.begin());
			row.put("endOffset", range.end());
			row.put("offsetSpan", range.span());
			rows.add(row);
		}
		out.put("partitions", rows);
		out.put("offsetSpan", Bounds.totalSpan(ranges));
		out.put("approximate", true);
		out.put("note", SPAN_NOTE);
		out.put("isolation", session.isolationLevel());
		return out;
	}

	public static Map<String, Object> config(KafkaSession session, String topic) throws Exception {
		List<ConfigItem> items = session.topicConfig(topic);
		var out = new LinkedHashMap<String, Object>();
		out.put("topic", topic);
		var overridden = new ArrayList<String>();
		var configs = new TreeMap<String, Object>();
		for (ConfigItem item : items) {
			configs.put(item.name(), item.value());
			if (item.overridden()) {
				overridden.add(item.name());
			}
		}
		out.put("setOnTopic", overridden);
		out.put("configs", configs);
		return out;
	}

	/**
	 * The groups with committed offsets on {@code topic}, with their lag. The costly one:
	 * every group's offsets have to be asked for, so it is capped at {@link #GROUP_LIMIT}
	 * groups and stops at {@code deadlineNanos}, and says when it did.
	 */
	public static Map<String, Object> consumers(KafkaSession session, String topic, long deadlineNanos)
			throws Exception {
		List<GroupEntry> groups = session.groups();
		var out = new LinkedHashMap<String, Object>();
		out.put("topic", topic);
		var found = new ArrayList<Map<String, Object>>();
		int checked = 0;
		String stopped = null;
		Map<TopicPart, Long> ends = null;
		for (int from = 0; from < groups.size(); from += GROUP_BATCH) {
			if (checked >= GROUP_LIMIT) {
				stopped = "only the first " + GROUP_LIMIT + " groups were checked";
				break;
			}
			if (System.nanoTime() - deadlineNanos >= 0) {
				stopped = "the time limit was reached";
				break;
			}
			List<GroupEntry> batch = groups.subList(from, Math.min(groups.size(), from + GROUP_BATCH));
			var ids = new ArrayList<String>();
			for (GroupEntry group : batch) {
				ids.add(group.id());
			}
			Map<String, Map<TopicPart, Long>> committed = session.committed(ids);
			checked += batch.size();
			for (GroupEntry group : batch) {
				var onTopic = new TreeMap<TopicPart, Long>();
				for (Map.Entry<TopicPart, Long> entry : committed.getOrDefault(group.id(), Map.of()).entrySet()) {
					if (entry.getKey().topic().equals(topic)) {
						onTopic.put(entry.getKey(), entry.getValue());
					}
				}
				if (onTopic.isEmpty()) {
					continue;
				}
				if (ends == null) {
					var parts = new ArrayList<TopicPart>();
					for (PartitionEntry partition : session.partitions(topic)) {
						parts.add(new TopicPart(topic, partition.partition()));
					}
					ends = session.offsets(parts, OffsetKind.LATEST);
				}
				var entry = new LinkedHashMap<String, Object>();
				entry.put("group", group.id());
				entry.put("state", group.state());
				lag(entry, onTopic, ends, false);
				found.add(entry);
			}
		}
		out.put("groups", found);
		out.put("groupsChecked", checked);
		out.put("groupsTotal", groups.size());
		out.put("complete", stopped == null);
		if (stopped != null) {
			out.put("stopped", stopped);
		}
		return out;
	}

	/**
	 * A group's state, members and lag. {@code onlyTopic} narrows the offsets to one topic.
	 * A partition the group has not committed on is not listed: it has no lag to report,
	 * which is not the same as a lag of zero.
	 */
	public static Map<String, Object> group(KafkaSession session, String groupId, String onlyTopic) throws Exception {
		GroupDetail detail = session.group(groupId);
		var out = new LinkedHashMap<String, Object>();
		out.put("group", detail.id());
		out.put("state", detail.state());
		out.put("type", detail.type());
		out.put("assignor", detail.assignor());
		out.put("coordinator", detail.coordinatorId());
		var members = new ArrayList<Map<String, Object>>();
		var assigned = new TreeMap<TopicPart, Boolean>();
		for (Member member : detail.members()) {
			var entry = new LinkedHashMap<String, Object>();
			entry.put("memberId", member.memberId());
			entry.put("clientId", member.clientId());
			entry.put("host", member.host());
			var assignment = new ArrayList<String>();
			for (TopicPart part : member.assignment()) {
				assignment.add(part.topic() + "-" + part.partition());
				assigned.put(part, true);
			}
			entry.put("assignment", assignment);
			members.add(entry);
		}
		out.put("members", members);

		var committed = new TreeMap<TopicPart, Long>();
		for (Map.Entry<TopicPart, Long> entry : session.committed(List.of(groupId)).getOrDefault(groupId, Map.of())
				.entrySet()) {
			if (onlyTopic == null || onlyTopic.equals(entry.getKey().topic())) {
				committed.put(entry.getKey(), entry.getValue());
			}
		}
		// Assigned partitions the group has never committed on: listed with nulls, so
		// "no commit yet" is told apart from "caught up".
		var rows = new TreeMap<TopicPart, Long>(committed);
		for (TopicPart part : assigned.keySet()) {
			if (onlyTopic == null || onlyTopic.equals(part.topic())) {
				rows.putIfAbsent(part, null);
			}
		}
		Map<TopicPart, Long> ends = rows.isEmpty() ? Map.of() : session.offsets(new ArrayList<>(rows.keySet()),
				OffsetKind.LATEST);
		lag(out, rows, ends, true);
		return out;
	}

	/** Adds {@code offsets} and {@code totalLag}. A missing commit is {@code committed: null, lag: null}, never zero. */
	private static void lag(Map<String, Object> out, Map<TopicPart, Long> committed, Map<TopicPart, Long> ends,
			boolean withTopic) {
		var rows = new ArrayList<Map<String, Object>>();
		long total = 0;
		for (Map.Entry<TopicPart, Long> entry : committed.entrySet()) {
			var row = new LinkedHashMap<String, Object>();
			if (withTopic) {
				row.put("topic", entry.getKey().topic());
			}
			row.put("partition", entry.getKey().partition());
			Long end = ends.get(entry.getKey());
			Long offset = entry.getValue();
			row.put("committed", offset);
			row.put("endOffset", end);
			Long lag = offset == null || end == null ? null : Math.max(0, end - offset);
			row.put("lag", lag);
			if (lag != null) {
				total += lag;
			}
			rows.add(row);
		}
		out.put("offsets", rows);
		out.put("totalLag", total);
	}

	/**
	 * The latest value and key schemas of a topic under the default subject names,
	 * {@code <topic>-value} and {@code <topic>-key}. With record-name strategies a topic
	 * has no single subject, so there is nothing to show here; records are still decoded,
	 * since that goes by the schema id each one carries.
	 */
	public static Map<String, Object> schema(SchemaSource source, String topic) throws Exception {
		var out = new LinkedHashMap<String, Object>();
		out.put("topic", topic);
		SubjectSchema value = source.latest(topic + "-value");
		SubjectSchema key = source.latest(topic + "-key");
		if (value != null) {
			out.put("value", subject(value));
		}
		if (key != null) {
			out.put("key", subject(key));
		}
		if (value == null && key == null) {
			out.put("note", "The registry has no subject " + topic + "-value or " + topic + "-key. The topic may "
					+ "use another subject naming strategy, or no schema at all. Messages that carry a schema id "
					+ "are decoded either way.");
		}
		return out;
	}

	private static Map<String, Object> subject(SubjectSchema subject) {
		var out = new LinkedHashMap<String, Object>();
		out.put("subject", subject.subject());
		out.put("id", subject.id());
		out.put("version", subject.version());
		out.put("schemaType", subject.schema().type());
		Object schema = subject.schema().schema();
		if (!"PROTOBUF".equals(subject.schema().type())) {
			try {
				schema = Json.parse(subject.schema().schema());
			} catch (RuntimeException notJson) {
				// kept as the text it is
			}
		}
		out.put("schema", schema);
		if (!subject.schema().references().isEmpty()) {
			var references = new ArrayList<Map<String, Object>>();
			for (Reference reference : subject.schema().references()) {
				var entry = new LinkedHashMap<String, Object>();
				entry.put("name", reference.name());
				entry.put("subject", reference.subject());
				entry.put("version", reference.version());
				references.add(entry);
			}
			out.put("references", references);
		}
		return out;
	}
}
