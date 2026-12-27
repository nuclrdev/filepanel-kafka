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
package dev.nuclr.plugin.core.panel.kafka.actions;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import dev.nuclr.platform.plugin.NuclrPluginCallback;
import dev.nuclr.plugin.core.panel.kafka.Json;
import dev.nuclr.plugin.core.panel.kafka.client.Bounds;
import dev.nuclr.plugin.core.panel.kafka.client.Bounds.Range;
import dev.nuclr.plugin.core.panel.kafka.client.Budget;
import dev.nuclr.plugin.core.panel.kafka.client.ErrorText;
import dev.nuclr.plugin.core.panel.kafka.client.ForwardRead;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaRecord;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.GroupEntry;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.PartitionEntry;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.TopicEntry;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.TopicMissingException;
import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.TopicPart;
import dev.nuclr.plugin.core.panel.kafka.client.MessageFetch;
import dev.nuclr.plugin.core.panel.kafka.client.RecentSample;
import dev.nuclr.plugin.core.panel.kafka.client.RecordReader;
import dev.nuclr.plugin.core.panel.kafka.client.RecordReader.OffsetGoneException;
import dev.nuclr.plugin.core.panel.kafka.connection.ConnectionProfileStore;
import dev.nuclr.plugin.core.panel.kafka.connection.KafkaConnectionProfile;
import dev.nuclr.plugin.core.panel.kafka.registry.RecordDecoder;
import dev.nuclr.plugin.core.panel.kafka.topic.MessageEnvelope;
import dev.nuclr.plugin.core.panel.kafka.topic.TopicFiles;
import lombok.extern.slf4j.Slf4j;

/**
 * Runs the actions this plugin declares in {@code actions.json}: listing saved
 * connections, topics and consumer groups, describing a topic, counting and peeking at
 * messages, and reporting a group's lag.
 *
 * <p>Every action is a read. {@link KafkaSession} offers no write to call, readers join
 * no consumer group and commit nothing, and a topic that does not exist is reported as
 * missing rather than created.
 *
 * <p>Actions need no pane, selection or open resource, so they behave the same on the
 * headless plugin instance the commander keeps for them.
 *
 * <p>Error messages go back to whoever asked - often an agent - so they say what to
 * do next, not just what went wrong.
 */
@Slf4j
public final class KafkaActions {

	/** Connects a saved profile. Production shares the plugin instance's registry and secret prompts. */
	@FunctionalInterface
	public interface Opener {

		/**
		 * @param profile the saved connection
		 * @return the session, or {@code null} if the user dismissed a secret prompt
		 * @throws Exception if no broker can be reached or the credentials are refused
		 */
		KafkaSession open(KafkaConnectionProfile profile) throws Exception;
	}

	public static final String CONNECTIONS_LIST = "kafka.connections.list";
	public static final String TOPICS_LIST = "kafka.topics.list";
	public static final String TOPIC_DESCRIBE = "kafka.topic.describe";
	public static final String COUNT = "kafka.count";
	public static final String PEEK = "kafka.peek";
	public static final String GROUPS_LIST = "kafka.groups.list";
	public static final String GROUP_LAG = "kafka.group.lag";

	/** Every action id this class handles; must match actions.json exactly. */
	public static final Set<String> IDS = Set.of(CONNECTIONS_LIST, TOPICS_LIST, TOPIC_DESCRIBE, COUNT, PEEK,
			GROUPS_LIST, GROUP_LAG);

	static final int DEFAULT_LIST_LIMIT = 500;
	static final int MAX_LIST_LIMIT = 5000;
	/** Topics above which kafka.topics.list refuses to add message estimates. */
	static final int COUNT_TOPIC_LIMIT = 200;
	static final int DEFAULT_LIMIT = 20;
	static final int MAX_LIMIT = 1000;
	/** Characters of one key or value in an answer, unless the caller asks for more. */
	static final int DEFAULT_VALUE_CHARS = 4_000;
	static final int MAX_VALUE_CHARS = 1_000_000;
	/** Rough budget for the messages of one answer, as JSON text; messages past it are left out, with truncated set. */
	static final int MAX_MESSAGES_CHARS = 1_000_000;

	/** What one peek may read from the brokers, whatever was asked for. */
	static final long SCAN_RECORDS = 100_000;
	static final long SCAN_BYTES = 64L * 1024 * 1024;
	static final long SCAN_MILLIS = 30_000;
	static final long CONSUMERS_MILLIS = 20_000;

	static final String SAMPLE_NOTE = "A bounded recent sample, newest first by timestamp. Kafka has no order across "
			+ "partitions and timestamps can go backwards within one, so this is not a proven newest N. When "
			+ "'complete' is false a limit ended the read and newer or more matches may exist.";

	private static final long POLL_MILLIS = 250;

	private final ConnectionProfileStore store;
	private final Opener opener;
	private final Consumer<String> forget;

	/**
	 * @param store  where saved connection profiles are read from
	 * @param opener connects a profile
	 * @param forget drops a profile's session after the broker refused its credentials, so
	 *               the next call connects (and asks) afresh
	 */
	public KafkaActions(ConnectionProfileStore store, Opener opener, Consumer<String> forget) {
		this.store = store;
		this.opener = opener;
		this.forget = forget;
	}

	/**
	 * @param actionType the action id passed to {@code act}
	 * @return {@code true} if {@link #run} handles it
	 */
	public static boolean handles(String actionType) {
		return actionType != null && IDS.contains(actionType);
	}

	/**
	 * Run an action and report through the callback: {@code onResult} then
	 * {@code onComplete} on success, {@code onError} otherwise.
	 */
	public void run(String id, Map<String, Object> args, NuclrPluginCallback callback) {
		Map<String, Object> arguments = args == null ? Map.of() : args;
		try {
			Map<String, Object> result = switch (id) {
				case CONNECTIONS_LIST -> connectionsList();
				case TOPICS_LIST -> topicsList(arguments, callback);
				case TOPIC_DESCRIBE -> topicDescribe(arguments, callback);
				case COUNT -> count(arguments, callback);
				case PEEK -> peek(arguments, callback);
				case GROUPS_LIST -> groupsList(arguments, callback);
				case GROUP_LAG -> groupLag(arguments, callback);
				default -> throw new ActionException("Unknown action '" + id + "'.");
			};
			callback.onResult(result);
			callback.onComplete();
		} catch (ActionException e) {
			callback.onError(e.getMessage(), e);
		} catch (Exception e) {
			log.warn("Action {} failed: {}", id, ErrorText.describe(e));
			callback.onError(id + " failed: " + ErrorText.describe(e), e);
		}
	}

	// =========================================================================
	// kafka.connections.list
	// =========================================================================

	private Map<String, Object> connectionsList() {
		var connections = new ArrayList<Map<String, Object>>();
		for (KafkaConnectionProfile profile : store.loadAll()) {
			var connection = new LinkedHashMap<String, Object>();
			connection.put("id", profile.getId());
			connection.put("name", profile.getName());
			connection.put("bootstrapServers", profile.displayTarget());
			connection.put("securityProtocol", profile.effectiveProtocol().name());
			connection.put("saslMechanism",
					profile.effectiveProtocol().sasl() ? profile.effectiveMechanism().kafkaName() : null);
			connection.put("username", profile.effectiveProtocol().sasl() ? blankToNull(profile.getUsername()) : null);
			connection.put("schemaRegistry", profile.hasRegistry());
			connection.put("isolation", profile.isolationLevel());
			connections.add(connection);
		}
		connections.sort(Comparator.comparing(c -> String.valueOf(c.get("name")), String.CASE_INSENSITIVE_ORDER));
		var result = new LinkedHashMap<String, Object>();
		result.put("connections", connections);
		return result;
	}

	// =========================================================================
	// kafka.topics.list
	// =========================================================================

	private Map<String, Object> topicsList(Map<String, Object> args, NuclrPluginCallback callback) throws Exception {
		KafkaConnectionProfile profile = profile(text(args, "connection", true));
		Pattern nameLike = wildcard(text(args, "nameLike", false));
		int limit = integer(args, "limit", DEFAULT_LIST_LIMIT, 1, MAX_LIST_LIMIT);
		boolean includeInternal = bool(args, "includeInternal", false);
		boolean withCounts = bool(args, "withCounts", false);

		return call(profile, callback, session -> {
			var matching = new ArrayList<TopicEntry>();
			for (TopicEntry topic : session.topics()) {
				if ((includeInternal || !isInternal(topic)) && (nameLike == null || nameLike.matcher(topic.name()).matches())) {
					matching.add(topic);
				}
			}
			boolean truncated = matching.size() > limit;
			List<TopicEntry> shown = truncated ? matching.subList(0, limit) : matching;
			Map<String, Long> spans = null;
			if (withCounts) {
				if (shown.size() > COUNT_TOPIC_LIMIT) {
					throw new ActionException("withCounts is limited to " + COUNT_TOPIC_LIMIT + " topics and "
							+ shown.size() + " match. Narrow the list with nameLike or limit, or use kafka.count on "
							+ "the topics you care about.");
				}
				spans = spans(session, shown);
			}
			var topics = new ArrayList<Map<String, Object>>();
			for (TopicEntry topic : shown) {
				var entry = new LinkedHashMap<String, Object>();
				entry.put("name", topic.name());
				entry.put("partitions", topic.partitions() < 0 ? null : topic.partitions());
				if (topic.internal()) {
					entry.put("internal", true);
				}
				if (spans != null) {
					entry.put("offsetSpan", spans.get(topic.name()));
				}
				topics.add(entry);
			}
			var result = new LinkedHashMap<String, Object>();
			result.put("topics", topics);
			result.put("returned", topics.size());
			result.put("truncated", truncated);
			if (spans != null) {
				result.put("approximate", true);
				result.put("note", TopicFiles.SPAN_NOTE);
			}
			return result;
		});
	}

	/** Kafka's own bookkeeping topics, by flag or by the names Confluent and Redpanda tools use. */
	public static boolean isInternal(TopicEntry topic) {
		return topic.internal() || topic.name().startsWith("__") || topic.name().equals("_schemas");
	}

	/** The offset span of each topic, from two batched calls for all of them. */
	private static Map<String, Long> spans(KafkaSession session, List<TopicEntry> topics) throws Exception {
		var parts = new ArrayList<TopicPart>();
		for (TopicEntry topic : topics) {
			for (int partition = 0; partition < topic.partitions(); partition++) {
				parts.add(new TopicPart(topic.name(), partition));
			}
		}
		var spans = new LinkedHashMap<String, Long>();
		if (parts.isEmpty()) {
			return spans;
		}
		Map<TopicPart, Long> ends = session.offsets(parts, KafkaSession.OffsetKind.LATEST);
		Map<TopicPart, Long> begins = session.offsets(parts, KafkaSession.OffsetKind.EARLIEST);
		for (TopicPart part : parts) {
			long end = ends.getOrDefault(part, 0L);
			long begin = Math.min(begins.getOrDefault(part, 0L), end);
			spans.merge(part.topic(), end - begin, Long::sum);
		}
		return spans;
	}

	// =========================================================================
	// kafka.topic.describe
	// =========================================================================

	private Map<String, Object> topicDescribe(Map<String, Object> args, NuclrPluginCallback callback) throws Exception {
		KafkaConnectionProfile profile = profile(text(args, "connection", true));
		String topic = text(args, "topic", true);
		return call(profile, callback, session -> {
			Map<String, Object> result = new LinkedHashMap<>(TopicFiles.partitions(session, topic));
			// Each part fails on its own: a user who may read the topic but not its
			// configuration still gets the partitions.
			try {
				Map<String, Object> config = TopicFiles.config(session, topic);
				result.put("setOnTopic", config.get("setOnTopic"));
				result.put("configs", config.get("configs"));
			} catch (Exception e) {
				result.put("configs", null);
				result.put("configsNote", ErrorText.describe(e));
			}
			if (session.schemas() == null) {
				result.put("schemaNote", "This connection has no schema registry.");
			} else {
				try {
					Map<String, Object> schema = TopicFiles.schema(session.schemas(), topic);
					schema.remove("topic");
					result.put("schema", schema);
				} catch (Exception e) {
					result.put("schema", null);
					result.put("schemaNote", ErrorText.describe(e));
				}
			}
			return result;
		});
	}

	// =========================================================================
	// kafka.count
	// =========================================================================

	private Map<String, Object> count(Map<String, Object> args, NuclrPluginCallback callback) throws Exception {
		KafkaConnectionProfile profile = profile(text(args, "connection", true));
		String topic = text(args, "topic", true);
		Integer partition = optionalInteger(args, "partition", 0, Integer.MAX_VALUE);
		Long fromTime = time(args, "fromTime");
		Long toTime = time(args, "toTime");
		if (fromTime != null && toTime != null && toTime < fromTime) {
			throw new ActionException("'toTime' is before 'fromTime'.");
		}
		return call(profile, callback, session -> {
			Map<Integer, Range> bounds = bounds(session, topic, partition);
			var parts = new ArrayList<TopicPart>();
			for (Integer id : bounds.keySet()) {
				parts.add(new TopicPart(topic, id));
			}
			// "No message at or after this time" comes back as null, and means the end.
			Map<TopicPart, Long> fromOffsets = fromTime == null ? Map.of() : session.offsetsForTime(parts, fromTime);
			Map<TopicPart, Long> toOffsets = toTime == null ? Map.of() : session.offsetsForTime(parts, toTime);
			var rows = new ArrayList<Map<String, Object>>();
			long total = 0;
			for (Map.Entry<Integer, Range> entry : bounds.entrySet()) {
				Range range = entry.getValue();
				TopicPart part = new TopicPart(topic, entry.getKey());
				long from = range.begin();
				long to = range.end();
				if (fromTime != null) {
					Long offset = fromOffsets.get(part);
					from = clamp(offset == null ? range.end() : offset, range);
				}
				if (toTime != null) {
					Long offset = toOffsets.get(part);
					to = clamp(offset == null ? range.end() : offset, range);
				}
				long span = Math.max(0, to - from);
				total += span;
				var row = new LinkedHashMap<String, Object>();
				row.put("partition", entry.getKey());
				row.put("beginOffset", range.begin());
				row.put("endOffset", range.end());
				if (fromTime != null || toTime != null) {
					row.put("fromOffset", from);
					row.put("toOffset", to);
				}
				row.put("offsetSpan", span);
				rows.add(row);
			}
			var result = new LinkedHashMap<String, Object>();
			result.put("topic", topic);
			result.put("offsetSpan", total);
			result.put("approximate", true);
			result.put("partitions", rows);
			result.put("note", fromTime == null && toTime == null ? TopicFiles.SPAN_NOTE
					: TopicFiles.SPAN_NOTE + " A time range is an estimate on any topic: it runs from the first "
							+ "message at or after each time, and messages with out-of-order timestamps fall on "
							+ "the wrong side.");
			result.put("isolation", session.isolationLevel());
			return result;
		});
	}

	private static long clamp(long offset, Range range) {
		return Math.max(range.begin(), Math.min(range.end(), offset));
	}

	/** A topic's ranges, with a missing topic or partition reported in words that say what to do. */
	private static Map<Integer, Range> bounds(KafkaSession session, String topic, Integer partition) throws Exception {
		Map<Integer, Range> bounds;
		try {
			bounds = Bounds.capture(session, topic, partition);
		} catch (TopicMissingException missing) {
			throw new ActionException("Topic '" + topic + "' does not exist (nothing was created). Use "
					+ "kafka.topics.list to see the topics of this connection.");
		}
		if (bounds.isEmpty() && partition != null) {
			throw new ActionException("Topic '" + topic + "' has no partition " + partition
					+ "; kafka.topic.describe lists its partitions.");
		}
		return bounds;
	}

	// =========================================================================
	// kafka.peek
	// =========================================================================

	private Map<String, Object> peek(Map<String, Object> args, NuclrPluginCallback callback) throws Exception {
		KafkaConnectionProfile profile = profile(text(args, "connection", true));
		String topic = text(args, "topic", true);
		int limit = integer(args, "limit", DEFAULT_LIMIT, 1, MAX_LIMIT);
		Integer partition = optionalInteger(args, "partition", 0, Integer.MAX_VALUE);
		Long offset = optionalLong(args, "offset");
		Long fromTime = time(args, "fromTime");
		String keyEquals = text(args, "keyEquals", false);
		String contains = text(args, "contains", false);
		int valueChars = integer(args, "maxValueChars", DEFAULT_VALUE_CHARS, 100, MAX_VALUE_CHARS);
		if (offset != null && partition == null) {
			throw new ActionException("'offset' needs 'partition': offsets are per partition.");
		}
		if (offset != null && fromTime != null) {
			throw new ActionException("Give either 'offset' or 'fromTime', not both.");
		}

		return call(profile, callback, session -> {
			Map<Integer, Range> bounds = bounds(session, topic, partition);
			RecordDecoder decoder = session.decoder();
			Predicate<KafkaRecord> filter = filter(keyEquals, contains, decoder);
			var budget = new Budget(SCAN_RECORDS, SCAN_BYTES, SCAN_MILLIS, callback::isCancelled);
			var result = new LinkedHashMap<String, Object>();
			result.put("topic", topic);
			List<KafkaRecord> records;
			String endedBy;
			boolean complete;
			// The reader lives and dies on this thread; it is never shared.
			try (RecordReader reader = session.openReader()) {
				if (offset != null) {
					TopicPart part = new TopicPart(topic, partition);
					Range range = bounds.get(partition);
					ForwardRead.Result read;
					try {
						read = ForwardRead.read(reader, part, offset, range.end(), limit, filter, budget);
					} catch (OffsetGoneException gone) {
						throw new ActionException(MessageFetch.describeGone(session, part, offset,
								topic + " partition " + partition + " offset " + offset));
					}
					records = read.records();
					endedBy = read.endedBy();
					complete = ForwardRead.END.equals(endedBy) || ForwardRead.LIMIT.equals(endedBy);
					result.put("mode", "fromOffset");
					result.put("order", "by offset, oldest first");
					result.put("requestedOffset", offset);
					if (offset >= range.end()) {
						result.put("note", "The partition ends at offset " + range.end()
								+ " (exclusive); there is no message at offset " + offset + " yet.");
					} else if (filter == null && !records.isEmpty() && records.get(0).offset() != offset) {
						// Never present another message as the one asked for.
						result.put("requestedOffsetMissing", true);
						result.put("note", "There is no message at offset " + offset + " (compacted away, part of "
								+ "an aborted transaction, or a transaction marker). The first message after it "
								+ "is at offset " + records.get(0).offset() + ".");
					}
				} else if (fromTime != null) {
					var parts = new ArrayList<TopicPart>();
					for (Integer id : bounds.keySet()) {
						parts.add(new TopicPart(topic, id));
					}
					Map<TopicPart, Long> starts = session.offsetsForTime(parts, fromTime);
					var merged = new ArrayList<KafkaRecord>();
					endedBy = ForwardRead.END;
					for (TopicPart part : parts) {
						Long start = starts.get(part);
						if (start == null) {
							continue; // no message at or after that time in this partition
						}
						Range range = bounds.get(part.partition());
						ForwardRead.Result read;
						try {
							read = ForwardRead.read(reader, part, Math.max(start, range.begin()), range.end(), limit,
									filter, budget);
						} catch (OffsetGoneException gone) {
							continue; // retention removed that stretch between the two lookups
						}
						merged.addAll(read.records());
						if (!ForwardRead.END.equals(read.endedBy()) && !ForwardRead.LIMIT.equals(read.endedBy())) {
							endedBy = read.endedBy();
							break;
						}
						if (ForwardRead.LIMIT.equals(read.endedBy())) {
							endedBy = ForwardRead.LIMIT;
						}
					}
					merged.sort(Comparator.comparingLong(KafkaRecord::timestamp).thenComparingInt(KafkaRecord::partition)
							.thenComparingLong(KafkaRecord::offset));
					records = merged.size() > limit ? new ArrayList<>(merged.subList(0, limit)) : merged;
					complete = ForwardRead.END.equals(endedBy) || ForwardRead.LIMIT.equals(endedBy);
					result.put("mode", "fromTime");
					result.put("order", "by timestamp, oldest first");
					result.put("note", "Each partition is read from its first message at or after fromTime. Messages "
							+ "with out-of-order timestamps can be missing or appear early.");
				} else {
					RecentSample.Result sample = RecentSample.take(session, reader, topic, bounds, limit, filter, budget);
					records = sample.records();
					endedBy = sample.endedBy();
					complete = sample.complete();
					result.put("mode", "recent");
					result.put("order", "by timestamp, newest first");
					result.put("note", SAMPLE_NOTE);
				}
			}
			putMessages(result, records, decoder, valueChars);
			result.put("complete", complete);
			result.put("endedBy", endedBy);
			result.put("scanned", budget.scanned());
			result.put("isolation", session.isolationLevel());
			return result;
		});
	}

	/** The records an agent asked for by key or by text, or {@code null} for all of them. */
	static Predicate<KafkaRecord> filter(String keyEquals, String contains, RecordDecoder decoder) {
		if (keyEquals == null && contains == null) {
			return null;
		}
		return record -> {
			if (keyEquals != null && !keyEquals.equals(plain(record.key(), decoder))) {
				return false;
			}
			if (contains != null) {
				String key = plain(record.key(), decoder);
				String value = plain(record.value(), decoder);
				return key != null && key.contains(contains) || value != null && value.contains(contains);
			}
			return true;
		};
	}

	/** A key or value as the text a filter is matched against: decoded when it has a schema; {@code null} for binary. */
	private static String plain(byte[] bytes, RecordDecoder decoder) {
		if (bytes == null) {
			return null;
		}
		MessageEnvelope.Field field = MessageEnvelope.field(bytes, decoder, Integer.MAX_VALUE);
		if (MessageEnvelope.BASE64.equals(field.encoding())) {
			return null;
		}
		return field.value() instanceof String text ? text : Json.compact(field.value());
	}

	/** {@code messages}, {@code returned} and {@code truncated}, keeping to {@link #MAX_MESSAGES_CHARS}. */
	private static void putMessages(Map<String, Object> result, List<KafkaRecord> records, RecordDecoder decoder,
			int valueChars) {
		var messages = new ArrayList<Object>();
		long budget = MAX_MESSAGES_CHARS;
		boolean truncated = false;
		for (KafkaRecord record : records) {
			Map<String, Object> envelope = MessageEnvelope.of(record, decoder, valueChars);
			long size = Json.compact(envelope).length();
			if (size > budget) {
				truncated = true;
				break;
			}
			budget -= size;
			messages.add(envelope);
		}
		result.put("messages", messages);
		result.put("returned", messages.size());
		result.put("truncated", truncated);
	}

	// =========================================================================
	// kafka.groups.list / kafka.group.lag
	// =========================================================================

	private Map<String, Object> groupsList(Map<String, Object> args, NuclrPluginCallback callback) throws Exception {
		KafkaConnectionProfile profile = profile(text(args, "connection", true));
		Pattern nameLike = wildcard(text(args, "nameLike", false));
		int limit = integer(args, "limit", DEFAULT_LIST_LIMIT, 1, MAX_LIST_LIMIT);
		return call(profile, callback, session -> {
			var groups = new ArrayList<Map<String, Object>>();
			boolean truncated = false;
			for (GroupEntry group : session.groups()) {
				if (nameLike != null && !nameLike.matcher(group.id()).matches()) {
					continue;
				}
				if (groups.size() >= limit) {
					truncated = true;
					break;
				}
				var entry = new LinkedHashMap<String, Object>();
				entry.put("group", group.id());
				entry.put("state", blankToNull(group.state()));
				entry.put("type", blankToNull(group.type()));
				groups.add(entry);
			}
			var result = new LinkedHashMap<String, Object>();
			result.put("groups", groups);
			result.put("returned", groups.size());
			result.put("truncated", truncated);
			return result;
		});
	}

	private Map<String, Object> groupLag(Map<String, Object> args, NuclrPluginCallback callback) throws Exception {
		KafkaConnectionProfile profile = profile(text(args, "connection", true));
		String group = text(args, "group", true);
		String topic = text(args, "topic", false);
		return call(profile, callback, session -> {
			Map<String, Object> result = TopicFiles.group(session, group, topic);
			result.put("note", "lag is the partition's end offset minus the committed offset. A partition with "
					+ "'committed': null has no commit from this group yet, which is not a lag of zero.");
			result.put("isolation", session.isolationLevel());
			return result;
		});
	}

	// =========================================================================
	// Connections and calls
	// =========================================================================

	@FunctionalInterface
	private interface SessionWork<T> {
		T run(KafkaSession session) throws Exception;
	}

	/**
	 * Run {@code work} against the profile's cluster on a thread of its own, so a Cancel
	 * from the caller is answered at once; the abandoned work is interrupted, and closes
	 * its own reader on its own thread. The shared admin client is never closed here.
	 */
	private <T> T call(KafkaConnectionProfile profile, NuclrPluginCallback callback, SessionWork<T> work)
			throws Exception {
		KafkaSession session = connect(profile);
		checkCancelled(callback);
		var task = new FutureTask<T>(() -> work.run(session));
		Thread.ofVirtual().name("kafka-action").start(task);
		while (true) {
			try {
				return task.get(POLL_MILLIS, TimeUnit.MILLISECONDS);
			} catch (TimeoutException e) {
				if (callback.isCancelled()) {
					task.cancel(true);
					throw new ActionException("Cancelled.");
				}
			} catch (ExecutionException e) {
				Throwable cause = e.getCause();
				if (cause instanceof ActionException action) {
					throw action;
				}
				if (cause instanceof TopicMissingException missing) {
					throw new ActionException(missing.getMessage() + " Nothing was created. Use kafka.topics.list to "
							+ "see the topics of this connection.");
				}
				if (ErrorText.isAuthenticationFailure(cause)) {
					forget.accept(profile.getId());
				}
				throw new ActionException(profile.getName() + ": " + ErrorText.describe(cause), cause);
			}
		}
	}

	private KafkaSession connect(KafkaConnectionProfile profile) throws ActionException {
		KafkaSession session;
		try {
			session = opener.open(profile);
		} catch (Exception e) {
			throw new ActionException("Cannot connect to " + profile.getName() + ": " + ErrorText.describe(e), e);
		}
		if (session == null) {
			throw new ActionException("Not connected to " + profile.getName() + ": it needs a password or other "
					+ "secret, none is stored and the prompt was dismissed. Ask the user to enter it, or to open the "
					+ "connection once in the Kafka panel with 'Remember' ticked.");
		}
		return session;
	}

	/** Find a saved connection by id, or by name ignoring case. */
	KafkaConnectionProfile profile(String reference) throws ActionException {
		List<KafkaConnectionProfile> profiles = store.loadAll();
		for (KafkaConnectionProfile profile : profiles) {
			if (reference.equals(profile.getId())) {
				return profile;
			}
		}
		List<KafkaConnectionProfile> byName = profiles.stream()
				.filter(profile -> reference.equalsIgnoreCase(profile.getName()))
				.toList();
		if (byName.size() == 1) {
			return byName.get(0);
		}
		String names = profiles.stream().map(KafkaConnectionProfile::getName).collect(Collectors.joining(", "));
		if (byName.isEmpty()) {
			throw new ActionException("No saved connection '" + reference + "'. Saved connections: "
					+ (names.isEmpty() ? "none - ask the user to add one in the Kafka panel (F7)." : names + "."));
		}
		throw new ActionException("'" + reference + "' matches " + byName.size()
				+ " saved connections; use the id from kafka.connections.list instead.");
	}

	// =========================================================================
	// Shared helpers
	// =========================================================================

	private static void checkCancelled(NuclrPluginCallback callback) throws ActionException {
		if (callback.isCancelled()) {
			throw new ActionException("Cancelled.");
		}
	}

	private static String blankToNull(String text) {
		return text == null || text.isBlank() ? null : text;
	}

	/** A name pattern with {@code *} wildcards, matched ignoring case; {@code null} for none. */
	static Pattern wildcard(String pattern) {
		if (pattern == null) {
			return null;
		}
		var pieces = new ArrayList<String>();
		for (String piece : pattern.split("\\*", -1)) {
			pieces.add(piece.isEmpty() ? "" : Pattern.quote(piece));
		}
		return Pattern.compile(String.join(".*", pieces), Pattern.CASE_INSENSITIVE);
	}

	/** A moment as ISO-8601 text ({@code 2026-12-27T09:00:00Z}) or as epoch milliseconds; {@code null} when absent. */
	static Long time(Map<String, Object> args, String name) throws ActionException {
		Object value = args.get(name);
		if (value == null) {
			return null;
		}
		if (value instanceof Number number) {
			return number.longValue();
		}
		if (value instanceof String text && !text.isBlank()) {
			try {
				return Instant.parse(text.trim()).toEpochMilli();
			} catch (DateTimeParseException e) {
				try {
					return Long.parseLong(text.trim());
				} catch (NumberFormatException notMillis) {
					throw new ActionException("Argument '" + name + "' must be an ISO-8601 time such as "
							+ "2026-12-27T09:00:00Z, or epoch milliseconds.");
				}
			}
		}
		throw new ActionException("Argument '" + name + "' must be an ISO-8601 time or epoch milliseconds.");
	}

	static String text(Map<String, Object> args, String name, boolean required) throws ActionException {
		Object value = args.get(name);
		if (value instanceof String text && !text.isBlank()) {
			return text;
		}
		if (value != null && !(value instanceof String)) {
			throw new ActionException("Argument '" + name + "' must be a string.");
		}
		if (required) {
			throw new ActionException("Missing argument '" + name + "'.");
		}
		return null;
	}

	static boolean bool(Map<String, Object> args, String name, boolean defaultValue) throws ActionException {
		Object value = args.get(name);
		if (value == null) {
			return defaultValue;
		}
		if (value instanceof Boolean flag) {
			return flag;
		}
		throw new ActionException("Argument '" + name + "' must be true or false.");
	}

	static int integer(Map<String, Object> args, String name, int defaultValue, int min, int max)
			throws ActionException {
		Integer value = optionalInteger(args, name, min, max);
		return value == null ? defaultValue : value;
	}

	static Integer optionalInteger(Map<String, Object> args, String name, int min, int max) throws ActionException {
		Long whole = optionalLong(args, name);
		if (whole == null) {
			return null;
		}
		if (whole < min || whole > max) {
			throw new ActionException("Argument '" + name + "' must be between " + min + " and " + max + ".");
		}
		return (int) (long) whole;
	}

	static Long optionalLong(Map<String, Object> args, String name) throws ActionException {
		Object value = args.get(name);
		if (value == null) {
			return null;
		}
		if (!(value instanceof Number number) || number.doubleValue() != Math.rint(number.doubleValue())) {
			throw new ActionException("Argument '" + name + "' must be a whole number.");
		}
		if (number.longValue() < 0) {
			throw new ActionException("Argument '" + name + "' must not be negative.");
		}
		return number.longValue();
	}

	/** A failure whose message is meant for the caller as it stands. */
	static final class ActionException extends Exception {

		private static final long serialVersionUID = 1L;

		ActionException(String message) {
			super(message);
		}

		ActionException(String message, Throwable cause) {
			super(message, cause);
		}
	}
}
