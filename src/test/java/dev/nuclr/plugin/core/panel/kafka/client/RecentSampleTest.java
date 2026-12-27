package dev.nuclr.plugin.core.panel.kafka.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

import org.junit.jupiter.api.Test;

import dev.nuclr.plugin.core.panel.kafka.client.Bounds.Range;
import dev.nuclr.plugin.core.panel.kafka.support.FakeSession;

class RecentSampleTest {

	private static Budget wide() {
		return new Budget(1_000_000, Long.MAX_VALUE, 60_000, null);
	}

	private static RecentSample.Result take(FakeSession session, String topic, int n, Predicate<KafkaRecord> filter,
			Budget budget) throws Exception {
		Map<Integer, Range> bounds = Bounds.capture(session, topic, null);
		try (RecordReader reader = session.openReader()) {
			return RecentSample.take(session, reader, topic, bounds, n, filter, budget);
		}
	}

	private static List<String> ids(RecentSample.Result result) {
		return result.records().stream().map(r -> r.partition() + "-" + r.offset()).toList();
	}

	@Test
	void mergesPartitionsNewestFirst() throws Exception {
		var session = new FakeSession();
		session.topic("t", 3);
		for (int i = 0; i < 30; i++) {
			session.produce("t", i % 3, "k" + i, "v" + i, 1_000 + i);
		}
		RecentSample.Result result = take(session, "t", 5, null, wide());
		// Timestamps 1029..1025 sit at partition (i % 3), offset (i / 3).
		assertEquals(List.of("2-9", "1-9", "0-9", "2-8", "1-8"), ids(result));
		assertEquals(RecentSample.ENOUGH, result.endedBy());
		assertTrue(result.complete());
		assertEquals(0, session.openReaders());
	}

	@Test
	void equalTimestampsAreOrderedByPartitionThenOffsetEveryTime() throws Exception {
		var session = new FakeSession();
		session.topic("t", 2);
		for (int i = 0; i < 4; i++) {
			session.produce("t", 0, "a", "v", 500);
			session.produce("t", 1, "b", "v", 500);
		}
		List<String> first = ids(take(session, "t", 4, null, wide()));
		assertEquals(List.of("0-3", "0-2", "0-1", "0-0"), first);
		assertEquals(first, ids(take(session, "t", 4, null, wide())));
	}

	/** One partition has all the recent traffic: it is read further back, the stale ones are not. */
	@Test
	void aSkewedTopicIsReadWhereTheNewMessagesAre() throws Exception {
		var session = new FakeSession();
		session.topic("t", 4);
		for (int p = 1; p < 4; p++) {
			for (int i = 0; i < 2_000; i++) {
				session.produce("t", p, "old", "v", 1_000 + i);
			}
		}
		for (int i = 0; i < 300; i++) {
			session.produce("t", 0, "new", "v", 1_000_000 + i);
		}
		Budget budget = wide();
		RecentSample.Result result = take(session, "t", 200, null, budget);
		assertEquals(200, result.records().size());
		assertTrue(result.records().stream().allMatch(r -> r.partition() == 0), "all of the newest are in partition 0");
		assertEquals("0-299", ids(result).get(0));
		assertEquals("0-100", ids(result).get(199));
		assertTrue(result.complete());
		assertTrue(result.scanned() < 1_000, "read " + result.scanned() + " records for 200; not 200 from each partition");
	}

	@Test
	void fewerMessagesThanAskedForIsExhaustedNotIncomplete() throws Exception {
		var session = new FakeSession();
		session.topic("t", 2);
		session.produce("t", 0, "a", "v", 10);
		session.produce("t", 1, "b", "v", 20);
		RecentSample.Result result = take(session, "t", 50, null, wide());
		assertEquals(List.of("1-0", "0-0"), ids(result));
		assertEquals(RecentSample.EXHAUSTED, result.endedBy());
		assertTrue(result.complete());
	}

	@Test
	void anEmptyTopicGivesNothing() throws Exception {
		var session = new FakeSession();
		session.topic("t", 3);
		RecentSample.Result result = take(session, "t", 10, null, wide());
		assertTrue(result.records().isEmpty());
		assertEquals(RecentSample.EXHAUSTED, result.endedBy());
		assertEquals(0, session.readers.get(0).polls, "nothing to read, so nothing is polled");
	}

	/** No match in the first tails: every partition is read further back until the matches are found. */
	@Test
	void aFilterWithNoMatchInTheFirstTailsKeepsGoingBack() throws Exception {
		var session = new FakeSession();
		session.topic("t", 2);
		session.produce("t", 0, "needle", "v", 5);
		session.produce("t", 1, "needle", "v", 6);
		for (int i = 0; i < 400; i++) {
			session.produce("t", i % 2, "hay", "v", 1_000 + i);
		}
		Predicate<KafkaRecord> needle = r -> "needle".equals(new String(r.key(), StandardCharsets.UTF_8));
		RecentSample.Result result = take(session, "t", 2, needle, wide());
		assertEquals(List.of("1-0", "0-0"), ids(result));
		assertTrue(result.complete());
		assertEquals(402, result.scanned());
	}

	@Test
	void aFilterWithFewerMatchesThanAskedReadsEverythingAndSaysSo() throws Exception {
		var session = new FakeSession();
		session.topic("t", 2);
		for (int i = 0; i < 300; i++) {
			session.produce("t", i % 2, i == 7 ? "needle" : "hay", "v", 1_000 + i);
		}
		Predicate<KafkaRecord> needle = r -> "needle".equals(new String(r.key(), StandardCharsets.UTF_8));
		RecentSample.Result result = take(session, "t", 5, needle, wide());
		assertEquals(1, result.records().size());
		assertEquals(RecentSample.EXHAUSTED, result.endedBy());
		assertEquals(300, result.scanned());
	}

	@Test
	void theRecordBudgetEndsTheSearchAndIsReported() throws Exception {
		var session = new FakeSession();
		session.topic("t", 2);
		for (int i = 0; i < 5_000; i++) {
			session.produce("t", i % 2, "hay", "v", 1_000 + i);
		}
		var budget = new Budget(500, Long.MAX_VALUE, 60_000, null);
		RecentSample.Result result = take(session, "t", 5, r -> false, budget);
		assertTrue(result.records().isEmpty());
		assertEquals(Budget.RECORDS, result.endedBy());
		assertFalse(result.complete());
		assertTrue(result.scanned() <= 500 + session.batch, "scanned " + result.scanned());
		assertEquals(0, session.openReaders());
	}

	@Test
	void theByteBudgetEndsTheRead() throws Exception {
		var session = new FakeSession();
		session.topic("t", 1);
		String big = "x".repeat(10_000);
		for (int i = 0; i < 500; i++) {
			session.produce("t", 0, "k", big, 1_000 + i);
		}
		session.batch = 10;
		var budget = new Budget(1_000_000, 200_000, 60_000, null);
		RecentSample.Result result = take(session, "t", 400, null, budget);
		assertEquals(Budget.BYTES, result.endedBy());
		assertTrue(result.scanned() < 100, "memory is bounded by the byte budget; scanned " + result.scanned());
	}

	@Test
	void theTimeBudgetEndsAReadThatGetsNoAnswer() throws Exception {
		var session = new FakeSession();
		session.topic("t", 1);
		session.produce("t", 0, "k", "v", 1);
		session.silent = true;
		long started = System.nanoTime();
		RecentSample.Result result = take(session, "t", 5, null, new Budget(1_000, Long.MAX_VALUE, 300, null));
		assertEquals(Budget.TIME, result.endedBy());
		assertFalse(result.complete());
		assertTrue((System.nanoTime() - started) / 1_000_000 < 5_000);
	}

	@Test
	void cancelStopsTheRead() throws Exception {
		var session = new FakeSession();
		session.topic("t", 1);
		for (int i = 0; i < 5_000; i++) {
			session.produce("t", 0, "k", "v", i);
		}
		var cancelled = new AtomicBoolean();
		session.beforePoll = () -> cancelled.set(true);
		RecentSample.Result result = take(session, "t", 5, r -> false,
				new Budget(1_000_000, Long.MAX_VALUE, 60_000, cancelled::get));
		assertEquals(Budget.CANCELLED, result.endedBy());
		assertEquals(0, session.openReaders());
	}

	/** Compaction removed a stretch at the tail: the read steps over the hole and goes further back. */
	@Test
	void compactionGapsAreSteppedOver() throws Exception {
		var session = new FakeSession();
		session.topic("t", 1);
		for (int i = 0; i < 100; i++) {
			session.produce("t", 0, "k" + i, "v", 1_000 + i);
		}
		for (long offset = 60; offset < 100; offset++) {
			session.compact("t", 0, offset);
		}
		RecentSample.Result result = take(session, "t", 3, null, wide());
		assertEquals(List.of("0-59", "0-58", "0-57"), ids(result));
		assertTrue(result.complete());
	}

	/** Retention deletes the head of the partition between capturing the bounds and reading them. */
	@Test
	void retentionMovingTheBeginningUnderTheReadIsHandled() throws Exception {
		var session = new FakeSession();
		session.topic("t", 1);
		for (int i = 0; i < 50; i++) {
			session.produce("t", 0, "k" + i, "v", 1_000 + i);
		}
		Map<Integer, Range> bounds = Bounds.capture(session, "t", null);
		assertEquals(new Range(0, 50), bounds.get(0));
		session.expire("t", 0, 45);
		RecentSample.Result result;
		try (RecordReader reader = session.openReader()) {
			result = RecentSample.take(session, reader, "t", bounds, 20, null, wide());
		}
		assertEquals(List.of("0-49", "0-48", "0-47", "0-46", "0-45"), ids(result));
		assertEquals(RecentSample.EXHAUSTED, result.endedBy());
	}

	@Test
	void everythingExpiredUnderTheReadGivesNothingAndEnds() throws Exception {
		var session = new FakeSession();
		session.topic("t", 1);
		for (int i = 0; i < 50; i++) {
			session.produce("t", 0, "k", "v", i);
		}
		Map<Integer, Range> bounds = Bounds.capture(session, "t", null);
		session.expire("t", 0, 50);
		RecentSample.Result result;
		try (RecordReader reader = session.openReader()) {
			result = RecentSample.take(session, reader, "t", bounds, 20, null, wide());
		}
		assertTrue(result.records().isEmpty());
		assertTrue(result.complete());
	}

	/** Messages produced after the bounds were captured are not read. */
	@Test
	void nothingProducedAfterTheBoundsIsRead() throws Exception {
		var session = new FakeSession();
		session.topic("t", 1);
		for (int i = 0; i < 10; i++) {
			session.produce("t", 0, "k", "v", i);
		}
		Map<Integer, Range> bounds = Bounds.capture(session, "t", null);
		session.produce("t", 0, "late", "v", 999);
		RecentSample.Result result;
		try (RecordReader reader = session.openReader()) {
			result = RecentSample.take(session, reader, "t", bounds, 3, null, wide());
		}
		assertEquals(List.of("0-9", "0-8", "0-7"), ids(result));
	}

	@Test
	void boundsAreNeverNegativeWhenRetentionRunsBetweenTheTwoCalls() throws Exception {
		var session = new FakeSession();
		session.topic("t", 1);
		for (int i = 0; i < 10; i++) {
			session.produce("t", 0, "k", "v", i);
		}
		// Between the end lookup and the begin lookup, everything expires and more arrives.
		session.betweenOffsetCalls = () -> {
			for (int i = 0; i < 5; i++) {
				session.produce("t", 0, "k", "v", 100 + i);
			}
			session.expire("t", 0, 14);
		};
		Map<Integer, Range> bounds = Bounds.capture(session, "t", null);
		assertEquals(new Range(10, 10), bounds.get(0), "begin is clamped to the captured end");
		assertEquals(0, Bounds.totalSpan(bounds));
		assertEquals(List.of("partitions:t", "offsets:LATEST", "offsets:EARLIEST"), session.calls);
	}
}
