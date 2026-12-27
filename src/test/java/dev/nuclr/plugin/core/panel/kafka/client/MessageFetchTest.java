package dev.nuclr.plugin.core.panel.kafka.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import dev.nuclr.plugin.core.panel.kafka.client.KafkaSession.TopicPart;
import dev.nuclr.plugin.core.panel.kafka.client.MessageFetch.FetchTimeoutException;
import dev.nuclr.plugin.core.panel.kafka.client.MessageFetch.MessageGoneException;
import dev.nuclr.plugin.core.panel.kafka.support.FakeSession;

/** One message by partition and offset: that message, or a confirmed absence, or a timeout. Never another message. */
class MessageFetchTest {

	private static final TopicPart PART = new TopicPart("t", 0);

	private FakeSession session;

	@BeforeEach
	void setUp() {
		session = new FakeSession();
		session.topic("t", 1);
		for (int i = 0; i < 10; i++) {
			session.produce("t", 0, "k" + i, "v" + i, 1_000 + i);
		}
	}

	private KafkaRecord fetch(long offset, long timeoutMillis) throws Exception {
		try (RecordReader reader = session.openReader()) {
			return MessageFetch.fetch(session, reader, PART, offset, timeoutMillis, null);
		}
	}

	@Test
	void returnsExactlyTheMessageAskedFor() throws Exception {
		KafkaRecord record = fetch(4, 5_000);
		assertEquals(4, record.offset());
		assertEquals("k4", new String(record.key()));
	}

	/** Regression: an empty first poll is a fetch still in flight, not an expired message. */
	@Test
	void anEmptyFirstPollIsNotAbsence() throws Exception {
		session.emptyPolls = 1;
		KafkaRecord record = fetch(4, 5_000);
		assertEquals(4, record.offset());
		assertEquals(2, session.readers.get(0).polls);
	}

	@Test
	void severalEmptyPollsAreStillNotAbsence() throws Exception {
		session.emptyPolls = 5;
		assertEquals(7, fetch(7, 5_000).offset());
	}

	@Test
	void aCompactedOffsetIsGoneAndTheNextMessageIsNotShownInItsPlace() {
		session.compact("t", 0, 4);
		MessageGoneException e = assertThrows(MessageGoneException.class, () -> fetch(4, 5_000));
		assertTrue(e.getMessage().contains("compaction") && e.getMessage().contains("offset 5"), e.getMessage());
	}

	@Test
	void anExpiredOffsetIsGone() {
		session.expire("t", 0, 6);
		MessageGoneException e = assertThrows(MessageGoneException.class, () -> fetch(4, 5_000));
		assertTrue(e.getMessage().contains("expired") && e.getMessage().contains("starts at offset 6"), e.getMessage());
	}

	@Test
	void anOffsetPastTheEndIsGone() {
		MessageGoneException e = assertThrows(MessageGoneException.class, () -> fetch(50, 5_000));
		assertTrue(e.getMessage().contains("ends at offset 10"), e.getMessage());
	}

	/** The very end is not out of range for a broker: the fetch just waits. The bounds settle it. */
	@Test
	void theOffsetAtTheEndIsGoneOnceTheBoundsAreChecked() {
		MessageGoneException e = assertThrows(MessageGoneException.class, () -> fetch(10, 5_000));
		assertTrue(e.getMessage().contains("ends at offset 10"), e.getMessage());
	}

	/** An aborted record or transaction marker: the position moves past the offset and nothing is returned. */
	@Test
	void anOffsetThePositionPassedWithoutARecordIsGone() {
		session.skipOffset("t", 0); // offset 10 holds no readable record
		session.produce("t", 0, "after", "v", 2_000); // offset 11
		session.compact("t", 0, 11); // and nothing readable follows either
		MessageGoneException e = assertThrows(MessageGoneException.class, () -> fetch(10, 5_000));
		assertTrue(e.getMessage().contains("aborted transaction") || e.getMessage().contains("marker"), e.getMessage());
	}

	@Test
	void aBrokerThatNeverAnswersIsATimeoutThatSaysNothingAboutTheMessage() {
		session.silent = true;
		long started = System.nanoTime();
		FetchTimeoutException e = assertThrows(FetchTimeoutException.class, () -> fetch(4, 400));
		assertTrue(e.getMessage().contains("not known"), e.getMessage());
		assertTrue((System.nanoTime() - started) / 1_000_000 < 5_000);
	}

	@Test
	void theReaderIsClosedOnEveryPath() {
		session.compact("t", 0, 4);
		assertThrows(MessageGoneException.class, () -> fetch(4, 5_000));
		session.silent = true;
		assertThrows(FetchTimeoutException.class, () -> fetch(5, 200));
		assertEquals(0, session.openReaders());
	}
}
