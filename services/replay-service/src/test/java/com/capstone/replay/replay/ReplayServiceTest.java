package com.capstone.replay.replay;

import com.capstone.replay.audit.ReplayAuditEvent;
import com.capstone.replay.audit.ReplayAuditRepository;
import com.capstone.replay.dlq.DlqEntry;
import com.capstone.replay.dlq.DlqIndex;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ReplayServiceTest {

    private DlqIndex index;
    private ReplayHistory history;
    private SimpleMeterRegistry registry;
    private ReplayService service;

    private final ReplayAuditRepository noopAudit = new ReplayAuditRepository() {
        @Override public void save(ReplayAuditEvent event) { }
        @Override public List<ReplayAuditEvent> findRecent(int limit) { return List.of(); }
        @Override public List<ReplayAuditEvent> findByMessageId(String messageId) { return List.of(); }
    };

    @BeforeEach
    void setUp() {
        index = new DlqIndex();
        history = new ReplayHistory();
        registry = new SimpleMeterRegistry();
        service = new ReplayService(index, history, noopAudit, null, registry);
        ReflectionTestUtils.setField(service, "maxReplays", 3);
        ReflectionTestUtils.setField(service, "inFlightWindowSeconds", 30);
    }

    @Test
    void notFoundWhenNeverSeen() {
        assertEquals(ReplayDecision.NOT_FOUND, service.decide("MSG-X").decision());
    }

    @Test
    void permanentErrorIsNotReplayable() {
        index.add(entry("MSG-P", 0, 1, "PERMANENT"));
        assertEquals(ReplayDecision.NOT_REPLAYABLE, service.decide("MSG-P").decision());
    }

    @Test
    void firstTransientFailureIsReplayable() {
        index.add(entry("MSG-A", 0, 1, "TRANSIENT"));
        assertEquals(ReplayDecision.REPLAYABLE, service.decide("MSG-A").decision());
    }

    @Test
    void sameOffsetInsideWindowIsInFlight() {
        index.add(entry("MSG-B", 0, 1, "TRANSIENT"));
        history.record(new ReplayRecord("R1", "MSG-B", "trade.raw",
                "system", Instant.now(), 1, 0, 1));
        assertEquals(ReplayDecision.IN_FLIGHT, service.decide("MSG-B").decision());
    }

    @Test
    void sameOffsetAfterWindowAlreadySucceeded() {
        index.add(entry("MSG-C", 0, 1, "TRANSIENT"));
        history.record(new ReplayRecord("R1", "MSG-C", "trade.raw",
                "system", Instant.now().minusSeconds(60), 1, 0, 1));
        assertEquals(ReplayDecision.ALREADY_SUCCEEDED, service.decide("MSG-C").decision());
    }

    @Test
    void newDlqOffsetMeansRefailureIsReplayable() {
        index.add(entry("MSG-D", 0, 1, "TRANSIENT"));
        history.record(new ReplayRecord("R1", "MSG-D", "trade.raw",
                "system", Instant.now().minusSeconds(60), 1, 0, 1));
        index.add(entry("MSG-D", 0, 2, "TRANSIENT"));
        assertEquals(ReplayDecision.REPLAYABLE, service.decide("MSG-D").decision());
    }

    @Test
    void rejectionIncrementsReplayRequestMetric() {
        index.add(entry("MSG-P", 0, 1, "PERMANENT"));
        assertThrows(ReplayException.class, () -> service.replay("MSG-P", "tanay"));
        assertEquals(1.0, registry.get("replay.requests")
                .tag("outcome", "NOT_REPLAYABLE").counter().count());
    }

    @Test
    void refailureAfterThreeReplaysIsCapped() {
        index.add(entry("MSG-E", 0, 1, "TRANSIENT"));
        history.record(new ReplayRecord("R3", "MSG-E", "trade.raw",
                "system", Instant.now().minusSeconds(60), 3, 0, 1));
        index.add(entry("MSG-E", 0, 2, "TRANSIENT"));
        assertEquals(ReplayDecision.MAX_REPLAYS, service.decide("MSG-E").decision());
    }

    @Test
    void sameOffsetAcrossPartitionsIsNotDeduped() {
        index.add(entry("MSG-G", 0, 1, "TRANSIENT"));
        index.add(entry("MSG-G", 1, 1, "TRANSIENT"));
        assertEquals(2, index.size());
    }

    @Test
    void sameOffsetDifferentPartitionIsRefailure() {
        index.add(entry("MSG-F", 0, 1, "TRANSIENT"));
        history.record(new ReplayRecord("R1", "MSG-F", "trade.raw",
                "system", Instant.now().minusSeconds(60), 1, 0, 1));
        index.add(entry("MSG-F", 1, 1, "TRANSIENT"));
        assertEquals(ReplayDecision.REPLAYABLE, service.decide("MSG-F").decision());
    }

    @Test
    void latestUsesDlqTimestampNotInsertionOrder() {
        Instant newer = Instant.now();
        Instant older = newer.minusSeconds(60);
        index.add(entry("MSG-H", 0, 1, "TRANSIENT", newer));
        index.add(entry("MSG-H", 1, 1, "PERMANENT", older));
        assertEquals("TRANSIENT", index.latest("MSG-H").orElseThrow().errorType());
    }

    private static DlqEntry entry(String messageId, int dlqPartition, long dlqOffset, String errorType) {
        return entry(messageId, dlqPartition, dlqOffset, errorType, Instant.now());
    }

    private static DlqEntry entry(String messageId, int dlqPartition, long dlqOffset,
                                  String errorType, Instant observedAt) {
        return new DlqEntry(
                messageId, "TRD-1", "{}", "trade.raw", 0, 10,
                "INGESTION", "dlq-harness", errorType,
                "java.lang.RuntimeException", "boom", 3, observedAt,
                dlqPartition, dlqOffset, observedAt, Map.of());
    }
}
