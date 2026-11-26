package com.capstone.replay.replay;

import com.capstone.events.EventHeaders;
import com.capstone.events.logging.MdcContext;
import com.capstone.replay.audit.ReplayAuditEvent;
import com.capstone.replay.audit.ReplayAuditRepository;
import com.capstone.replay.dlq.DlqEntry;
import com.capstone.replay.dlq.DlqIndex;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

@Service
public class ReplayService {

    private static final Logger log = LoggerFactory.getLogger(ReplayService.class);

    private final DlqIndex dlqIndex;
    private final ReplayHistory history;
    private final ReplayAuditRepository audit;
    private final KafkaTemplate<String, String> kafka;
    private final MeterRegistry registry;

    @Value("${replay.max-replays:3}")
    int maxReplays;

    @Value("${replay.in-flight-window-seconds:30}")
    int inFlightWindowSeconds;

    public ReplayService(DlqIndex dlqIndex, ReplayHistory history,
                         ReplayAuditRepository audit, KafkaTemplate<String, String> kafka,
                         MeterRegistry registry) {
        this.dlqIndex = dlqIndex;
        this.history = history;
        this.audit = audit;
        this.kafka = kafka;
        this.registry = registry;
        registry.counter("replay.requests", "outcome", "PUBLISHED");
        registry.counter("replay.requests", "outcome", "FAILED");
    }

    public Decision decide(String messageId) {
        DlqEntry latest = dlqIndex.latest(messageId).orElse(null);
        ReplayRecord last = history.last(messageId).orElse(null);

        if (latest == null) {
            return new Decision(last == null ? ReplayDecision.NOT_FOUND
                                             : ReplayDecision.ALREADY_SUCCEEDED, null, last);
        }
        if ("PERMANENT".equals(latest.errorType())) {
            return new Decision(ReplayDecision.NOT_REPLAYABLE, latest, last);
        }
        if (last == null) {
            return new Decision(replayCount(latest, null) >= maxReplays
                    ? ReplayDecision.MAX_REPLAYS : ReplayDecision.REPLAYABLE, latest, null);
        }
        boolean freshEntry = latest.dlqPartition() != last.dlqPartitionAtReplay()
                || latest.dlqOffset() > last.dlqOffsetAtReplay();
        if (freshEntry) {
            // Message re-failed with a fresh DLQ entry -> replayable again.
            if (replayCount(latest, last) >= maxReplays) {
                return new Decision(ReplayDecision.MAX_REPLAYS, latest, last);
            }
            return new Decision(ReplayDecision.REPLAYABLE, latest, last);
        }
        // No new DLQ entry since the last replay.
        Duration since = Duration.between(last.replayedAt(), Instant.now());
        if (since.compareTo(Duration.ofSeconds(inFlightWindowSeconds)) < 0) {
            return new Decision(ReplayDecision.IN_FLIGHT, latest, last);
        }
        return new Decision(ReplayDecision.ALREADY_SUCCEEDED, latest, last);
    }

    public synchronized ReplayResult replay(String messageId, String replayedBy) {
        Decision decision = decide(messageId);

        Map<String, String> mdc = new LinkedHashMap<>();
        mdc.put("messageId", messageId);
        mdc.put("replayedBy", replayedBy);
        if (decision.entry() != null) {
            String correlationId = decision.entry().allHeaders().get(EventHeaders.CORRELATION_ID);
            if (correlationId != null) {
                mdc.put("correlationId", correlationId);
            }
        }
        try (var ignored = MdcContext.open(mdc)) {
            return doReplay(decision, messageId, replayedBy);
        }
    }

    private ReplayResult doReplay(Decision decision, String messageId, String replayedBy) {
        audit.save(new ReplayAuditEvent(
                UUID.randomUUID().toString(), messageId,
                "REPLAY_REQUESTED",
                decision.entry() == null ? null : decision.entry().originalTopic(),
                replayedBy, Instant.now(), null,
                decision.last() == null ? 0 : decision.last().replayCount()));

        if (decision.decision() != ReplayDecision.REPLAYABLE) {
            registry.counter("replay.requests",
                    "outcome", decision.decision().name()).increment();
            audit.save(new ReplayAuditEvent(
                    UUID.randomUUID().toString(), messageId,
                    "REPLAY_REJECTED",
                    decision.entry() == null ? null : decision.entry().originalTopic(),
                    replayedBy, Instant.now(), decision.decision().name(),
                    decision.last() == null ? 0 : decision.last().replayCount()));
            throw new ReplayException(decision.decision(), messageId);
        }

        DlqEntry entry = decision.entry();
        String replayId = UUID.randomUUID().toString();
        int replayCount = replayCount(entry, decision.last()) + 1;

        ProducerRecord<String, String> record = new ProducerRecord<>(
                entry.originalTopic(), null, entry.key(), entry.payload(),
                replayHeaders(entry, replayId, replayCount, replayedBy));

        try {
            kafka.send(record).get();
        } catch (InterruptedException e) {
            registry.counter("replay.requests", "outcome", "FAILED").increment();
            Thread.currentThread().interrupt();
            audit.save(new ReplayAuditEvent(replayId, messageId, "REPLAY_FAILED",
                    entry.originalTopic(), replayedBy, Instant.now(), "Republish interrupted", replayCount));
            throw new RuntimeException("Republish interrupted for " + messageId, e);
        } catch (Exception e) {
            registry.counter("replay.requests", "outcome", "FAILED").increment();
            audit.save(new ReplayAuditEvent(replayId, messageId, "REPLAY_FAILED",
                    entry.originalTopic(), replayedBy, Instant.now(), "Republish failed", replayCount));
            throw new RuntimeException("Republish failed for " + messageId, e);
        }

        ReplayRecord replayRecord = new ReplayRecord(replayId, messageId,
                entry.originalTopic(), replayedBy, Instant.now(),
                replayCount, entry.dlqPartition(), entry.dlqOffset());
        history.record(replayRecord);

        registry.counter("replay.requests", "outcome", "PUBLISHED").increment();
        audit.save(new ReplayAuditEvent(
                replayId, messageId, "REPLAY_PUBLISHED",
                entry.originalTopic(), replayedBy, Instant.now(), null, replayCount));

        log.info("Replayed messageId={} replayId={} count={} to {}",
                messageId, replayId, replayCount, entry.originalTopic());

        return new ReplayResult(replayId, messageId, entry.originalTopic(), replayCount);
    }

    private RecordHeaders replayHeaders(DlqEntry entry, String replayId, int count, String replayedBy) {
        RecordHeaders headers = new RecordHeaders();
        entry.allHeaders().forEach((key, value) -> {
            if (key.startsWith("kafka_dlt-")) return;
            if (key.equals(EventHeaders.REPLAY_ID) || key.equals(EventHeaders.REPLAY_COUNT)
                    || key.equals(EventHeaders.REPLAYED_BY)) return;
            if (key.equals(EventHeaders.ERROR_CLASS) || key.equals(EventHeaders.ERROR_MESSAGE)
                    || key.equals(EventHeaders.ERROR_TYPE) || key.equals(EventHeaders.RETRY_COUNT)
                    || key.equals(EventHeaders.FIRST_FAILURE_TS)
                    || key.equals(EventHeaders.ORIGINAL_TOPIC)
                    || key.equals(EventHeaders.ORIGINAL_PARTITION)
                    || key.equals(EventHeaders.ORIGINAL_OFFSET)
                    || key.equals(EventHeaders.FAILED_BY_SERVICE)
                    || key.equals(EventHeaders.FAILED_STAGE)) return;
            // Test-only flag; contract §3 says never set it on replay.
            if (key.equals(EventHeaders.SIMULATE_TIMEOUT)) return;
            headers.add(key, value.getBytes(StandardCharsets.UTF_8));
        });
        headers.add(EventHeaders.REPLAY_ID, replayId.getBytes(StandardCharsets.UTF_8));
        headers.add(EventHeaders.REPLAY_COUNT, String.valueOf(count).getBytes(StandardCharsets.UTF_8));
        headers.add(EventHeaders.REPLAYED_BY, replayedBy.getBytes(StandardCharsets.UTF_8));
        return headers;
    }

    private int replayCount(DlqEntry entry, ReplayRecord last) {
        int count = last == null ? 0 : last.replayCount();
        try {
            return Math.max(count, Integer.parseInt(entry.allHeaders()
                    .getOrDefault(EventHeaders.REPLAY_COUNT, "0")));
        } catch (NumberFormatException e) {
            return count;
        }
    }

    public record Decision(ReplayDecision decision, DlqEntry entry, ReplayRecord last) {}
}
