package com.barclays.trade.service;

import com.capstone.events.EventHeaders;
import com.capstone.events.Stages;
import com.capstone.events.model.TradeEnrichedMessage;
import com.capstone.events.model.TradeMessage;
import tools.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

import static com.barclays.trade.service.IdempotencyService.TransitionOutcome;

/** STP consumer: enriched contract -> existing STP rules -> durable trade/outbox update. */
@Component
public class TradeEnrichedStpValidationListener {
    private final ObjectMapper objectMapper;
    private final TradeMessageMapper mapper;
    private final TradeStpValidationService stp;
    private final IdempotencyService idempotency;
    private final IdempotencyLeaseHeartbeat heartbeat;

    public TradeEnrichedStpValidationListener(ObjectMapper objectMapper, TradeMessageMapper mapper,
                                              TradeStpValidationService stp, IdempotencyService idempotency,
                                              IdempotencyLeaseHeartbeat heartbeat) {
        this.objectMapper = objectMapper;
        this.mapper = mapper;
        this.stp = stp;
        this.idempotency = idempotency;
        this.heartbeat = heartbeat;
    }

    @KafkaListener(topics = "${app.kafka.stp-topic:trade.enriched}", groupId = "stp-group")
    public void onTradeEnriched(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        IdempotencyService.Claim claim = null;
        try {
            TradeEnrichedMessage message;
            try {
                if (record.value() == null) throw new IllegalArgumentException("Record value is null.");
                message = objectMapper.readValue(record.value(), TradeEnrichedMessage.class);
            } catch (Exception malformed) {
                throw permanent("Malformed trade.enriched JSON.", malformed);
            }

            if (message == null || message.enrichment() == null || message.enrichment().issues() == null) {
                throw permanent("trade.enriched must contain enrichment outcome and issues.");
            }
            if (message.enrichment().successful() && !message.enrichment().issues().isEmpty()) {
                throw permanent("Successful enrichment cannot contain validation issues.");
            }
            try {
                mapper.toIngestionCommand(new TradeMessage(message.messageHeader(), message.trade()));
            } catch (IllegalArgumentException invalid) {
                throw permanent(invalid.getMessage(), invalid);
            }
            if (!Objects.equals(record.key(), message.trade().tradeId())) {
                throw permanent("Kafka key must match trade.tradeId.");
            }
            validateHeaders(record, message);

            String payloadHash = TradeRawIngestionListener.sha256(record.value());
            var claimResult = idempotency.claim(message.messageHeader().messageId(), Stages.STP_VALIDATION,
                    payloadHash, UUID.randomUUID().toString());
            switch (claimResult.outcome()) {
                case ALREADY_COMPLETED -> { acknowledgment.acknowledge(); return; }
                case IN_PROGRESS -> throw transientFailure("Message is owned by an active STP validation lease.");
                case PAYLOAD_CONFLICT -> throw permanent("Same messageId was received with different STP payload.");
                case RETRYABLE_CONTENTION -> throw transientFailure("STP claim contention exceeded bounded CAS attempts.");
                case ACQUIRED -> claim = claimResult.claim();
            }
            Phase0RetrySimulation.failFirstAttemptIfRequested(record, claimResult, Stages.STP_VALIDATION);

            try (IdempotencyLeaseHeartbeat.Guard lease = heartbeat.start(claim)) {
                lease.assertCurrent();
                var persisted = stp.validateAndPersist(message, record.value(), payloadHash,
                        claim.fencingToken(), lease::isCurrent);
                switch (persisted.outcome()) {
                    case PERSISTED, RECOVERED -> { /* result and downstream intent are durable */ }
                    case CONFLICT -> throw permanent(persisted.message());
                    case RETRY -> throw transientFailure(persisted.message());
                }
                lease.assertCurrent();
                var completed = idempotency.complete(claim);
                if (completed.outcome() != TransitionOutcome.COMPLETED) {
                    throw transientFailure("Could not complete the current STP idempotency claim: "
                            + completed.outcome());
                }
            }
            acknowledgment.acknowledge();
        } catch (PermanentIngestionException permanent) {
            failBestEffort(claim, permanent);
            throw permanent;
        } catch (TransientIngestionException transientFailure) {
            failBestEffort(claim, transientFailure);
            throw transientFailure;
        } catch (RuntimeException infrastructureFailure) {
            failBestEffort(claim, infrastructureFailure);
            throw new TransientIngestionException("STP validation infrastructure failed.", infrastructureFailure,
                    Stages.STP_VALIDATION);
        }
    }

    private void failBestEffort(IdempotencyService.Claim claim, RuntimeException failure) {
        if (claim == null) return;
        try { idempotency.fail(claim, diagnostic(failure)); }
        catch (RuntimeException ignored) { /* retries/DLQ remain authoritative */ }
    }

    private static void validateHeaders(ConsumerRecord<String, String> record, TradeEnrichedMessage message) {
        var body = message.messageHeader();
        requireHeader(record, EventHeaders.MESSAGE_ID, body.messageId());
        requireHeader(record, EventHeaders.CORRELATION_ID, body.correlationId());
        requireHeader(record, EventHeaders.EVENT_TYPE, body.eventType().name());
        requireHeader(record, EventHeaders.SCHEMA_VERSION, body.schemaVersion());
        requireHeader(record, EventHeaders.CREATED_TS, body.createdTimestamp().toString());
        requireHeader(record, EventHeaders.STAGE, Stages.ENRICHMENT);
    }

    private static void requireHeader(ConsumerRecord<String, String> record, String name, String expected) {
        Header header = record.headers().lastHeader(name);
        if (header == null) throw permanent("Required Kafka header is missing: " + name);
        String actual = new String(header.value(), StandardCharsets.UTF_8);
        boolean matches = EventHeaders.CREATED_TS.equals(name)
                ? timestampMatches(actual, expected) : Objects.equals(actual, expected);
        if (!matches) throw permanent("Kafka header does not match trade.enriched metadata: " + name);
    }

    private static boolean timestampMatches(String actual, String expected) {
        try { return Instant.parse(actual).equals(Instant.parse(expected)); }
        catch (RuntimeException invalid) { return false; }
    }

    private static PermanentIngestionException permanent(String message) {
        return new PermanentIngestionException(message, Stages.STP_VALIDATION);
    }
    private static PermanentIngestionException permanent(String message, Throwable cause) {
        return new PermanentIngestionException(message, cause, Stages.STP_VALIDATION);
    }
    private static TransientIngestionException transientFailure(String message) {
        return new TransientIngestionException(message, Stages.STP_VALIDATION);
    }
    private static String diagnostic(Throwable failure) {
        String message = failure.getMessage() == null ? failure.getClass().getSimpleName() : failure.getMessage();
        String value = failure.getClass().getName() + ": " + message;
        return value.length() > 500 ? value.substring(0, 500) : value;
    }
}
