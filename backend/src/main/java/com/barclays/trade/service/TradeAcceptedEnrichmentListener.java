package com.barclays.trade.service;

import com.capstone.events.EventHeaders;
import com.capstone.events.Stages;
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

/** Enrichment-group consumer: accepted trade -> enrichment business rules -> durable trade/outbox update. */
@Component
public class TradeAcceptedEnrichmentListener {
    private final ObjectMapper objectMapper;
    private final TradeMessageMapper mapper;
    private final TradeEnrichmentService enrichment;
    private final IdempotencyService idempotency;
    private final IdempotencyLeaseHeartbeat heartbeat;

    public TradeAcceptedEnrichmentListener(ObjectMapper objectMapper, TradeMessageMapper mapper,
                                           TradeEnrichmentService enrichment, IdempotencyService idempotency,
                                           IdempotencyLeaseHeartbeat heartbeat) {
        this.objectMapper = objectMapper;
        this.mapper = mapper;
        this.enrichment = enrichment;
        this.idempotency = idempotency;
        this.heartbeat = heartbeat;
    }

    @KafkaListener(topics = "${app.kafka.enrichment-topic:trade.accepted}", groupId = "enrichment-group")
    public void onTradeAccepted(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        IdempotencyService.Claim claim = null;
        try {
            TradeMessage message;
            try {
                if (record.value() == null) throw new IllegalArgumentException("Record value is null.");
                message = objectMapper.readValue(record.value(), TradeMessage.class);
            } catch (Exception malformed) {
                throw permanent("Malformed trade.accepted JSON.", malformed);
            }

            final TradeMessageMapper.TradeIngestionCommand command;
            try {
                command = mapper.toIngestionCommand(message);
            } catch (IllegalArgumentException invalid) {
                throw permanent(invalid.getMessage(), invalid);
            }
            if (!Objects.equals(record.key(), command.trade().tradeId())) {
                throw permanent("Kafka key must match trade.tradeId.");
            }
            validateHeaders(record, message);

            String payloadHash = TradeRawIngestionListener.sha256(record.value());
            var result = idempotency.claim(command.messageId(), Stages.ENRICHMENT, payloadHash,
                    UUID.randomUUID().toString());
            switch (result.outcome()) {
                case ALREADY_COMPLETED -> { acknowledgment.acknowledge(); return; }
                case IN_PROGRESS -> throw transientFailure("Message is owned by an active enrichment lease.");
                case PAYLOAD_CONFLICT -> throw permanent("Same messageId was received with different enrichment payload.");
                case RETRYABLE_CONTENTION -> throw transientFailure("Enrichment claim contention exceeded bounded CAS attempts.");
                case ACQUIRED -> claim = result.claim();
            }
            Phase0RetrySimulation.failFirstAttemptIfRequested(record, result, Stages.ENRICHMENT);

            try (IdempotencyLeaseHeartbeat.Guard lease = heartbeat.start(claim)) {
                lease.assertCurrent();
                var persisted = enrichment.enrichAndPersist(message, payloadHash, claim.fencingToken(), lease::isCurrent);
                switch (persisted.outcome()) {
                    case ENRICHED, RECOVERED -> { /* business result and output intent are durable */ }
                    case CONFLICT -> throw permanent(persisted.message());
                    case RETRY -> throw transientFailure(persisted.message());
                }
                lease.assertCurrent();
                var completed = idempotency.complete(claim);
                if (completed.outcome() != TransitionOutcome.COMPLETED) {
                    throw transientFailure("Could not complete the current enrichment idempotency claim: "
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
            throw new TransientIngestionException("Enrichment infrastructure failed.", infrastructureFailure,
                    Stages.ENRICHMENT);
        }
    }

    private void failBestEffort(IdempotencyService.Claim claim, RuntimeException failure) {
        if (claim == null) return;
        try { idempotency.fail(claim, diagnostic(failure)); }
        catch (RuntimeException ignored) { /* Kafka retries/DLQ remain authoritative. */ }
    }

    private static void validateHeaders(ConsumerRecord<String, String> record, TradeMessage message) {
        var body = message.messageHeader();
        requireHeader(record, EventHeaders.MESSAGE_ID, body.messageId());
        requireHeader(record, EventHeaders.CORRELATION_ID, body.correlationId());
        requireHeader(record, EventHeaders.EVENT_TYPE, body.eventType().name());
        requireHeader(record, EventHeaders.SCHEMA_VERSION, body.schemaVersion());
        requireHeader(record, EventHeaders.CREATED_TS, body.createdTimestamp().toString());
        requireHeader(record, EventHeaders.STAGE, Stages.INGESTION);
    }

    private static void requireHeader(ConsumerRecord<String, String> record, String name, String expected) {
        Header header = record.headers().lastHeader(name);
        if (header == null) throw permanent("Required Kafka header is missing: " + name);
        String actual = new String(header.value(), StandardCharsets.UTF_8);
        boolean matches = EventHeaders.CREATED_TS.equals(name)
                ? timestampMatches(actual, expected) : Objects.equals(actual, expected);
        if (!matches) throw permanent("Kafka header does not match trade.accepted metadata: " + name);
    }

    private static boolean timestampMatches(String actual, String expected) {
        try { return Instant.parse(actual).equals(Instant.parse(expected)); }
        catch (RuntimeException invalid) { return false; }
    }

    private static PermanentIngestionException permanent(String message) {
        return new PermanentIngestionException(message, Stages.ENRICHMENT);
    }

    private static PermanentIngestionException permanent(String message, Throwable cause) {
        return new PermanentIngestionException(message, cause, Stages.ENRICHMENT);
    }

    private static TransientIngestionException transientFailure(String message) {
        return new TransientIngestionException(message, Stages.ENRICHMENT);
    }

    private static String diagnostic(Throwable failure) {
        String message = failure.getMessage() == null ? failure.getClass().getSimpleName() : failure.getMessage();
        String value = failure.getClass().getName() + ": " + message;
        return value.length() > 500 ? value.substring(0, 500) : value;
    }
}
