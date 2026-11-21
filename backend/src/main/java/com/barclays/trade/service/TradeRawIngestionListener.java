package com.barclays.trade.service;

import com.barclays.trade.model.Trade;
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
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

import static com.barclays.trade.service.IdempotencyService.Outcome;
import static com.barclays.trade.service.IdempotencyService.TransitionOutcome;

/** Phase-0 trade.raw handler. The durable CouchDB write and outbox intent precede the input ack. */
@Component
public class TradeRawIngestionListener {
    @org.springframework.beans.factory.annotation.Autowired
    private TradeProcessingMetrics processingMetrics;
    private final ObjectMapper objectMapper;
    private final TradeMessageMapper mapper;
    private final TradeIngestionService ingestion;
    private final TradeAcceptedOutboxFactory outboxFactory;
    private final IdempotencyService idempotency;
    private final IdempotencyLeaseHeartbeat heartbeat;

    public TradeRawIngestionListener(ObjectMapper objectMapper, TradeMessageMapper mapper,
                                     TradeIngestionService ingestion, TradeAcceptedOutboxFactory outboxFactory,
                                     IdempotencyService idempotency, IdempotencyLeaseHeartbeat heartbeat) {
        this.objectMapper = objectMapper;
        this.mapper = mapper;
        this.ingestion = ingestion;
        this.outboxFactory = outboxFactory;
        this.idempotency = idempotency;
        this.heartbeat = heartbeat;
    }

    @KafkaListener(topics = "${app.kafka.ingestion-topic:trade.raw}", groupId = "ingestion-group")
    public void onTradeRaw(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        Instant firstConsumed = processingMetrics == null ? Instant.now() : processingMetrics.firstConsumed(record);
        IdempotencyService.Claim claim = null;
        try {
            TradeMessage message;
            try {
                if (record.value() == null) throw new IllegalArgumentException("Record value is null.");
                message = objectMapper.readValue(record.value(), TradeMessage.class);
            } catch (Exception malformed) {
                throw new PermanentIngestionException("Malformed trade.raw JSON.", malformed);
            }

            final TradeMessageMapper.TradeIngestionCommand command;
            try {
                command = mapper.toIngestionCommand(message);
            } catch (IllegalArgumentException invalid) {
                throw new PermanentIngestionException(invalid.getMessage(), invalid);
            }
            if (record.key() != null && !record.key().isBlank()
                    && !record.key().equals(command.trade().tradeId())) {
                throw new PermanentIngestionException("Kafka key does not match trade.tradeId.");
            }
            validateKafkaHeaders(record, message);

            String hash = sha256(record.value());
            var claimResult = idempotency.claim(command.messageId(), Stages.INGESTION, hash,
                    UUID.randomUUID().toString(), firstConsumed);
            switch (claimResult.outcome()) {
                case ALREADY_COMPLETED -> { acknowledgment.acknowledge(); return; }
                case IN_PROGRESS -> throw new TransientIngestionException("Message is owned by an active ingestion lease.");
                case PAYLOAD_CONFLICT -> throw new PermanentIngestionException(
                        "Same messageId was received with different payload content.");
                case RETRYABLE_CONTENTION -> throw new TransientIngestionException(
                        "Idempotency claim contention exceeded its bounded CAS attempts.");
                case ACQUIRED -> claim = claimResult.claim();
            }
            Phase0RetrySimulation.failFirstAttemptIfRequested(record, claimResult, Stages.INGESTION);

            try (IdempotencyLeaseHeartbeat.Guard lease = heartbeat.start(claim)) {
                lease.assertCurrent();
                // Phase 0 defines no cancellation topic. CANCEL is a durable terminal lifecycle mutation.
                Trade.OutboxIntent intent = message.messageHeader().eventType() == com.capstone.events.EventType.CANCEL
                        ? null : outboxFactory.create(message);
                var result = ingestion.ingestKafka(message, hash, claim.fencingToken(), intent, lease::isCurrent);
                switch (result.outcome()) {
                    case ACCEPTED, RECOVERED -> { /* trade and output intent are durable */ }
                    case CONFLICT, REJECTED -> throw new PermanentIngestionException(result.message());
                    case RETRY -> throw new TransientIngestionException(result.message());
                }
                lease.assertCurrent();
                var completed = idempotency.complete(claim);
                if (completed.outcome() != TransitionOutcome.COMPLETED) {
                    throw new TransientIngestionException("Could not complete the current idempotency claim: "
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
            throw new TransientIngestionException("Trade ingestion infrastructure failed.", infrastructureFailure);
        }
    }

    private void failBestEffort(IdempotencyService.Claim claim, RuntimeException failure) {
        if (claim == null) return;
        try { idempotency.fail(claim, diagnostic(failure)); }
        catch (RuntimeException ignored) { /* Preserve original failure; Kafka retry/DLQ remains authoritative. */ }
    }

    private static void validateKafkaHeaders(ConsumerRecord<String, String> record, TradeMessage message) {
        var body = message.messageHeader();
        requireMatchingHeader(record, EventHeaders.MESSAGE_ID, body.messageId());
        requireMatchingHeader(record, EventHeaders.CORRELATION_ID, body.correlationId());
        requireMatchingHeader(record, EventHeaders.EVENT_TYPE, body.eventType().name());
        requireMatchingHeader(record, EventHeaders.SCHEMA_VERSION, body.schemaVersion());
        requireMatchingHeader(record, EventHeaders.CREATED_TS, body.createdTimestamp().toString());
    }

    private static void requireMatchingHeader(ConsumerRecord<String, String> record, String name, String bodyValue) {
        Header header = record.headers().lastHeader(name);
        if (header == null) throw new PermanentIngestionException("Required Kafka header is missing: " + name);
        String value = new String(header.value(), StandardCharsets.UTF_8);
        boolean matches = EventHeaders.CREATED_TS.equals(name)
                ? timestampMatches(value, bodyValue) : Objects.equals(value, bodyValue);
        if (!matches) throw new PermanentIngestionException("Kafka header does not match messageHeader: " + name);
    }

    private static boolean timestampMatches(String left, String right) {
        try { return Instant.parse(left).equals(Instant.parse(right)); }
        catch (RuntimeException invalid) { return false; }
    }

    public static String sha256(String payload) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(payload.getBytes(StandardCharsets.UTF_8)));
        } catch (java.security.NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable.", impossible);
        }
    }

    private static String diagnostic(Throwable failure) {
        String message = failure.getMessage() == null ? failure.getClass().getSimpleName() : failure.getMessage();
        String value = failure.getClass().getName() + ": " + message;
        return value.length() > 500 ? value.substring(0, 500) : value;
    }
}
