package com.barclays.trade.service;

import com.capstone.events.EventHeaders;
import com.capstone.events.EventType;
import com.capstone.events.Stages;
import com.capstone.events.model.MessageHeader;
import com.capstone.events.model.TradeMessage;
import tools.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.kafka.support.Acknowledgment;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class TradeAcceptedEnrichmentListenerTests {
    @Mock private ObjectMapper objectMapper;
    @Mock private TradeEnrichmentService enrichment;
    @Mock private IdempotencyService idempotency;
    @Mock private IdempotencyLeaseHeartbeat heartbeat;
    @Mock private IdempotencyLeaseHeartbeat.Guard guard;
    @Mock private Acknowledgment acknowledgment;
    private TradeAcceptedEnrichmentListener listener;
    private final Instant timestamp = Instant.parse("2026-10-01T10:00:00Z");
    private final IdempotencyService.Claim claim = new IdempotencyService.Claim(
            "idem::ENRICHMENT::message-1", "message-1", Stages.ENRICHMENT, "owner", 7, "hash");

    @BeforeEach void setUp() {
        listener = new TradeAcceptedEnrichmentListener(objectMapper, new TradeMessageMapper(), enrichment,
                idempotency, heartbeat);
        lenient().when(heartbeat.start(any())).thenReturn(guard);
        lenient().when(guard.isCurrent()).thenReturn(true);
        lenient().doAnswer(invocation -> {
            if (!guard.isCurrent()) throw new TransientIngestionException("stale", Stages.ENRICHMENT);
            return null;
        }).when(guard).assertCurrent();
        lenient().when(idempotency.claim(anyString(), anyString(), anyString(), anyString())).thenReturn(
                new IdempotencyService.ClaimResult(IdempotencyService.Outcome.ACQUIRED, claim,
                        timestamp.plusSeconds(60), null));
        lenient().when(enrichment.enrichAndPersist(any(), anyString(), anyLong(), any(BooleanSupplier.class)))
                .thenReturn(new TradeEnrichmentService.EnrichmentResult(
                        TradeEnrichmentService.EnrichmentResult.Outcome.ENRICHED,
                        new EnrichmentService.EnrichmentResult(true, "PTY-CP-101", "FX_OPTION_STANDARD", List.of()),
                        "persisted"));
        lenient().when(idempotency.complete(claim)).thenReturn(new IdempotencyService.TransitionResult(
                IdempotencyService.TransitionOutcome.COMPLETED, null));
        lenient().when(objectMapper.readValue(anyString(), eq(TradeMessage.class))).thenAnswer(i -> message());
    }

    @Test void validAcceptedEventClaimsEnrichmentPersistsBeforeCompletingAndAcknowledging() throws Exception {
        var record = record(message(), "trade-1", Stages.INGESTION);

        listener.onTradeAccepted(record, acknowledgment);

        verify(idempotency).claim(eq("message-1"), eq(Stages.ENRICHMENT), anyString(), anyString());
        verify(enrichment).enrichAndPersist(eq(message()), anyString(), eq(7L), any(BooleanSupplier.class));
        verify(idempotency).complete(claim);
        verify(acknowledgment).acknowledge();
        assertThat(TradeRawIngestionListener.sha256("accepted-raw-json")).hasSize(64);
    }

    @Test void completedDuplicateAcknowledgesWithoutCallingEnrichment() throws Exception {
        when(idempotency.claim(anyString(), anyString(), anyString(), anyString())).thenReturn(
                new IdempotencyService.ClaimResult(IdempotencyService.Outcome.ALREADY_COMPLETED, null, null, null));

        listener.onTradeAccepted(record(message(), "trade-1", Stages.INGESTION), acknowledgment);

        verify(acknowledgment).acknowledge();
        verifyNoInteractions(enrichment, heartbeat);
    }

    @Test void payloadConflictAndActiveLeaseAreNotProcessedOrAcknowledged() throws Exception {
        when(idempotency.claim(anyString(), anyString(), anyString(), anyString())).thenReturn(
                new IdempotencyService.ClaimResult(IdempotencyService.Outcome.PAYLOAD_CONFLICT, null, null, null));
        assertThatThrownBy(() -> listener.onTradeAccepted(record(message(), "trade-1", Stages.INGESTION), acknowledgment))
                .isInstanceOf(PermanentIngestionException.class);
        verify(acknowledgment, never()).acknowledge();
        verifyNoInteractions(enrichment, heartbeat);

        reset(idempotency, acknowledgment);
        when(idempotency.claim(anyString(), anyString(), anyString(), anyString())).thenReturn(
                new IdempotencyService.ClaimResult(IdempotencyService.Outcome.IN_PROGRESS, null,
                        timestamp.plusSeconds(60), null));
        assertThatThrownBy(() -> listener.onTradeAccepted(record(message(), "trade-1", Stages.INGESTION), acknowledgment))
                .isInstanceOf(TransientIngestionException.class);
        verify(acknowledgment, never()).acknowledge();
        verifyNoInteractions(enrichment, heartbeat);
    }

    @Test void mismatchedKafkaKeyOrStageHeaderIsPermanent() throws Exception {
        assertThatThrownBy(() -> listener.onTradeAccepted(record(message(), "wrong", Stages.INGESTION), acknowledgment))
                .isInstanceOf(PermanentIngestionException.class);
        assertThatThrownBy(() -> listener.onTradeAccepted(record(message(), "trade-1", Stages.ENRICHMENT), acknowledgment))
                .isInstanceOf(PermanentIngestionException.class);
        verifyNoInteractions(idempotency, enrichment);
        verify(acknowledgment, never()).acknowledge();
    }

    @Test void leaseRenewalFailureStopsBeforeBusinessPersistence() throws Exception {
        when(guard.isCurrent()).thenReturn(false);
        assertThatThrownBy(() -> listener.onTradeAccepted(record(message(), "trade-1", Stages.INGESTION), acknowledgment))
                .isInstanceOf(TransientIngestionException.class);
        verifyNoInteractions(enrichment);
        verify(idempotency, never()).complete(any());
        verify(acknowledgment, never()).acknowledge();
    }

    @Test void failedIdempotencyCompletionDoesNotAcknowledgeAfterDurableStageWrite() throws Exception {
        when(idempotency.complete(claim)).thenReturn(new IdempotencyService.TransitionResult(
                IdempotencyService.TransitionOutcome.STALE_CLAIM, null));
        assertThatThrownBy(() -> listener.onTradeAccepted(record(message(), "trade-1", Stages.INGESTION), acknowledgment))
                .isInstanceOf(TransientIngestionException.class);
        verify(enrichment).enrichAndPersist(any(), anyString(), anyLong(), any(BooleanSupplier.class));
        verify(acknowledgment, never()).acknowledge();
    }

    @Test void malformedJsonIsPermanentAndKeepsSourceUnacknowledged() {
        when(objectMapper.readValue(anyString(), eq(TradeMessage.class)))
                .thenThrow(new IllegalArgumentException("malformed"));
        var record = new ConsumerRecord<String, String>("trade.accepted", 0, 1, "trade-1", "{");

        assertThatThrownBy(() -> listener.onTradeAccepted(record, acknowledgment))
                .isInstanceOf(PermanentIngestionException.class);
        verifyNoInteractions(idempotency, enrichment);
        verify(acknowledgment, never()).acknowledge();
    }

    private ConsumerRecord<String, String> record(TradeMessage message, String key, String stage) throws Exception {
        when(objectMapper.readValue(anyString(), eq(TradeMessage.class))).thenReturn(message);
        RecordHeaders headers = new RecordHeaders();
        var metadata = message.messageHeader();
        put(headers, EventHeaders.MESSAGE_ID, metadata.messageId());
        put(headers, EventHeaders.CORRELATION_ID, metadata.correlationId());
        put(headers, EventHeaders.EVENT_TYPE, metadata.eventType().name());
        put(headers, EventHeaders.SCHEMA_VERSION, metadata.schemaVersion());
        put(headers, EventHeaders.CREATED_TS, metadata.createdTimestamp().toString());
        put(headers, EventHeaders.STAGE, stage);
        ConsumerRecord<String, String> record = new ConsumerRecord<>("trade.accepted", 0, 0, key,
                "accepted-raw-json");
        headers.forEach(header -> record.headers().add(header));
        return record;
    }

    private TradeMessage message() {
        return new TradeMessage(new MessageHeader("message-1", "correlation-1", EventType.NEW_TRADE,
                "capstone-fpml-json-1.0", timestamp), new TradeMessage.Trade("trade-1", 1,
                "source-1", "FX_OPTION", LocalDate.parse("2026-09-30"), LocalDate.parse("2026-10-01"),
                null, List.of(new TradeMessage.Party("COUNTERPARTY", "PTY-CP-101")),
                new TradeMessage.Economics(new BigDecimal("100.000000001"), "USD", "BUY", "CALL",
                        new BigDecimal("1.0850000000001"), "EUR/USD", null, null),
                new TradeMessage.NonEconomicTerms("GENERIC", "ELECTRONIC", "FX_OPTION_STANDARD")));
    }

    private static void put(RecordHeaders headers, String name, String value) {
        headers.add(name, value.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }
}
