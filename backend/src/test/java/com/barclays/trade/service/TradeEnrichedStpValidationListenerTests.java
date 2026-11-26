package com.barclays.trade.service;

import com.capstone.events.EventHeaders;
import com.capstone.events.Stages;
import com.capstone.events.model.MessageHeader;
import com.capstone.events.model.TradeEnrichedMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.List;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class TradeEnrichedStpValidationListenerTests {
    private final ObjectMapper objectMapper = mock(ObjectMapper.class);
    private final TradeStpValidationService stp = mock(TradeStpValidationService.class);
    private final IdempotencyService idempotency = mock(IdempotencyService.class);
    private final IdempotencyLeaseHeartbeat heartbeat = mock(IdempotencyLeaseHeartbeat.class);
    private final IdempotencyLeaseHeartbeat.Guard guard = mock(IdempotencyLeaseHeartbeat.Guard.class);
    private final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    private final TradeMessageMapper mapper = new TradeMessageMapper();
    private TradeEnrichedStpValidationListener listener;
    private TradeEnrichedMessage message;
    private IdempotencyService.Claim claim;

    @BeforeEach void setUp() throws Exception {
        listener = new TradeEnrichedStpValidationListener(objectMapper, mapper, stp, idempotency, heartbeat);
        message = TradeStpValidatedOutboxFactoryTests.enriched(true);
        when(objectMapper.readValue(anyString(), eq(TradeEnrichedMessage.class))).thenReturn(message);
        claim = new IdempotencyService.Claim("idem::STP_VALIDATION::message-1", "message-1",
                Stages.STP_VALIDATION, "owner-1", 4L, TradeRawIngestionListener.sha256("original-enriched-json"));
        when(guard.isCurrent()).thenReturn(true);
        doAnswer(invocation -> {
            if (!guard.isCurrent()) throw new TransientIngestionException("lease lost", Stages.STP_VALIDATION);
            return null;
        }).when(guard).assertCurrent();
        when(heartbeat.start(any())).thenReturn(guard);
        when(idempotency.claim(anyString(), anyString(), anyString(), anyString())).thenReturn(
                new IdempotencyService.ClaimResult(IdempotencyService.Outcome.ACQUIRED, claim, null, null));
        when(idempotency.complete(claim)).thenReturn(new IdempotencyService.TransitionResult(
                IdempotencyService.TransitionOutcome.COMPLETED, null));
        when(stp.validateAndPersist(any(), anyString(), anyString(), anyLong(), any(BooleanSupplier.class)))
                .thenReturn(new TradeStpValidationService.ProcessingResult(
                        TradeStpValidationService.ProcessingResult.Outcome.PERSISTED,
                        new StpValidationService.StpResult(true, List.of()), "saved"));
    }

    @Test void claimsStpValidationAndAcknowledgesOnlyAfterDurableResultAndIdempotencyCompletion() {
        listener.onTradeEnriched(record("trade-1", Stages.ENRICHMENT), acknowledgment);

        verify(idempotency).claim(eq("message-1"), eq(Stages.STP_VALIDATION),
                eq(TradeRawIngestionListener.sha256("original-enriched-json")), anyString());
        verify(stp).validateAndPersist(eq(message), eq("original-enriched-json"),
                eq(TradeRawIngestionListener.sha256("original-enriched-json")), eq(4L), any(BooleanSupplier.class));
        verify(idempotency).complete(claim);
        verify(acknowledgment).acknowledge();
    }

    @Test void completedDuplicateAcknowledgesWithoutRunningBusinessStage() {
        when(idempotency.claim(anyString(), anyString(), anyString(), anyString())).thenReturn(
                new IdempotencyService.ClaimResult(IdempotencyService.Outcome.ALREADY_COMPLETED, null, null, null));

        listener.onTradeEnriched(record("trade-1", Stages.ENRICHMENT), acknowledgment);

        verify(acknowledgment).acknowledge();
        verifyNoInteractions(stp, heartbeat);
        verify(idempotency, never()).complete(any());
    }

    @Test void payloadConflictAndActiveLeaseAreNotAcknowledged() {
        when(idempotency.claim(anyString(), anyString(), anyString(), anyString())).thenReturn(
                new IdempotencyService.ClaimResult(IdempotencyService.Outcome.PAYLOAD_CONFLICT, null, null, null),
                new IdempotencyService.ClaimResult(IdempotencyService.Outcome.IN_PROGRESS, null, null, null));
        assertThatThrownBy(() -> listener.onTradeEnriched(record("trade-1", Stages.ENRICHMENT), acknowledgment))
                .isInstanceOf(PermanentIngestionException.class);
        assertThatThrownBy(() -> listener.onTradeEnriched(record("trade-1", Stages.ENRICHMENT), acknowledgment))
                .isInstanceOf(TransientIngestionException.class);
        verify(acknowledgment, never()).acknowledge();
        verifyNoInteractions(stp, heartbeat);
    }

    @Test void invalidKeyOrStageHeaderIsPermanentBeforeClaim() {
        assertThatThrownBy(() -> listener.onTradeEnriched(record("wrong-key", Stages.ENRICHMENT), acknowledgment))
                .isInstanceOf(PermanentIngestionException.class);
        assertThatThrownBy(() -> listener.onTradeEnriched(record("trade-1", Stages.STP_VALIDATION), acknowledgment))
                .isInstanceOf(PermanentIngestionException.class);
        verifyNoInteractions(idempotency, stp);
        verify(acknowledgment, never()).acknowledge();
    }

    @Test void malformedJsonAndMissingRequiredMetadataArePermanentAndUnacknowledged() throws Exception {
        when(objectMapper.readValue(eq("{"), eq(TradeEnrichedMessage.class)))
                .thenThrow(new IllegalArgumentException("malformed"));
        var malformed = new ConsumerRecord<String, String>("trade.enriched", 0, 2, "trade-1", "{");
        assertThatThrownBy(() -> listener.onTradeEnriched(malformed, acknowledgment))
                .isInstanceOf(PermanentIngestionException.class);

        var missingHeader = new ConsumerRecord<String, String>("trade.enriched", 0, 3, "trade-1",
                "original-enriched-json");
        missingHeader.headers().add(EventHeaders.CORRELATION_ID,
                "correlation-1".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        assertThatThrownBy(() -> listener.onTradeEnriched(missingHeader, acknowledgment))
                .isInstanceOf(PermanentIngestionException.class);

        verifyNoInteractions(idempotency, stp);
        verify(acknowledgment, never()).acknowledge();
    }

    @Test void leaseRenewalFailureStopsBeforeBusinessPersistenceAndDoesNotAcknowledge() {
        when(guard.isCurrent()).thenReturn(false);
        assertThatThrownBy(() -> listener.onTradeEnriched(record("trade-1", Stages.ENRICHMENT), acknowledgment))
                .isInstanceOf(TransientIngestionException.class);
        verifyNoInteractions(stp);
        verify(idempotency, never()).complete(any());
        verify(acknowledgment, never()).acknowledge();
    }

    @Test void failedDlqOrRetryPathIsLeftUnacknowledgedWhenStageCannotPersist() {
        when(stp.validateAndPersist(any(), anyString(), anyString(), anyLong(), any(BooleanSupplier.class)))
                .thenReturn(new TradeStpValidationService.ProcessingResult(
                        TradeStpValidationService.ProcessingResult.Outcome.RETRY,
                        new StpValidationService.StpResult(true, List.of()), "CouchDB conflict"));
        assertThatThrownBy(() -> listener.onTradeEnriched(record("trade-1", Stages.ENRICHMENT), acknowledgment))
                .isInstanceOf(TransientIngestionException.class);
        verify(acknowledgment, never()).acknowledge();
        verify(idempotency).fail(eq(claim), anyString());
    }

    private ConsumerRecord<String, String> record(String key, String stage) {
        RecordHeaders headers = new RecordHeaders();
        var metadata = message.messageHeader();
        put(headers, EventHeaders.MESSAGE_ID, metadata.messageId());
        put(headers, EventHeaders.CORRELATION_ID, metadata.correlationId());
        put(headers, EventHeaders.EVENT_TYPE, metadata.eventType().name());
        put(headers, EventHeaders.SCHEMA_VERSION, metadata.schemaVersion());
        put(headers, EventHeaders.CREATED_TS, metadata.createdTimestamp().toString());
        put(headers, EventHeaders.STAGE, stage);
        ConsumerRecord<String, String> record = new ConsumerRecord<>("trade.enriched", 0, 0, key,
                "original-enriched-json");
        headers.forEach(header -> record.headers().add(header));
        return record;
    }

    private static void put(RecordHeaders headers, String name, String value) {
        headers.add(name, value.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }
}
