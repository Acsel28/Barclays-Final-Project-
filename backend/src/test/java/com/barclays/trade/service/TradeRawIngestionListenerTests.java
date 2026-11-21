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
class TradeRawIngestionListenerTests {
    @Mock private ObjectMapper json;
    @Mock private TradeIngestionService ingestion;
    @Mock private IdempotencyService idempotency;
    @Mock private IdempotencyLeaseHeartbeat heartbeat;
    @Mock private IdempotencyLeaseHeartbeat.Guard guard;
    @Mock private Acknowledgment acknowledgment;
    private TradeRawIngestionListener listener;
    private TradeAcceptedOutboxFactory outboxFactory;
    private final Instant timestamp = Instant.parse("2026-10-01T10:00:00Z");
    private final IdempotencyService.Claim claim = new IdempotencyService.Claim(
            "idem::INGESTION::message-1", "message-1", Stages.INGESTION, "owner", 1, "hash");

    @BeforeEach void setUp() {
        listener = new TradeRawIngestionListener(json, new TradeMessageMapper(), ingestion,
                new TradeAcceptedOutboxFactory(json), idempotency, heartbeat);
        lenient().when(heartbeat.start(any())).thenReturn(guard);
        lenient().when(guard.isCurrent()).thenReturn(true);
        lenient().doAnswer(invocation -> {
            if (!guard.isCurrent()) throw new TransientIngestionException("claim lost");
            return null;
        }).when(guard).assertCurrent();
        lenient().when(idempotency.claim(anyString(), anyString(), anyString(), anyString(), any(Instant.class))).thenReturn(
                new IdempotencyService.ClaimResult(IdempotencyService.Outcome.ACQUIRED, claim,
                        timestamp.plusSeconds(60), null));
        lenient().when(ingestion.ingestKafka(any(), anyString(), anyLong(), any(), any(BooleanSupplier.class)))
                .thenReturn(new TradeIngestionService.IngestionResult(
                        TradeIngestionService.IngestionResult.Outcome.ACCEPTED, "trade-1", "ok"));
        lenient().when(idempotency.complete(claim)).thenReturn(new IdempotencyService.TransitionResult(
                IdempotencyService.TransitionOutcome.COMPLETED, null));
        lenient().when(json.readValue(anyString(), eq(TradeMessage.class))).thenAnswer(invocation -> validMessage());
        lenient().when(json.writeValueAsString(any())).thenReturn("{\"messageHeader\":{},\"trade\":{}}");
    }

    @Test void validMessageIsClaimedPersistedCompletedAndAcknowledged() throws Exception {
        ConsumerRecord<String, String> record = record(validMessage(), "trade-1");
        listener.onTradeRaw(record, acknowledgment);
        verify(idempotency).claim(eq("message-1"), eq(Stages.INGESTION), anyString(), anyString(), any(Instant.class));
        verify(ingestion).ingestKafka(any(TradeMessage.class), anyString(), eq(1L), any(), any(BooleanSupplier.class));
        verify(idempotency).complete(claim);
        verify(acknowledgment).acknowledge();
        assertThat(TradeRawIngestionListener.sha256("payload")).hasSize(64);
    }

    @Test void malformedJsonIsPermanentAndNotAcknowledged() {
        var record = new ConsumerRecord<String, String>("trade.raw", 0, 2, "trade-1", "{" );
        assertThatThrownBy(() -> listener.onTradeRaw(record, acknowledgment))
                .isInstanceOf(PermanentIngestionException.class);
        verify(acknowledgment, never()).acknowledge();
        verifyNoInteractions(ingestion);
    }

    @Test void missingTradeIdIsPermanentAndNotAcknowledged() {
        TradeMessage invalid = new TradeMessage(validMessage().messageHeader(),
                new TradeMessage.Trade(" ", 1, null, "IRS", null, null, null, null,
                        new TradeMessage.Economics(null, null, null, null, null, null, null, null), null));
        assertThatThrownBy(() -> listener.onTradeRaw(record(invalid, "trade-1"), acknowledgment))
                .isInstanceOf(PermanentIngestionException.class);
        verifyNoInteractions(idempotency, ingestion);
        verify(acknowledgment, never()).acknowledge();
    }

    @Test void kafkaKeyMismatchIsPermanent() throws Exception {
        assertThatThrownBy(() -> listener.onTradeRaw(record(validMessage(), "other-trade"), acknowledgment))
                .isInstanceOf(PermanentIngestionException.class);
        verifyNoInteractions(idempotency, ingestion);
    }

    @Test void completedDuplicateAcknowledgesWithoutIngestion() throws Exception {
        when(idempotency.claim(anyString(), anyString(), anyString(), anyString(), any(Instant.class))).thenReturn(
                new IdempotencyService.ClaimResult(IdempotencyService.Outcome.ALREADY_COMPLETED,
                        null, null, null));
        listener.onTradeRaw(record(validMessage(), "trade-1"), acknowledgment);
        verify(acknowledgment).acknowledge();
        verifyNoInteractions(ingestion, heartbeat);
    }

    @Test void activeLeaseIsNotAcknowledgedOrProcessed() throws Exception {
        when(idempotency.claim(anyString(), anyString(), anyString(), anyString(), any(Instant.class))).thenReturn(
                new IdempotencyService.ClaimResult(IdempotencyService.Outcome.IN_PROGRESS, null,
                        timestamp.plusSeconds(60), null));
        assertThatThrownBy(() -> listener.onTradeRaw(record(validMessage(), "trade-1"), acknowledgment))
                .isInstanceOf(TransientIngestionException.class);
        verifyNoInteractions(ingestion, heartbeat);
        verify(acknowledgment, never()).acknowledge();
    }

    @Test void sameMessageIdDifferentPayloadIsPermanent() throws Exception {
        when(idempotency.claim(anyString(), anyString(), anyString(), anyString(), any(Instant.class))).thenReturn(
                new IdempotencyService.ClaimResult(IdempotencyService.Outcome.PAYLOAD_CONFLICT, null, null, null));
        assertThatThrownBy(() -> listener.onTradeRaw(record(validMessage(), "trade-1"), acknowledgment))
                .isInstanceOf(PermanentIngestionException.class);
        verifyNoInteractions(ingestion, heartbeat);
    }

    @Test void claimCompletionFailureDoesNotAcknowledge() throws Exception {
        when(idempotency.complete(claim)).thenReturn(new IdempotencyService.TransitionResult(
                IdempotencyService.TransitionOutcome.STALE_CLAIM, null));
        assertThatThrownBy(() -> listener.onTradeRaw(record(validMessage(), "trade-1"), acknowledgment))
                .isInstanceOf(TransientIngestionException.class);
        verify(acknowledgment, never()).acknowledge();
    }

    @Test void leaseRenewalFailureStopsBeforeTradePersistence() throws Exception {
        when(guard.isCurrent()).thenReturn(false);
        assertThatThrownBy(() -> listener.onTradeRaw(record(validMessage(), "trade-1"), acknowledgment))
                .isInstanceOf(TransientIngestionException.class);
        verifyNoInteractions(ingestion);
        verify(acknowledgment, never()).acknowledge();
    }

    @Test void couchDbFailureDoesNotAcknowledgeAndRemainsRetryable() throws Exception {
        when(ingestion.ingestKafka(any(), anyString(), anyLong(), any(), any(BooleanSupplier.class)))
                .thenThrow(new org.springframework.web.client.ResourceAccessException("couch unavailable"));
        assertThatThrownBy(() -> listener.onTradeRaw(record(validMessage(), "trade-1"), acknowledgment))
                .isInstanceOf(TransientIngestionException.class);
        verify(idempotency).fail(eq(claim), contains("couch unavailable"));
        verify(acknowledgment, never()).acknowledge();
    }

    private ConsumerRecord<String, String> record(TradeMessage message, String key) throws Exception {
        when(json.readValue(anyString(), eq(TradeMessage.class))).thenReturn(message);
        String body = "payload-" + message.trade().tradeId();
        RecordHeaders headers = new RecordHeaders();
        var metadata = message.messageHeader();
        put(headers, EventHeaders.MESSAGE_ID, metadata.messageId());
        put(headers, EventHeaders.CORRELATION_ID, metadata.correlationId());
        put(headers, EventHeaders.EVENT_TYPE, metadata.eventType().name());
        put(headers, EventHeaders.SCHEMA_VERSION, metadata.schemaVersion());
        put(headers, EventHeaders.CREATED_TS, metadata.createdTimestamp().toString());
        ConsumerRecord<String, String> record = new ConsumerRecord<>("trade.raw", 0, 0, key, body);
        headers.forEach(header -> record.headers().add(header));
        return record;
    }

    private TradeMessage validMessage() {
        return new TradeMessage(new MessageHeader("message-1", "correlation-1", EventType.NEW_TRADE,
                "capstone-fpml-json-1.0", timestamp), new TradeMessage.Trade("trade-1", 1, "src-1", "IRS",
                LocalDate.parse("2026-09-30"), LocalDate.parse("2026-10-01"), null,
                List.of(new TradeMessage.Party("PARTY_A", "A")),
                new TradeMessage.Economics(new BigDecimal("100.00000001"), "USD", "BUY", null,
                        null, null, null, null), null));
    }

    private static void put(RecordHeaders headers, String name, String value) {
        headers.add(name, value.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }
}
