package com.barclays.trade.service;

import com.barclays.trade.enums.TradeStatus;
import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.TradeRepository;
import com.capstone.events.EventType;
import com.capstone.events.model.MessageHeader;
import com.capstone.events.model.TradeMessage;
import com.capstone.events.model.TradeMessage.*;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.web.client.HttpClientErrorException;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class TradeIngestionServiceTests {
    private final TradeRepository repository = mock(TradeRepository.class);
    private final TradeMessageMapper mapper = new TradeMessageMapper();
    private final ConfirmationService confirmations = mock(ConfirmationService.class);
    private final TradeIngestionService service = new TradeIngestionService(repository, mapper, confirmations);

    @Test
    void mapperPreservesAllContractMetadataAndNullableOptionalValues() {
        var trade = new TradeMessage.Trade("TRD-NULLABLE", 1, null, "FX_OPTION", null,
                null, null, null, economics(), null);
        var message = new TradeMessage(validHeader(), trade);

        var command = mapper.toIngestionCommand(message);

        assertThat(command.messageId()).isEqualTo("MSG-1");
        assertThat(command.correlationId()).isEqualTo("CORR-1");
        assertThat(command.eventType()).isEqualTo(EventType.NEW_TRADE);
        assertThat(command.schemaVersion()).isEqualTo("capstone-fpml-json-1.0");
        assertThat(command.createdTimestamp()).isEqualTo(Instant.parse("2026-01-15T10:30:00Z"));
        assertThat(command.trade().tradeId()).isEqualTo("TRD-NULLABLE");
        assertThat(command.trade().version()).isEqualTo(1);
        assertThat(command.trade().tradeDate()).isNull();
        assertThat(command.trade().effectiveDate()).isNull();
        assertThat(command.trade().maturityDate()).isNull();
        assertThat(command.trade().parties()).isNull();
        assertThat(command.trade().nonEconomicTerms()).isNull();
        assertThat(command.trade().sourceSystemTradeId()).isNull();
    }

    @Test
    void mapsAndPersistsValidContractTradeWithoutLosingExactDecimalTerms() {
        when(repository.findAll()).thenReturn(List.of());
        var message = validMessage(new BigDecimal("12345678901234567890.123456789"));

        var result = service.ingest(message);

        assertThat(result.outcome()).isEqualTo(TradeIngestionService.IngestionResult.Outcome.ACCEPTED);
        assertThat(result.tradeId()).isEqualTo("TRD-1");
        var saved = org.mockito.ArgumentCaptor.forClass(Trade.class);
        verify(repository).save(saved.capture());
        var persisted = saved.getValue();
        var contractTrade = persisted.getContractTradeDetails();
        var contractHeader = message.messageHeader();
        assertThat(persisted.getMessageId()).isEqualTo(contractHeader.messageId());
        assertThat(persisted.getCorrelationId()).isEqualTo(contractHeader.correlationId());
        assertThat(persisted.getSchemaVersion()).isEqualTo(contractHeader.schemaVersion());
        assertThat(contractTrade.tradeId()).isEqualTo(message.trade().tradeId());
        assertThat(contractTrade.version()).isEqualTo(message.trade().version());
        assertThat(contractTrade.tradeDate()).isEqualTo(message.trade().tradeDate());
        assertThat(contractTrade.effectiveDate()).isEqualTo(message.trade().effectiveDate());
        assertThat(contractTrade.maturityDate()).isEqualTo(message.trade().maturityDate());
        assertThat(contractTrade.parties()).isEqualTo(message.trade().parties());
        assertThat(contractTrade.nonEconomicTerms()).isEqualTo(message.trade().nonEconomicTerms());
        assertThat(contractTrade.economics().notionalAmount())
                .isEqualByComparingTo("12345678901234567890.123456789");
        assertThat(contractTrade.economics().strike()).isEqualByComparingTo("1.085");
        assertThat(contractTrade.economics().premiumAmount()).isEqualByComparingTo("12.00");
        assertThat(BigDecimal.valueOf(saved.getValue().getTradeDetails().economics().notionalAmount()))
                .isNotEqualByComparingTo("12345678901234567890.123456789");
        assertThat(persisted.getStatus()).isEqualTo(TradeStatus.RECEIVED);
        assertThat(contractHeader.eventType()).isEqualTo(EventType.NEW_TRADE);
        assertThat(contractHeader.createdTimestamp()).isEqualTo(Instant.parse("2026-01-15T10:30:00Z"));
    }

    @Test
    void rejectsMissingHeaderPayloadTradeIdAndVersion() {
        assertRejected(new TradeMessage(null, validTrade(1)));
        assertRejected(new TradeMessage(validHeader(), null));
        assertRejected(new TradeMessage(validHeader(), trade(" ", 1)));
        assertRejected(new TradeMessage(validHeader(), trade("TRD-1", null)));
        assertRejected(new TradeMessage(validHeader(), trade("TRD-1", 2)));
        var validTrade = trade("TRD-1", 1);
        assertRejected(new TradeMessage(validHeader(), new TradeMessage.Trade(validTrade.tradeId(),
                validTrade.version(), validTrade.sourceSystemTradeId(), validTrade.productType(),
                validTrade.tradeDate(), validTrade.effectiveDate(), validTrade.maturityDate(),
                java.util.Arrays.asList(new Party("BANK", "PTY-BANK-001"), null), validTrade.economics(),
                validTrade.nonEconomicTerms())));
        verifyNoInteractions(repository);
    }

    @Test
    void rejectsOtherMissingRequiredContractFields() {
        assertRejected(new TradeMessage(null, null));
        var original = validHeader();
        assertRejected(new TradeMessage(new MessageHeader(" ", original.correlationId(), original.eventType(),
                original.schemaVersion(), original.createdTimestamp()), validTrade(1)));
        assertRejected(new TradeMessage(new MessageHeader(original.messageId(), original.correlationId(),
                EventType.AMEND, original.schemaVersion(), original.createdTimestamp()), validTrade(1)));
        assertRejected(new TradeMessage(new MessageHeader(original.messageId(), original.correlationId(),
                original.eventType(), "wrong-schema", original.createdTimestamp()), validTrade(1)));
        assertRejected(new TradeMessage(new MessageHeader(original.messageId(), original.correlationId(),
                original.eventType(), original.schemaVersion(), null), validTrade(1)));
        assertRejected(new TradeMessage(validHeader(), new TradeMessage.Trade("TRD-1", 1, null, " ", null,
                null, null, null, economics(), null)));
        assertRejected(new TradeMessage(validHeader(), new TradeMessage.Trade("TRD-1", 1, null, "FX_OPTION", null,
                null, null, null, null, null)));
        verifyNoInteractions(repository);
    }

    @Test
    void mapperAcceptsContractLifecycleVersionRulesWithoutChangingRestNewOnlyBoundary() {
        var amend = lifecycleMessage(EventType.AMEND, 2, "MSG-AMEND", trade("TRD-1", 2, new BigDecimal("2.01")));
        var cancel = lifecycleMessage(EventType.CANCEL, 1, "MSG-CANCEL", trade("TRD-1", 1));

        assertThat(mapper.toIngestionCommand(amend).eventType()).isEqualTo(EventType.AMEND);
        assertThat(mapper.toIngestionCommand(cancel).trade().version()).isEqualTo(1);
        assertThat(service.ingest(amend).outcome()).isEqualTo(TradeIngestionService.IngestionResult.Outcome.REJECTED);
        verifyNoInteractions(repository);
    }

    @Test
    void contractEqualityIgnoresOnlyDecimalScaleAndKeepsAllDigitsSignificant() {
        var precise = trade("TRD-1", 1, new BigDecimal("1000000.000000000123"));
        var equivalent = trade("TRD-1", 1, new BigDecimal("1000000.0000000001230"));
        var rounded = trade("TRD-1", 1, new BigDecimal("1000000.000000000124"));

        assertThat(TradeMessageMapper.sameContractTerms(precise, equivalent)).isTrue();
        assertThat(TradeMessageMapper.sameContractTerms(precise, rounded)).isFalse();
    }

    @Test
    void amendmentAdvancesOneVersionPreservesPriorSnapshotAndExactNewTerms() {
        Trade existing = currentKafkaTrade(1);
        when(repository.findById("TRD-1")).thenReturn(existing);
        when(repository.save(any(Trade.class))).thenAnswer(call -> call.getArgument(0));
        var amend = lifecycleMessage(EventType.AMEND, 2, "MSG-AMEND", trade("TRD-1", 2,
                new BigDecimal("987654321.123456789")));
        var intent = outboxIntent("MSG-AMEND");

        var result = service.ingestKafka(amend, "amend-hash", 1L, intent, () -> true);

        assertThat(result.outcome()).isEqualTo(TradeIngestionService.IngestionResult.Outcome.ACCEPTED);
        assertThat(existing.getContractTradeDetails().version()).isEqualTo(2);
        assertThat(existing.canonicalTerms().contractTerms().economics().notionalAmount())
                .isEqualByComparingTo("987654321.123456789");
        assertThat(existing.getTradeHistory()).hasSize(1);
        assertThat(existing.getTradeHistory().getFirst().getContractTradeDetails().version()).isEqualTo(1);
        assertThat(existing.getLifecycleEvents()).extracting(Trade.LifecycleEvent::getMessageId)
                .contains("MSG-AMEND");
        assertThat(existing.getOutbox()).contains(intent);
        assertThat(existing.getStatus()).isEqualTo(TradeStatus.RECEIVED);
    }

    @Test
    void staleAndGapAmendmentsCannotOverwriteTheCurrentVersion() {
        Trade existing = currentKafkaTrade(2);
        when(repository.findById("TRD-1")).thenReturn(existing);
        var stale = lifecycleMessage(EventType.AMEND, 2, "MSG-STALE", trade("TRD-1", 2));
        var gap = lifecycleMessage(EventType.AMEND, 4, "MSG-GAP", trade("TRD-1", 4));

        assertThat(service.ingestKafka(stale, "stale-hash", 1L, outboxIntent("MSG-STALE"), () -> true).outcome())
                .isEqualTo(TradeIngestionService.IngestionResult.Outcome.CONFLICT);
        assertThat(service.ingestKafka(gap, "gap-hash", 1L, outboxIntent("MSG-GAP"), () -> true).outcome())
                .isEqualTo(TradeIngestionService.IngestionResult.Outcome.CONFLICT);
        verify(repository, never()).save(any());
    }

    @Test
    void cancelKeepsVersionAndTermsAndRedeliveryRecoversWithoutAnotherWrite() {
        Trade existing = currentKafkaTrade(1);
        when(repository.findById("TRD-1")).thenReturn(existing);
        when(repository.save(any(Trade.class))).thenAnswer(call -> call.getArgument(0));
        var cancel = lifecycleMessage(EventType.CANCEL, 1, "MSG-CANCEL", existing.getContractTradeDetails());

        doAnswer(call -> {
            assertThat(existing.getStatus()).isNotEqualTo(TradeStatus.CANCELLED);
            assertThat(existing.getLifecycleEvents().getLast().getCompleted()).isFalse();
            return null;
        }).when(confirmations).cancelGeneratedForKafka(eq("TRD-1"), any());

        var first = service.ingestKafka(cancel, "cancel-hash", 1L, null, () -> true);
        var replay = service.ingestKafka(cancel, "cancel-hash", 2L, null, () -> true);

        assertThat(first.outcome()).isEqualTo(TradeIngestionService.IngestionResult.Outcome.ACCEPTED);
        assertThat(replay.outcome()).isEqualTo(TradeIngestionService.IngestionResult.Outcome.RECOVERED);
        assertThat(existing.getStatus()).isEqualTo(TradeStatus.CANCELLED);
        assertThat(existing.getContractTradeDetails().version()).isEqualTo(1);
        assertThat(existing.getLifecycleEvents()).hasSize(1);
        var repeatedCancel = lifecycleMessage(EventType.CANCEL, 1, "MSG-CANCEL-NEW-ENVELOPE", existing.getContractTradeDetails());
        assertThat(service.ingestKafka(repeatedCancel, "cancel-new-envelope", 1L, null, () -> true).outcome())
                .isEqualTo(TradeIngestionService.IngestionResult.Outcome.RECOVERED);
        verify(repository, times(2)).save(existing); // cancellation receipt is marked complete after confirmation reconciliation
        verify(confirmations, times(1)).cancelGeneratedForKafka(eq("TRD-1"), any());
    }

    @Test
    void failedConfirmationCancellationDoesNotExposeCancelledAndRedeliveryFinishesTheReceipt() {
        Trade existing = currentKafkaTrade(1);
        when(repository.findById("TRD-1")).thenReturn(existing);
        when(repository.save(any(Trade.class))).thenAnswer(call -> call.getArgument(0));
        var cancel = lifecycleMessage(EventType.CANCEL, 1, "MSG-CANCEL", existing.getContractTradeDetails());
        doThrow(new TransientIngestionException("database temporarily unavailable")).doNothing()
                .when(confirmations).cancelGeneratedForKafka(eq("TRD-1"), any());
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                service.ingestKafka(cancel, "cancel-hash", 1L, null, () -> true))
                .isInstanceOf(TransientIngestionException.class);
        assertThat(existing.getStatus()).isNotEqualTo(TradeStatus.CANCELLED);
        assertThat(existing.getLifecycleEvents().getLast().getCompleted()).isFalse();
        var amend = lifecycleMessage(EventType.AMEND, 2, "MSG-AFTER-PENDING-CANCEL", trade("TRD-1", 2));
        assertThat(service.ingestKafka(amend, "amend-hash", 2L, outboxIntent("MSG-AFTER-PENDING-CANCEL"), () -> true).outcome())
                .isEqualTo(TradeIngestionService.IngestionResult.Outcome.RETRY);
        assertThat(service.ingestKafka(cancel, "cancel-hash", 2L, null, () -> true).outcome())
                .isEqualTo(TradeIngestionService.IngestionResult.Outcome.RECOVERED);
        assertThat(existing.getStatus()).isEqualTo(TradeStatus.CANCELLED);
        assertThat(existing.getLifecycleEvents().getLast().getCompleted()).isTrue();
    }

    @Test
    void cancelUsesTheCurrentVersionAndDoesNotReplaceStoredTradeTerms() {
        Trade existing = currentKafkaTrade(1);
        when(repository.findById("TRD-1")).thenReturn(existing);
        when(repository.save(any(Trade.class))).thenAnswer(call -> call.getArgument(0));
        var cancellation = lifecycleMessage(EventType.CANCEL, 1, "MSG-CANCEL-DIFFERENT-BODY",
                trade("TRD-1", 1, BigDecimal.TEN));

        var result = service.ingestKafka(cancellation, "cancel-hash-2", 1L, null, () -> true);

        assertThat(result.outcome()).isEqualTo(TradeIngestionService.IngestionResult.Outcome.ACCEPTED);
        assertThat(existing.getStatus()).isEqualTo(TradeStatus.CANCELLED);
        assertThat(existing.canonicalTerms().contractTerms().economics().notionalAmount())
                .isEqualByComparingTo(BigDecimal.ONE);
    }

    @Test
    void cancelledTradeRejectsLaterAmendmentAndDoesNotReactivate() {
        Trade existing = currentKafkaTrade(1);
        existing.setStatus(TradeStatus.CANCELLED);
        var amend = lifecycleMessage(EventType.AMEND, 2, "MSG-AFTER-CANCEL", trade("TRD-1", 2));
        when(repository.findById("TRD-1")).thenReturn(existing);

        var result = service.ingestKafka(amend, "amend-hash", 1L, outboxIntent("MSG-AFTER-CANCEL"), () -> true);

        assertThat(result.outcome()).isEqualTo(TradeIngestionService.IngestionResult.Outcome.CONFLICT);
        assertThat(existing.getStatus()).isEqualTo(TradeStatus.CANCELLED);
        verify(repository, never()).save(any());
    }

    @Test
    void returnsConflictAndNeverSavesDuplicateTradeId() {
        when(repository.findAll()).thenReturn(List.of(Map.of("tradeId", "TRD-1")));

        var result = service.ingest(validMessage(BigDecimal.ONE));

        assertThat(result.outcome()).isEqualTo(TradeIngestionService.IngestionResult.Outcome.CONFLICT);
        verify(repository, never()).save(any());
    }

    @Test
    void concurrentCouchDbCreateConflictReturnsConflictWithoutRetryingSave() {
        when(repository.findAll()).thenReturn(List.of());
        when(repository.save(any(Trade.class))).thenThrow(HttpClientErrorException.create(
                HttpStatus.CONFLICT, "Conflict", HttpHeaders.EMPTY, new byte[0], null));

        var result = service.ingest(validMessage(BigDecimal.ONE));

        assertThat(result.outcome()).isEqualTo(TradeIngestionService.IngestionResult.Outcome.CONFLICT);
        verify(repository, times(1)).findAll();
        verify(repository, times(1)).save(any(Trade.class));
        verifyNoMoreInteractions(repository);
    }

    @Test
    void ingestionDoesNotInvokeAnyLaterBusinessStage() {
        when(repository.findAll()).thenReturn(List.of());

        service.ingest(validMessage(BigDecimal.ONE));

        verify(repository).save(any(Trade.class));
        // The ingestion service has no enrichment, STP, confirmation, exception, work-item or audit dependencies.
        verify(repository).findAll();
        verifyNoMoreInteractions(repository);
    }

    private void assertRejected(TradeMessage message) {
        var result = service.ingest(message);
        assertThat(result.outcome()).isEqualTo(TradeIngestionService.IngestionResult.Outcome.REJECTED);
        assertThat(result.message()).isNotBlank();
    }

    private static TradeMessage validMessage(BigDecimal notional) {
        return new TradeMessage(validHeader(), trade("TRD-1", 1, notional));
    }

    private static TradeMessage.Trade validTrade(Integer version) { return trade("TRD-1", version); }
    private static TradeMessage.Trade trade(String id, Integer version) { return trade(id, version, BigDecimal.ONE); }
    private static TradeMessage.Trade trade(String id, Integer version, BigDecimal notional) {
        return new TradeMessage.Trade(id, version, "SRC-1", "FX_OPTION", LocalDate.parse("2026-01-15"),
                LocalDate.parse("2026-01-17"), LocalDate.parse("2026-04-17"),
                List.of(new Party("BANK", "PTY-BANK-001"), new Party("COUNTERPARTY", "PTY-CP-101")),
                economics(notional), new NonEconomicTerms("GENERIC", "ELECTRONIC", "FX_OPTION_STANDARD"));
    }
    private static Economics economics() { return economics(BigDecimal.ONE); }
    private static Economics economics(BigDecimal notional) {
        return new Economics(notional, "USD", "BUY", "CALL", new BigDecimal("1.085"), "EUR/USD",
                new BigDecimal("12.00"), "USD");
    }
    private static MessageHeader validHeader() {
        return new MessageHeader("MSG-1", "CORR-1", EventType.NEW_TRADE,
                "capstone-fpml-json-1.0", Instant.parse("2026-01-15T10:30:00Z"));
    }

    @Test void identicalBusinessVersionWithAnotherMessageIsAcknowledgedWithoutBusinessWrites() {
        Trade existing = currentKafkaTrade(1);
        when(repository.findById("TRD-1")).thenReturn(existing);
        existing.setIngestionPayloadHash("original-hash"); existing.setOutbox(List.of(outboxIntent("MSG-OLD")));
        var duplicate = lifecycleMessage(EventType.NEW_TRADE, 1, "MSG-RESUBMITTED", existing.getContractTradeDetails());
        var result = service.ingestKafka(duplicate, "new-envelope-hash", 1L, outboxIntent("MSG-RESUBMITTED"), () -> true);
        assertThat(result.outcome()).isEqualTo(TradeIngestionService.IngestionResult.Outcome.RECOVERED);
        assertThat(existing.getMessageId()).isEqualTo("MSG-OLD");
        assertThat(existing.getOutbox()).hasSize(1);
        verify(repository, never()).save(any());
        verifyNoInteractions(confirmations);
    }

    @Test void sameBusinessIdentityWithChangedTermsStillRequiresAnAmendment() {
        when(repository.findById("TRD-1")).thenReturn(currentKafkaTrade(1));
        var changed = lifecycleMessage(EventType.NEW_TRADE, 1, "MSG-CONFLICT", trade("TRD-1", 1, BigDecimal.TEN));
        assertThat(service.ingestKafka(changed, "changed", 1L, outboxIntent("MSG-CONFLICT"), () -> true).outcome())
                .isEqualTo(TradeIngestionService.IngestionResult.Outcome.CONFLICT);
        verify(repository, never()).save(any());
    }

    @Test void repeatingOriginalDatasetAfterAmendmentDoesNotRollBackCurrentVersion() {
        Trade existing = currentKafkaTrade(2);
        var original = trade("TRD-1", 1);
        var history = new Trade.TradeHistoryEntry(); history.setCanonicalContractTradeDetails(original);
        existing.setTradeHistory(List.of(history));
        var applied = new Trade.LifecycleEvent(); applied.setEventType("NEW_TRADE");
        applied.setTradeVersion(1); applied.setCompleted(true); existing.setLifecycleEvents(List.of(applied));
        when(repository.findById("TRD-1")).thenReturn(existing);
        var duplicate = lifecycleMessage(EventType.NEW_TRADE, 1, "MSG-ORIGINAL-AGAIN", original);
        assertThat(service.ingestKafka(duplicate, "different-envelope", 1L, outboxIntent("MSG-ORIGINAL-AGAIN"), () -> true).outcome())
                .isEqualTo(TradeIngestionService.IngestionResult.Outcome.RECOVERED);
        assertThat(existing.getContractTradeDetails().version()).isEqualTo(2);
        verify(repository, never()).save(any());
    }

    @Test void businessCreateRaceReconcilesTheWinningCouchDocument() {
        Trade existing = currentKafkaTrade(1);
        when(repository.findById("TRD-1")).thenReturn(null, existing);
        when(repository.save(any())).thenThrow(new HttpClientErrorException(HttpStatus.CONFLICT));
        existing.setIngestionPayloadHash("original-hash"); existing.setOutbox(List.of(outboxIntent("MSG-OLD")));
        var duplicate = lifecycleMessage(EventType.NEW_TRADE, 1, "MSG-RACING", existing.getContractTradeDetails());
        assertThat(service.ingestKafka(duplicate, "hash-racing", 1L, outboxIntent("MSG-RACING"), () -> true).outcome())
                .isEqualTo(TradeIngestionService.IngestionResult.Outcome.RECOVERED);
        verify(repository, times(1)).save(any());
        verify(repository, times(2)).findById("TRD-1");
    }

    private static Trade currentKafkaTrade(int version) {
        Trade trade = new Trade();
        trade.setId("TRD-1");
        trade.setTradeId("TRD-1");
        trade.setMessageId("MSG-OLD");
        trade.setCorrelationId("CORR-1");
        trade.setSchemaVersion("capstone-fpml-json-1.0");
        trade.setContractTradeDetails(trade("TRD-1", version));
        trade.setTradeDetails(new TradeMessageMapper().toLegacyPayload(trade.getContractTradeDetails()));
        trade.setStatus(TradeStatus.RECEIVED);
        trade.setOutbox(new java.util.ArrayList<>());
        return trade;
    }

    private static TradeMessage lifecycleMessage(EventType type, int version, String messageId,
                                                 TradeMessage.Trade trade) {
        return new TradeMessage(new MessageHeader(messageId, "CORR-1", type,
                "capstone-fpml-json-1.0", Instant.parse("2026-01-15T10:30:00Z")), trade);
    }

    private static Trade.OutboxIntent outboxIntent(String messageId) {
        Trade.OutboxIntent intent = new Trade.OutboxIntent();
        intent.setEventId(messageId + "::INGESTION::trade.accepted");
        intent.setTopic("trade.accepted");
        intent.setKey("TRD-1");
        intent.setPayload("payload-" + messageId);
        intent.setHeaders(Map.of("messageId", messageId));
        intent.setStatus(Trade.OutboxIntent.Status.PENDING);
        return intent;
    }
}
