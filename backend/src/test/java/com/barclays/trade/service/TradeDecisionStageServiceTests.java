package com.barclays.trade.service;

import com.barclays.trade.enums.TradeStatus;
import com.barclays.trade.model.Confirmation;
import com.barclays.trade.model.Trade;
import com.barclays.trade.model.TradeException;
import com.barclays.trade.repository.ConfirmationRepository;
import com.barclays.trade.repository.TradeRepository;
import com.capstone.events.EventType;
import com.capstone.events.Topics;
import com.capstone.events.model.MessageHeader;
import com.capstone.events.model.TradeEnrichedMessage;
import com.capstone.events.model.TradeMessage;
import com.capstone.events.model.TradeStpValidatedMessage;
import org.junit.jupiter.api.Test;
import org.springframework.web.client.HttpClientErrorException;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class TradeDecisionStageServiceTests {
    private final TradeRepository trades = mock(TradeRepository.class);
    private final ConfirmationRepository confirmations = mock(ConfirmationRepository.class);
    private final ConfirmationService confirmationService = mock(ConfirmationService.class);
    private final ExceptionService exceptionService = mock(ExceptionService.class);
    private final ConfirmationGeneratedOutboxFactory confirmationEvents = mock(ConfirmationGeneratedOutboxFactory.class);
    private final ExceptionCreatedOutboxFactory exceptionEvents = mock(ExceptionCreatedOutboxFactory.class);
    private final ObjectMapper mapper = mock(ObjectMapper.class);

    @Test void passCreatesOnlyConfirmationAndPersistsItsIntentWithCanonicalTerms() throws Exception {
        var event = event(TradeStpValidatedMessage.Status.PASS, List.of());
        String raw = "pass-payload";
        String hash = TradeRawIngestionListener.sha256(raw);
        Trade trade = stored(event, hash, true);
        trade.getOutbox().add(enrichedIntent());
        when(mapper.readValue("enriched-payload", TradeEnrichedMessage.class)).thenReturn(enriched(true));
        when(trades.findById("TRD-1")).thenReturn(trade);
        when(trades.save(any())).thenAnswer(call -> call.getArgument(0));
        Confirmation confirmation = new Confirmation();
        confirmation.setConfirmationId("CNF-TRD-1-1");
        confirmation.setTradeId("TRD-1");
        confirmation.setTradeVersion(1);
        confirmation.setTemplateId("TPL-1");
        confirmation.setContractTermsSnapshot(event.trade());
        when(confirmationService.generateForKafka(eq(trade), eq("TPL-1"), any())).thenReturn(confirmation);
        Trade.OutboxIntent intent = output(Topics.CONFIRMATION_GENERATED);
        when(confirmationEvents.create(event, confirmation)).thenReturn(intent);

        doAnswer(call -> {
            assertThat(trade.getStatus()).isEqualTo(TradeStatus.STP_APPROVED);
            assertThat(trade.getOutbox()).doesNotContain(intent);
            return null;
        }).doNothing().when(confirmations).supersedeOlderKafkaConfirmations(eq("TRD-1"), eq(1), any());

        var result = service().confirm(event, raw, hash, 7L, () -> true);

        assertThat(result.outcome()).isEqualTo(TradeDecisionStageService.Result.Outcome.COMPLETED);
        service().confirm(event, raw, hash, 8L, () -> true);
        verify(trades, times(1)).save(any());
        assertThat(trade.getStatus()).isEqualTo(TradeStatus.CONFIRMED);
        assertThat(trade.getConfirmationId()).isEqualTo("CNF-TRD-1-1");
        assertThat(trade.canonicalTerms().contractTerms().economics().notionalAmount())
                .isEqualByComparingTo("100.000000000000000001");
        assertThat(trade.getOutbox()).contains(intent);
        verify(exceptionService, never()).createForKafka(any(), anyInt(), any(), anyLong(), any(), any());
        verify(confirmations, times(2)).supersedeOlderKafkaConfirmations(eq("TRD-1"), eq(1), any());
    }

    @Test void failCreatesOnlyExceptionAndMapsTheExistingInternalCategoryAtWireBoundary() throws Exception {
        var reasons = List.of(new TradeStpValidatedMessage.Reason("STATIC_REFERENCE_MISSING", "Counterparty reference missing"));
        var event = event(TradeStpValidatedMessage.Status.FAIL, reasons);
        String raw = "fail-payload";
        String hash = TradeRawIngestionListener.sha256(raw);
        Trade trade = stored(event, hash, false);
        when(trades.findById("TRD-1")).thenReturn(trade);
        when(trades.save(any())).thenAnswer(call -> call.getArgument(0));
        TradeException exception = new TradeException();
        exception.setExceptionId("EXC-TRD-1-1-MISSING_REFERENCE_DATA");
        exception.setTradeId("TRD-1");
        exception.setTradeVersion(1);
        exception.setCategory(com.barclays.trade.enums.ExceptionCategory.MISSING_STATIC_REFERENCE_DATA);
        exception.setCreatedAt(Instant.parse("2026-11-14T10:00:00Z"));
        when(exceptionService.createForKafka(eq("TRD-1"), eq(1), eq(List.of("Counterparty reference missing")), eq(3L), eq(hash), any()))
                .thenReturn(exception);
        Trade.OutboxIntent intent = output(Topics.EXCEPTION_CREATED);
        when(exceptionEvents.create(event, exception)).thenReturn(intent);

        service().createException(event, raw, hash, 3L, () -> true);

        assertThat(trade.getStatus()).isEqualTo(TradeStatus.EXCEPTION);
        assertThat(trade.getExceptionId()).isEqualTo(exception.getExceptionId());
        assertThat(trade.getOutbox()).contains(intent);
        verify(confirmationService, never()).generateForKafka(any(), any(), any());
        verifyNoInteractions(confirmations);
    }

    @Test void expiredOrStaleClaimStopsBeforeBusinessPersistence() {
        var event = event(TradeStpValidatedMessage.Status.FAIL,
                List.of(new TradeStpValidatedMessage.Reason("RULE", "A rule failed")));
        String raw = "fail-payload";
        String hash = TradeRawIngestionListener.sha256(raw);
        Trade trade = stored(event, hash, false);
        when(trades.findById("TRD-1")).thenReturn(trade);

        assertThatThrownBy(() -> service().createException(event, raw, hash, 1L, () -> false))
                .isInstanceOf(TransientIngestionException.class);
        verifyNoInteractions(exceptionService);
        verify(trades, never()).save(any());
    }

    @Test void couchRevisionConflictRereadsAndReconcilesWithoutOverwritingNewerTradeFields() {
        var event = event(TradeStpValidatedMessage.Status.FAIL,
                List.of(new TradeStpValidatedMessage.Reason("RULE", "A rule failed")));
        String raw = "fail-payload";
        String hash = TradeRawIngestionListener.sha256(raw);
        Trade original = stored(event, hash, false);
        Trade latest = stored(event, hash, false);
        latest.setSourceSystemTradeId("concurrent-update");
        when(trades.findById("TRD-1")).thenReturn(stored(event, hash, false), original, latest);
        when(trades.save(any())).thenThrow(new HttpClientErrorException(org.springframework.http.HttpStatus.CONFLICT))
                .thenAnswer(call -> call.getArgument(0));
        TradeException exception = new TradeException();
        exception.setExceptionId("EXC-TRD-1-1-BUSINESS_RULE_FAILURE");
        exception.setTradeId("TRD-1");
        exception.setTradeVersion(1);
        exception.setCategory(com.barclays.trade.enums.ExceptionCategory.BUSINESS_RULE_FAILURE);
        exception.setCreatedAt(Instant.now());
        when(exceptionService.createForKafka(eq("TRD-1"), eq(1), any(), eq(1L), eq(hash), any())).thenReturn(exception);
        when(exceptionEvents.create(eq(event), eq(exception))).thenReturn(output(Topics.EXCEPTION_CREATED));

        service().createException(event, raw, hash, 1L, () -> true);

        verify(trades, times(2)).save(any());
        assertThat(latest.getSourceSystemTradeId()).isEqualTo("concurrent-update");
    }

    @Test void redeliveryAfterExceptionAndTradeOutboxSaveRecoversWithoutDuplicateIntent() {
        var event = event(TradeStpValidatedMessage.Status.FAIL,
                List.of(new TradeStpValidatedMessage.Reason("RULE", "A rule failed")));
        String raw = "fail-payload";
        String hash = TradeRawIngestionListener.sha256(raw);
        Trade trade = stored(event, hash, false);
        when(trades.findById("TRD-1")).thenReturn(trade);
        when(trades.save(any())).thenAnswer(call -> call.getArgument(0));
        TradeException exception = new TradeException();
        exception.setExceptionId("EXC-TRD-1-1-BUSINESS_RULE_FAILURE");
        when(exceptionService.createForKafka(eq("TRD-1"), eq(1), any(), anyLong(), eq(hash), any()))
                .thenReturn(exception);
        when(exceptionEvents.create(event, exception)).thenReturn(output(Topics.EXCEPTION_CREATED));

        service().createException(event, raw, hash, 1L, () -> true);
        service().createException(event, raw, hash, 2L, () -> true);

        verify(trades, times(1)).save(any());
        assertThat(trade.getOutbox()).hasSize(2);
    }

    @Test void cannotCallConfirmationBusinessPathForFailOutcome() {
        var event = event(TradeStpValidatedMessage.Status.FAIL,
                List.of(new TradeStpValidatedMessage.Reason("RULE", "Failed")));
        assertThatThrownBy(() -> service().confirm(event, "fail-payload", "hash", 1L, () -> true))
                .isInstanceOf(PermanentIngestionException.class);
        verifyNoInteractions(confirmationService, trades);
    }

    @Test void cancellationNeverGeneratesConfirmationOrPdf() {
        var original = event(TradeStpValidatedMessage.Status.PASS, List.of());
        var header = original.messageHeader();
        var cancel = new TradeStpValidatedMessage(new MessageHeader(header.messageId(), header.correlationId(),
                EventType.CANCEL, header.schemaVersion(), header.createdTimestamp()), original.trade(), original.stpResult());
        String raw = "pass-payload";
        when(trades.findById("TRD-1")).thenReturn(stored(cancel, TradeRawIngestionListener.sha256(raw), true));
        assertThat(service().confirm(cancel, raw, TradeRawIngestionListener.sha256(raw), 1L, () -> true).outcome())
                .isEqualTo(TradeDecisionStageService.Result.Outcome.SKIPPED);
        verifyNoInteractions(confirmationService, confirmationEvents, confirmations);
        verify(trades, never()).save(any());
    }

    private TradeDecisionStageService service() {
        return new TradeDecisionStageService(trades, confirmations, confirmationService, exceptionService,
                confirmationEvents, exceptionEvents, mapper);
    }

    private static Trade stored(TradeStpValidatedMessage event, String hash, boolean pass) {
        Trade trade = new Trade();
        trade.setId("TRD-1"); trade.setTradeId("TRD-1"); trade.setMessageId("MSG-1");
        trade.setCorrelationId("CORR-1"); trade.setSchemaVersion("capstone-fpml-json-1.0");
        trade.setContractTradeDetails(event.trade());
        trade.setStpValidationPayloadHash(hash); trade.setStpValidationApproved(pass);
        trade.setStatus(pass ? TradeStatus.STP_APPROVED : TradeStatus.ENRICHED);
        trade.setOutbox(new java.util.ArrayList<>());
        Trade.OutboxIntent stp = new Trade.OutboxIntent();
        stp.setEventId("MSG-1::STP_VALIDATION::stp.validated");
        stp.setTopic(Topics.STP_VALIDATED); stp.setKey("TRD-1");
        stp.setPayload(pass ? "pass-payload" : "fail-payload");
        trade.getOutbox().add(stp);
        trade.setStpValidationPayloadHash("different-enriched-input-hash");
        return trade;
    }
    private static TradeStpValidatedMessage event(TradeStpValidatedMessage.Status status,
                                                 List<TradeStpValidatedMessage.Reason> reasons) {
        var terms = new TradeMessage.Trade("TRD-1", 1, "SRC-1", "FX_OPTION", LocalDate.parse("2026-11-13"),
                LocalDate.parse("2026-11-14"), LocalDate.parse("2027-11-14"), List.of(),
                new TradeMessage.Economics(new BigDecimal("100.000000000000000001"), "USD", "BUY", "CALL",
                        new BigDecimal("1.0850000000000000001"), "EUR/USD", null, null),
                new TradeMessage.NonEconomicTerms("GENERIC", "ELECTRONIC", "OPTION"));
        return new TradeStpValidatedMessage(new MessageHeader("MSG-1", "CORR-1", EventType.NEW_TRADE,
                "capstone-fpml-json-1.0", Instant.parse("2026-11-14T10:00:00Z")), terms,
                new TradeStpValidatedMessage.StpResult(status, reasons));
    }
    private static TradeEnrichedMessage enriched(boolean successful) {
        return new TradeEnrichedMessage(event(TradeStpValidatedMessage.Status.PASS, List.of()).messageHeader(),
                event(TradeStpValidatedMessage.Status.PASS, List.of()).trade(),
                new TradeEnrichedMessage.Enrichment("CP-1", "TPL-1", successful, List.of()));
    }
    private static Trade.OutboxIntent enrichedIntent() {
        Trade.OutboxIntent intent = new Trade.OutboxIntent();
        intent.setEventId("MSG-1::ENRICHMENT::trade.enriched");
        intent.setTopic(Topics.TRADE_ENRICHED); intent.setKey("TRD-1"); intent.setPayload("enriched-payload");
        return intent;
    }
    private static Trade.OutboxIntent output(String topic) {
        Trade.OutboxIntent intent = new Trade.OutboxIntent();
        intent.setEventId("MSG-1::STAGE::" + topic); intent.setTopic(topic); intent.setKey("TRD-1");
        intent.setPayload("output-payload"); intent.setHeaders(java.util.Map.of());
        intent.setStatus(Trade.OutboxIntent.Status.PENDING);
        return intent;
    }
}
