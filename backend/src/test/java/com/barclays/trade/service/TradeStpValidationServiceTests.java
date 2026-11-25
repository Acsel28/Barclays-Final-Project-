package com.barclays.trade.service;

import com.barclays.trade.enums.TradeStatus;
import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.TradeRepository;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.web.client.HttpClientErrorException;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class TradeStpValidationServiceTests {
    private final TradeRepository repository = mock(TradeRepository.class);
    private final StpValidationService businessRules = mock(StpValidationService.class);
    private final TradeStpValidatedOutboxFactory outboxFactory = mock(TradeStpValidatedOutboxFactory.class);

    @Test void persistsSuccessfulStpResultAndIntentAtomicallyWithoutLosingContractPrecision() {
        var input = TradeStpValidatedOutboxFactoryTests.enriched(true);
        String raw = "original-enriched-json";
        Trade trade = storedTrade(input, raw);
        Trade.OutboxIntent output = intent("message-1::STP_VALIDATION::stp.validated", Topics.STP_VALIDATED,
                "stp-json");
        when(repository.findById("trade-1")).thenReturn(trade);
        when(repository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));
        when(businessRules.validateContract(input.messageHeader(), input.trade(), input.enrichment()))
                .thenReturn(new StpValidationService.StpResult(true, List.of()));
        when(outboxFactory.create(eq(input), any())).thenReturn(output);

        var result = service().validateAndPersist(input, raw, TradeRawIngestionListener.sha256(raw), 3L, () -> true);

        ArgumentCaptor<Trade> saved = ArgumentCaptor.forClass(Trade.class);
        verify(repository).save(saved.capture());
        Trade updated = saved.getValue();
        assertThat(result.outcome()).isEqualTo(TradeStpValidationService.ProcessingResult.Outcome.PERSISTED);
        assertThat(updated.getStatus()).isEqualTo(TradeStatus.STP_APPROVED);
        assertThat(updated.getStpValidationApproved()).isTrue();
        assertThat(updated.getStpValidationReasons()).isEmpty();
        assertThat(updated.getStpValidationPayloadHash()).isEqualTo(TradeRawIngestionListener.sha256(raw));
        assertThat(updated.getStpValidationFencingToken()).isEqualTo(3L);
        assertThat(updated.canonicalTerms().contractTerms().economics().notionalAmount())
                .isEqualTo(new java.math.BigDecimal("100.000000000000000001"));
        assertThat(updated.getOutbox()).extracting(Trade.OutboxIntent::getEventId)
                .containsExactly("message-1::ENRICHMENT::trade.enriched", output.getEventId());
        verify(businessRules).validateContract(input.messageHeader(), input.trade(), input.enrichment());
    }

    @Test void unsuccessfulStpOutcomeIsPersistedWithoutCreatingExceptionOrWorkItemAndLeavesEnrichedStatus() {
        var input = TradeStpValidatedOutboxFactoryTests.enriched(false);
        String raw = "failed-enrichment-event";
        Trade trade = storedTrade(input, raw);
        when(repository.findById("trade-1")).thenReturn(trade);
        when(repository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));
        when(businessRules.validateContract(input.messageHeader(), input.trade(), input.enrichment())).thenReturn(
                new StpValidationService.StpResult(false, input.enrichment().issues()));
        when(outboxFactory.create(eq(input), any())).thenReturn(intent("message-1::STP_VALIDATION::stp.validated",
                Topics.STP_VALIDATED, "stp-failed-json"));

        var result = service().validateAndPersist(input, raw, TradeRawIngestionListener.sha256(raw), 1L, () -> true);

        assertThat(result.businessResult().approved()).isFalse();
        assertThat(trade.getStpValidationApproved()).isFalse();
        assertThat(trade.getStpValidationReasons()).containsExactly("Counterparty reference not found");
        assertThat(trade.getStatus()).isEqualTo(TradeStatus.ENRICHED);
        assertThat(trade.getOutbox()).hasSize(2);
    }

    @Test void redeliveryAfterAtomicSaveRecoversWithoutDuplicateIntent() {
        var input = TradeStpValidatedOutboxFactoryTests.enriched(true);
        String raw = "original-enriched-json";
        String hash = TradeRawIngestionListener.sha256(raw);
        Trade trade = storedTrade(input, raw);
        Trade.OutboxIntent output = intent("message-1::STP_VALIDATION::stp.validated", Topics.STP_VALIDATED,
                "stp-json");
        trade.setStatus(TradeStatus.STP_APPROVED);
        trade.setStpValidationApproved(true);
        trade.setStpValidationReasons(List.of());
        trade.setStpValidationPayloadHash(hash);
        trade.setStpValidationFencingToken(1L);
        trade.setOutbox(List.of(trade.getOutbox().getFirst(), output));
        when(repository.findById("trade-1")).thenReturn(trade);
        when(businessRules.validateContract(input.messageHeader(), input.trade(), input.enrichment()))
                .thenReturn(new StpValidationService.StpResult(true, List.of()));
        when(outboxFactory.create(eq(input), any())).thenReturn(output);

        var result = service().validateAndPersist(input, raw, hash, 2L, () -> true);

        assertThat(result.outcome()).isEqualTo(TradeStpValidationService.ProcessingResult.Outcome.RECOVERED);
        verify(repository, never()).save(any());
    }

    @Test void revisionConflictRereadsAndUpdatesLatestRevisionWithoutLosingNewerFields() {
        var input = TradeStpValidatedOutboxFactoryTests.enriched(true);
        String raw = "original-enriched-json";
        Trade first = storedTrade(input, raw);
        first.setRev("1-old");
        Trade latest = storedTrade(input, raw);
        latest.setRev("2-new");
        latest.setSourceSystemTradeId("newer-source-value");
        when(repository.findById("trade-1")).thenReturn(first, latest);
        when(repository.save(any()))
                .thenThrow(new HttpClientErrorException(org.springframework.http.HttpStatus.CONFLICT))
                .thenAnswer(invocation -> invocation.getArgument(0));
        when(businessRules.validateContract(input.messageHeader(), input.trade(), input.enrichment()))
                .thenReturn(new StpValidationService.StpResult(true, List.of()));
        when(outboxFactory.create(eq(input), any())).thenReturn(intent(
                "message-1::STP_VALIDATION::stp.validated", Topics.STP_VALIDATED, "stp-json"));

        var result = service().validateAndPersist(input, raw, TradeRawIngestionListener.sha256(raw), 4L, () -> true);

        ArgumentCaptor<Trade> saves = ArgumentCaptor.forClass(Trade.class);
        verify(repository, times(2)).save(saves.capture());
        assertThat(result.outcome()).isEqualTo(TradeStpValidationService.ProcessingResult.Outcome.PERSISTED);
        assertThat(saves.getAllValues()).extracting(Trade::getRev).containsExactly("1-old", "2-new");
        assertThat(saves.getAllValues().getLast().getSourceSystemTradeId()).isEqualTo("newer-source-value");
    }

    @Test void mismatchedInputOrNewerFenceCannotOverwriteTrade() {
        var input = TradeStpValidatedOutboxFactoryTests.enriched(true);
        String raw = "original-enriched-json";
        Trade trade = storedTrade(input, raw);
        trade.setStpValidationFencingToken(9L);
        when(repository.findById("trade-1")).thenReturn(trade);
        when(businessRules.validateContract(input.messageHeader(), input.trade(), input.enrichment()))
                .thenReturn(new StpValidationService.StpResult(true, List.of()));
        when(outboxFactory.create(eq(input), any())).thenReturn(intent("new-event", Topics.STP_VALIDATED, "payload"));

        var result = service().validateAndPersist(input, raw, "hash", 8L, () -> true);

        assertThat(result.outcome()).isEqualTo(TradeStpValidationService.ProcessingResult.Outcome.RETRY);
        verify(repository, never()).save(any());
    }

    @Test void lostLeaseStopsBeforeRepositoryRead() {
        var input = TradeStpValidatedOutboxFactoryTests.enriched(true);
        when(businessRules.validateContract(input.messageHeader(), input.trade(), input.enrichment()))
                .thenReturn(new StpValidationService.StpResult(true, List.of()));
        assertThatThrownBy(() -> service().validateAndPersist(input, "payload", "hash", 1L, () -> false))
                .isInstanceOf(TransientIngestionException.class);
        verify(repository, never()).findById(any());
    }

    private TradeStpValidationService service() {
        return new TradeStpValidationService(businessRules, outboxFactory, repository);
    }

    private static Trade storedTrade(com.capstone.events.model.TradeEnrichedMessage input, String raw) {
        Trade trade = new Trade();
        trade.setId("trade-1");
        trade.setTradeId("trade-1");
        trade.setMessageId(input.messageHeader().messageId());
        trade.setCorrelationId(input.messageHeader().correlationId());
        trade.setSchemaVersion(input.messageHeader().schemaVersion());
        trade.setContractTradeDetails(input.trade());
        trade.setTradeDetails(new TradeMessageMapper().toLegacyPayload(input.trade()));
        trade.setStatus(TradeStatus.ENRICHED);
        trade.setEnrichmentNotes(input.enrichment().issues());
        trade.setOutbox(List.of(intent("message-1::ENRICHMENT::trade.enriched", Topics.TRADE_ENRICHED, raw)));
        return trade;
    }

    private static Trade.OutboxIntent intent(String id, String topic, String payload) {
        Trade.OutboxIntent intent = new Trade.OutboxIntent();
        intent.setEventId(id);
        intent.setTopic(topic);
        intent.setKey("trade-1");
        intent.setPayload(payload);
        intent.setHeaders(Map.of("stage", Stages.STP_VALIDATION));
        intent.setStatus(Trade.OutboxIntent.Status.PENDING);
        return intent;
    }
}
