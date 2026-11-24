package com.barclays.trade.service;

import com.barclays.trade.enums.TradeStatus;
import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.TradeRepository;
import com.capstone.events.EventType;
import com.capstone.events.model.MessageHeader;
import com.capstone.events.model.TradeMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.web.client.HttpClientErrorException;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class TradeEnrichmentServiceTests {
    @Mock private TradeRepository repository;
    @Mock private TradeEnrichedOutboxFactory outboxFactory;

    @Test void appliesExistingEnrichmentRulesAndPersistsCanonicalTermsAndOutboxTogether() {
        TradeMessage message = message();
        Trade trade = storedTrade(message);
        Trade.OutboxIntent intent = intent("enriched-event", "payload-v1");
        when(repository.findById("trade-1")).thenReturn(trade);
        when(repository.save(any(Trade.class))).thenAnswer(invocation -> invocation.getArgument(0));
        when(outboxFactory.create(eq(message), any())).thenAnswer(invocation -> {
            EnrichmentService.EnrichmentResult result = invocation.getArgument(1);
            assertThat(result.successful()).isTrue();
            assertThat(result.counterpartyId()).isEqualTo("PTY-CP-101");
            return intent;
        });

        var result = service().enrichAndPersist(message, "sha256-accepted", 4L, () -> true);

        ArgumentCaptor<Trade> saved = ArgumentCaptor.forClass(Trade.class);
        verify(repository).save(saved.capture());
        Trade updated = saved.getValue();
        assertThat(result.outcome()).isEqualTo(TradeEnrichmentService.EnrichmentResult.Outcome.ENRICHED);
        assertThat(updated.getContractTradeDetails().economics().notionalAmount())
                .isEqualTo(new BigDecimal("100.000000000000000001"));
        assertThat(updated.getContractTradeDetails().economics().strike())
                .isEqualTo(new BigDecimal("1.0850000000000000001"));
        assertThat(updated.getTradeDetails().economics().notionalAmount()).isEqualTo(100.0d);
        assertThat(updated.getStatus()).isEqualTo(TradeStatus.ENRICHED);
        assertThat(updated.getEnrichmentNotes()).isEmpty();
        assertThat(updated.getEnrichmentPayloadHash()).isEqualTo("sha256-accepted");
        assertThat(updated.getEnrichmentFencingToken()).isEqualTo(4L);
        assertThat(updated.getOutbox()).containsExactly(intent);
    }

    @Test void enrichmentIssuesArePersistedAsStageResultWithoutCreatingLaterStageDocuments() {
        TradeMessage message = messageWithInvalidCounterparty();
        Trade trade = storedTrade(message);
        when(repository.findById("trade-1")).thenReturn(trade);
        when(repository.save(any(Trade.class))).thenAnswer(invocation -> invocation.getArgument(0));
        when(outboxFactory.create(eq(message), any())).thenAnswer(invocation -> intent("event-2", "payload-2"));

        var result = service().enrichAndPersist(message, "hash-2", 1L, () -> true);

        assertThat(result.businessResult().successful()).isFalse();
        assertThat(trade.getStatus()).isEqualTo(TradeStatus.ENRICHED);
        assertThat(trade.getEnrichmentNotes()).anyMatch(issue -> issue.contains("Counterparty reference not found"));
        assertThat(trade.getOutbox()).hasSize(1);
    }

    @Test void enrichmentDoesNotOverwriteTradeStateAdvancedByAnotherPipelineStage() {
        TradeMessage message = message();
        Trade trade = storedTrade(message);
        trade.setStatus(TradeStatus.CONFIRMED);
        when(repository.findById("trade-1")).thenReturn(trade);
        when(repository.save(any(Trade.class))).thenAnswer(invocation -> invocation.getArgument(0));
        when(outboxFactory.create(eq(message), any())).thenReturn(intent("event-confirmed", "payload-confirmed"));

        var result = service().enrichAndPersist(message, "hash-confirmed", 2L, () -> true);

        assertThat(result.outcome()).isEqualTo(TradeEnrichmentService.EnrichmentResult.Outcome.ENRICHED);
        assertThat(trade.getStatus()).isEqualTo(TradeStatus.CONFIRMED);
        assertThat(trade.getOutbox()).hasSize(1);
    }

    @Test void samePersistedInputRecoversWithoutDuplicateIntent() {
        TradeMessage message = message();
        Trade trade = storedTrade(message);
        trade.setEnrichmentPayloadHash("hash-1");
        Trade.OutboxIntent intent = intent("event-1", "payload-1");
        trade.setOutbox(List.of(intent));
        when(repository.findById("trade-1")).thenReturn(trade);
        when(outboxFactory.create(eq(message), any())).thenReturn(intent);

        var result = service().enrichAndPersist(message, "hash-1", 2L, () -> true);

        assertThat(result.outcome()).isEqualTo(TradeEnrichmentService.EnrichmentResult.Outcome.RECOVERED);
        verify(repository, never()).save(any());
    }

    @Test void stalePayloadOrNewerFencingTokenCannotOverwriteTrade() {
        TradeMessage message = message();
        Trade trade = storedTrade(message);
        trade.setEnrichmentPayloadHash("different-hash");
        when(repository.findById("trade-1")).thenReturn(trade);
        when(outboxFactory.create(eq(message), any())).thenReturn(intent("event", "payload"));

        var conflict = service().enrichAndPersist(message, "hash-1", 2L, () -> true);
        assertThat(conflict.outcome()).isEqualTo(TradeEnrichmentService.EnrichmentResult.Outcome.CONFLICT);
        verify(repository, never()).save(any());

        trade.setEnrichmentPayloadHash(null);
        trade.setEnrichmentFencingToken(3L);
        var stale = service().enrichAndPersist(message, "hash-1", 2L, () -> true);
        assertThat(stale.outcome()).isEqualTo(TradeEnrichmentService.EnrichmentResult.Outcome.RETRY);
        verify(repository, never()).save(any());
    }

    @Test void revisionConflictRereadsLatestTradeAndRetriesTargetedUpdate() {
        TradeMessage message = message();
        Trade initial = storedTrade(message);
        initial.setRev("1-old");
        Trade latest = storedTrade(message);
        latest.setRev("2-new");
        when(repository.findById("trade-1")).thenReturn(initial, latest);
        when(repository.save(any(Trade.class)))
                .thenThrow(new HttpClientErrorException(org.springframework.http.HttpStatus.CONFLICT))
                .thenAnswer(invocation -> invocation.getArgument(0));
        when(outboxFactory.create(eq(message), any())).thenReturn(intent("event-3", "payload-3"));

        var result = service().enrichAndPersist(message, "hash-3", 8L, () -> true);

        assertThat(result.outcome()).isEqualTo(TradeEnrichmentService.EnrichmentResult.Outcome.ENRICHED);
        ArgumentCaptor<Trade> saves = ArgumentCaptor.forClass(Trade.class);
        verify(repository, times(2)).save(saves.capture());
        assertThat(saves.getAllValues()).extracting(Trade::getRev).containsExactly("1-old", "2-new");
        assertThat(saves.getAllValues().getLast().getOutbox()).singleElement()
                .satisfies(savedIntent -> {
                    assertThat(savedIntent.getEventId()).isEqualTo("event-3");
                    assertThat(savedIntent.getPayload()).isEqualTo("payload-3");
                });
    }

    @Test void revisionConflictReconcilesAnotherWorkersCommittedIntent() {
        TradeMessage message = message();
        Trade initial = storedTrade(message);
        initial.setRev("1-old");
        Trade committed = storedTrade(message);
        committed.setRev("2-winner");
        committed.setEnrichmentPayloadHash("hash-race");
        Trade.OutboxIntent intent = intent("event-race", "payload-race");
        committed.setOutbox(List.of(intent));
        when(repository.findById("trade-1")).thenReturn(initial, committed);
        when(repository.save(any(Trade.class)))
                .thenThrow(new HttpClientErrorException(org.springframework.http.HttpStatus.CONFLICT));
        when(outboxFactory.create(eq(message), any())).thenReturn(intent);

        var result = service().enrichAndPersist(message, "hash-race", 8L, () -> true);

        assertThat(result.outcome()).isEqualTo(TradeEnrichmentService.EnrichmentResult.Outcome.RECOVERED);
        verify(repository, times(1)).save(any(Trade.class));
        verify(repository, times(2)).findById("trade-1");
    }

    @Test void expiredLeaseGuardStopsBeforeAnyRepositoryRead() {
        TradeMessage message = message();
        when(outboxFactory.create(eq(message), any())).thenReturn(intent("event", "payload"));
        assertThatThrownBy(() -> service().enrichAndPersist(message, "hash", 1L, () -> false))
                .isInstanceOf(TransientIngestionException.class);
        verifyNoInteractions(repository);
    }

    private TradeEnrichmentService service() {
        var references = mock(com.barclays.trade.repository.ReferenceDataRepository.class);
        var snapshot = new java.util.HashMap<String, com.barclays.trade.repository.ReferenceDataRepository.Reference>();
        lenient().when(references.findByIds(any(String[].class))).thenAnswer(call -> snapshot);
        for (String id : List.of("PTY-CP-101", "PTY-CP-102", "PTY-CP-103", "FX_OPTION", "FX_OPTION_STANDARD")) {
            var ref = new com.barclays.trade.repository.ReferenceDataRepository.Reference();
            ref.setId(id); ref.setActive(true); ref.setProductType("FX_OPTION");
            ref.setDocumentType(id.startsWith("PTY-") ? "counterparty" :
                    id.equals("FX_OPTION") ? "product" : "confirmation_template");
            snapshot.put(id, ref);
        }
        return new TradeEnrichmentService(new EnrichmentService(references), outboxFactory, repository);
    }

    private static Trade storedTrade(TradeMessage message) {
        Trade trade = new Trade();
        trade.setId("trade-1");
        trade.setTradeId("trade-1");
        trade.setMessageId(message.messageHeader().messageId());
        trade.setCorrelationId(message.messageHeader().correlationId());
        trade.setSchemaVersion(message.messageHeader().schemaVersion());
        trade.setContractTradeDetails(message.trade());
        trade.setTradeDetails(new TradeMessageMapper().toLegacyPayload(message.trade()));
        trade.setStatus(TradeStatus.RECEIVED);
        trade.setOutbox(List.of());
        return trade;
    }

    private static Trade.OutboxIntent intent(String eventId, String payload) {
        Trade.OutboxIntent intent = new Trade.OutboxIntent();
        intent.setEventId(eventId);
        intent.setTopic("trade.enriched");
        intent.setKey("trade-1");
        intent.setPayload(payload);
        intent.setHeaders(Map.of("stage", "ENRICHMENT"));
        intent.setStatus(Trade.OutboxIntent.Status.PENDING);
        return intent;
    }

    private static TradeMessage message() {
        return makeMessage("PTY-CP-101");
    }

    private static TradeMessage messageWithInvalidCounterparty() {
        return makeMessage("UNKNOWN-CP");
    }

    private static TradeMessage makeMessage(String counterpartyId) {
        return new TradeMessage(new MessageHeader("message-1", "correlation-1", EventType.NEW_TRADE,
                "capstone-fpml-json-1.0", Instant.parse("2026-10-01T10:00:00Z")),
                new TradeMessage.Trade("trade-1", 1, "source-1", "FX_OPTION", LocalDate.parse("2026-09-30"),
                        LocalDate.parse("2026-10-01"), LocalDate.parse("2027-10-01"),
                        List.of(new TradeMessage.Party("COUNTERPARTY", counterpartyId)),
                        new TradeMessage.Economics(new BigDecimal("100.000000000000000001"), "USD", "BUY",
                                "CALL", new BigDecimal("1.0850000000000000001"), "EUR/USD", null, null),
                        new TradeMessage.NonEconomicTerms("GENERIC", "ELECTRONIC", "FX_OPTION_STANDARD")));
    }
}
