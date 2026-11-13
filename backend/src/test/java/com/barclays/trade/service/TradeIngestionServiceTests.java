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
    private final TradeIngestionService service = new TradeIngestionService(repository, mapper);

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
}
