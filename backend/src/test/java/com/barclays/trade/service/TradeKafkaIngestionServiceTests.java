package com.barclays.trade.service;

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
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class TradeKafkaIngestionServiceTests {
    @Mock private TradeRepository repository;

    @Test void writesTradeAndPendingOutboxIntentTogetherWithExactContractDecimals() {
        TradeMessageMapper mapper = new TradeMessageMapper();
        TradeIngestionService service = new TradeIngestionService(repository, mapper);
        Trade.OutboxIntent intent = pendingIntent();
        when(repository.findById("trade-1")).thenReturn(null);
        when(repository.save(any(Trade.class))).thenAnswer(invocation -> invocation.getArgument(0));

        var result = service.ingestKafka(message(), "hash-1", 4L, intent, () -> true);

        ArgumentCaptor<Trade> saved = ArgumentCaptor.forClass(Trade.class);
        verify(repository).save(saved.capture());
        Trade trade = saved.getValue();
        assertThat(result.outcome()).isEqualTo(TradeIngestionService.IngestionResult.Outcome.ACCEPTED);
        assertThat(trade.getContractTradeDetails().economics().notionalAmount())
                .isEqualByComparingTo(new BigDecimal("100.00000001"));
        assertThat(trade.getIngestionFencingToken()).isEqualTo(4L);
        assertThat(trade.getIngestionPayloadHash()).isEqualTo("hash-1");
        assertThat(trade.getOutbox()).containsExactly(intent);
        assertThat(trade.getStatus()).hasToString("RECEIVED");
    }

    @Test void sameInputAfterCrashRecoversTheAlreadyPersistedIntent() {
        Trade existing = persistedTrade();
        when(repository.findById("trade-1")).thenReturn(existing);
        var result = new TradeIngestionService(repository, new TradeMessageMapper())
                .ingestKafka(message(), "hash-1", 5L, pendingIntent(), () -> true);
        assertThat(result.outcome()).isEqualTo(TradeIngestionService.IngestionResult.Outcome.RECOVERED);
        verify(repository, never()).save(any());
    }

    @Test void duplicateTradeWithDifferentMessageNeverOverwrites() {
        Trade existing = persistedTrade();
        existing.setMessageId("different-message");
        when(repository.findById("trade-1")).thenReturn(existing);
        var result = new TradeIngestionService(repository, new TradeMessageMapper())
                .ingestKafka(message(), "hash-1", 5L, pendingIntent(), () -> true);
        assertThat(result.outcome()).isEqualTo(TradeIngestionService.IngestionResult.Outcome.CONFLICT);
        verify(repository, never()).save(any());
    }

    @Test void createRace409IsReReadAndReconciledWithoutUpdate() {
        when(repository.findById("trade-1")).thenReturn(null, persistedTrade());
        when(repository.save(any(Trade.class))).thenThrow(new HttpClientErrorException(org.springframework.http.HttpStatus.CONFLICT));
        var result = new TradeIngestionService(repository, new TradeMessageMapper())
                .ingestKafka(message(), "hash-1", 5L, pendingIntent(), () -> true);
        assertThat(result.outcome()).isEqualTo(TradeIngestionService.IngestionResult.Outcome.RECOVERED);
        verify(repository, times(1)).save(any());
        verify(repository, times(2)).findById("trade-1");
    }

    @Test void staleClaimStopsBeforeTradeLookupOrWrite() {
        assertThatThrownBy(() -> new TradeIngestionService(repository, new TradeMessageMapper())
                .ingestKafka(message(), "hash-1", 5L, pendingIntent(), () -> false))
                .isInstanceOf(TradeIngestionService.StaleIngestionClaimException.class);
        verifyNoInteractions(repository);
    }

    @Test void saveRaceWithDifferentMessageReturnsConflictAndNeverRetriesAsUpdate() {
        Trade existing = persistedTrade();
        existing.setMessageId("other-message");
        when(repository.findById("trade-1")).thenReturn(null, existing);
        when(repository.save(any(Trade.class))).thenThrow(new HttpClientErrorException(org.springframework.http.HttpStatus.CONFLICT));
        var result = new TradeIngestionService(repository, new TradeMessageMapper())
                .ingestKafka(message(), "hash-1", 5L, pendingIntent(), () -> true);
        assertThat(result.outcome()).isEqualTo(TradeIngestionService.IngestionResult.Outcome.CONFLICT);
        verify(repository, times(1)).save(any());
    }

    private static Trade persistedTrade() {
        Trade trade = new Trade();
        trade.setId("trade-1");
        trade.setTradeId("trade-1");
        trade.setMessageId("message-1");
        trade.setIngestionPayloadHash("hash-1");
        trade.setOutbox(List.of(pendingIntent()));
        return trade;
    }

    private static Trade.OutboxIntent pendingIntent() {
        Trade.OutboxIntent intent = new Trade.OutboxIntent();
        intent.setEventId("message-1::INGESTION::trade.accepted");
        intent.setStatus(Trade.OutboxIntent.Status.PENDING);
        return intent;
    }

    private static TradeMessage message() {
        return new TradeMessage(new MessageHeader("message-1", "correlation-1", EventType.NEW_TRADE,
                "capstone-fpml-json-1.0", Instant.parse("2026-10-01T10:00:00Z")),
                new TradeMessage.Trade("trade-1", 1, "src-1", "IRS", LocalDate.now(), null, null,
                        List.of(), new TradeMessage.Economics(new BigDecimal("100.00000001"), "USD",
                        "BUY", null, null, null, null, null), null));
    }
}
