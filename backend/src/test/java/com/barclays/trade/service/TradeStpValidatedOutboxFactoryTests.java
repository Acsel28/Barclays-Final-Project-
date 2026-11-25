package com.barclays.trade.service;

import com.barclays.trade.model.Trade;
import com.capstone.events.EventHeaders;
import com.capstone.events.EventType;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import com.capstone.events.model.MessageHeader;
import com.capstone.events.model.TradeEnrichedMessage;
import com.capstone.events.model.TradeMessage;
import com.capstone.events.model.TradeStpValidatedMessage;
import tools.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class TradeStpValidatedOutboxFactoryTests {
    @Test void createsStpValidatedIntentWithOriginalEnvelopeAndActualOutcome() throws Exception {
        ObjectMapper mapper = mock(ObjectMapper.class);
        when(mapper.writeValueAsString(any())).thenReturn("stp-wire-json");
        var factory = new TradeStpValidatedOutboxFactory(mapper);
        var input = enriched(true);
        var result = new StpValidationService.StpResult(false, List.of("needs manual confirmation"));

        Trade.OutboxIntent intent = factory.create(input, result);

        ArgumentCaptor<Object> body = ArgumentCaptor.forClass(Object.class);
        verify(mapper).writeValueAsString(body.capture());
        TradeStpValidatedMessage event = (TradeStpValidatedMessage) body.getValue();
        assertThat(event.messageHeader()).isEqualTo(input.messageHeader());
        assertThat(event.trade()).isEqualTo(input.trade());
        assertThat(event.trade().economics().notionalAmount()).isEqualTo(new BigDecimal("100.000000000000000001"));
        assertThat(event.stpResult().status()).isEqualTo(TradeStpValidatedMessage.Status.FAIL);
        assertThat(event.stpResult().reasons()).containsExactly(
                new TradeStpValidatedMessage.Reason("STP_VALIDATION_FAILED", "needs manual confirmation"));
        assertThat(intent.getEventId()).isEqualTo("message-1::STP_VALIDATION::stp.validated");
        assertThat(intent.getTopic()).isEqualTo(Topics.STP_VALIDATED);
        assertThat(intent.getKey()).isEqualTo("trade-1");
        assertThat(intent.getPayload()).isEqualTo("stp-wire-json");
        assertThat(intent.getHeaders()).containsEntry(EventHeaders.MESSAGE_ID, "message-1")
                .containsEntry(EventHeaders.STAGE, Stages.STP_VALIDATION)
                .containsEntry(EventHeaders.SCHEMA_VERSION, "capstone-fpml-json-1.0")
                .containsEntry(EventHeaders.CREATED_TS, "2026-10-01T10:00:00Z");
        assertThat(intent.getStatus()).isEqualTo(Trade.OutboxIntent.Status.PENDING);
    }

    @Test void successfulStpUsesPassAndAnEmptyReasonsArray() throws Exception {
        ObjectMapper mapper = mock(ObjectMapper.class);
        when(mapper.writeValueAsString(any())).thenReturn("pass-json");
        var factory = new TradeStpValidatedOutboxFactory(mapper);
        var input = enriched(true);

        factory.create(input, new StpValidationService.StpResult(true, List.of()));

        ArgumentCaptor<Object> body = ArgumentCaptor.forClass(Object.class);
        verify(mapper).writeValueAsString(body.capture());
        TradeStpValidatedMessage event = (TradeStpValidatedMessage) body.getValue();
        assertThat(event.stpResult().status()).isEqualTo(TradeStpValidatedMessage.Status.PASS);
        assertThat(event.stpResult().reasons()).isEmpty();
    }

    static TradeEnrichedMessage enriched(boolean successful) {
        return new TradeEnrichedMessage(new MessageHeader("message-1", "correlation-1", EventType.NEW_TRADE,
                "capstone-fpml-json-1.0", Instant.parse("2026-10-01T10:00:00Z")),
                new TradeMessage.Trade("trade-1", 1, "source-1", "FX_OPTION", LocalDate.parse("2026-09-30"),
                        LocalDate.parse("2026-10-01"), LocalDate.parse("2027-10-01"),
                        List.of(new TradeMessage.Party("BANK", "PTY-BANK-001"),
                                new TradeMessage.Party("COUNTERPARTY", "PTY-CP-101")),
                        new TradeMessage.Economics(new BigDecimal("100.000000000000000001"), "USD", "BUY", "CALL",
                                new BigDecimal("1.0850000000000000001"), "EUR/USD", new BigDecimal("12000"), "USD"),
                        new TradeMessage.NonEconomicTerms("GENERIC", "ELECTRONIC", "FX_OPTION_STANDARD")),
                new TradeEnrichedMessage.Enrichment("PTY-CP-101", "FX_OPTION_STANDARD", successful,
                        successful ? List.of() : List.of("Counterparty reference not found")));
    }
}
