package com.barclays.trade.service;

import com.capstone.events.EventHeaders;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import com.capstone.events.model.TradeEnrichedMessage;
import com.capstone.events.model.TradeMessage;
import tools.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {
        "spring.kafka.listener.auto-startup=false", "app.outbox.enabled=false",
        "app.couchdb.username=test-user", "app.couchdb.password=test-password"
})
class TradeEnrichedOutboxFactoryTests {
    @Autowired private ObjectMapper objectMapper;

    @Test void createsDeterministicEnrichedEventWithTradeKeyHeadersAndExactDecimals() throws Exception {
        BigDecimal exactNotional = new BigDecimal("12345678901234567890.1234500");
        BigDecimal exactStrike = new BigDecimal("0.000000000000000000987654321");
        TradeMessage message = message(exactNotional, exactStrike);
        var result = new EnrichmentService.EnrichmentResult(true, "PTY-CP-101", "FX_OPTION_STANDARD", List.of());

        var intent = new TradeEnrichedOutboxFactory(objectMapper).create(message, result);
        TradeEnrichedMessage event = objectMapper.readValue(intent.getPayload(), TradeEnrichedMessage.class);

        assertThat(intent.getTopic()).isEqualTo(Topics.TRADE_ENRICHED);
        assertThat(intent.getKey()).isEqualTo("trade-1");
        assertThat(intent.getEventId()).isEqualTo("message-1::ENRICHMENT::trade.enriched");
        assertThat(intent.getHeaders()).containsEntry(EventHeaders.MESSAGE_ID, "message-1")
                .containsEntry(EventHeaders.CORRELATION_ID, "correlation-1")
                .containsEntry(EventHeaders.EVENT_TYPE, "NEW_TRADE")
                .containsEntry(EventHeaders.SCHEMA_VERSION, "capstone-fpml-json-1.0")
                .containsEntry(EventHeaders.STAGE, Stages.ENRICHMENT)
                .containsEntry(EventHeaders.CREATED_TS, "2026-10-01T10:00:00Z");
        assertThat(event.messageHeader()).isEqualTo(message.messageHeader());
        assertThat(event.trade()).isEqualTo(message.trade());
        assertThat(event.trade().economics().notionalAmount()).isEqualTo(exactNotional);
        assertThat(event.trade().economics().strike()).isEqualTo(exactStrike);
        assertThat(event.enrichment()).isEqualTo(new TradeEnrichedMessage.Enrichment(
                "PTY-CP-101", "FX_OPTION_STANDARD", true, List.of()));
    }

    private static TradeMessage message(BigDecimal notional, BigDecimal strike) {
        return new TradeMessage(new com.capstone.events.model.MessageHeader("message-1", "correlation-1",
                com.capstone.events.EventType.NEW_TRADE, "capstone-fpml-json-1.0",
                Instant.parse("2026-10-01T10:00:00Z")),
                new TradeMessage.Trade("trade-1", 1, "source-1", "FX_OPTION", LocalDate.parse("2026-09-30"),
                        LocalDate.parse("2026-10-01"), LocalDate.parse("2027-10-01"),
                        List.of(new TradeMessage.Party("COUNTERPARTY", "PTY-CP-101")),
                        new TradeMessage.Economics(notional, "USD", "BUY", "CALL", strike,
                                "EUR/USD", null, null),
                        new TradeMessage.NonEconomicTerms("GENERIC", "ELECTRONIC", "FX_OPTION_STANDARD")));
    }
}
