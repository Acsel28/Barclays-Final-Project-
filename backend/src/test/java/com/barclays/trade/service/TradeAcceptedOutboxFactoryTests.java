package com.barclays.trade.service;

import com.capstone.events.EventType;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import com.capstone.events.model.MessageHeader;
import com.capstone.events.model.TradeMessage;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {
        "app.couchdb.username=test-user",
        "app.couchdb.password=test-password",
        "spring.kafka.listener.auto-startup=false",
        "app.outbox.enabled=false"
})
class TradeAcceptedOutboxFactoryTests {
    @Autowired private TradeAcceptedOutboxFactory factory;
    @Autowired private tools.jackson.databind.ObjectMapper objectMapper;

    @Test void createsDeterministicPhase0AcceptedIntentWithoutChangingContractPayload() throws Exception {
        Instant created = Instant.parse("2026-10-01T10:00:00Z");
        TradeMessage input = new TradeMessage(new MessageHeader("message-1", "correlation-1",
                EventType.NEW_TRADE, "capstone-fpml-json-1.0", created),
                new TradeMessage.Trade("trade-1", 1, "source-1", "IRS", LocalDate.parse("2026-09-30"),
                        LocalDate.parse("2026-10-01"), null, List.of(), new TradeMessage.Economics(
                        new BigDecimal("100.00000001"), "USD", "BUY", null, null, null, null, null), null));

        var intent = factory.create(input);
        TradeMessage payload = objectMapper.readValue(intent.getPayload(), TradeMessage.class);

        assertThat(intent.getEventId()).isEqualTo("message-1::INGESTION::trade.accepted");
        assertThat(intent.getTopic()).isEqualTo(Topics.TRADE_ACCEPTED);
        assertThat(intent.getKey()).isEqualTo("trade-1");
        assertThat(intent.getStatus()).isEqualTo(com.barclays.trade.model.Trade.OutboxIntent.Status.PENDING);
        assertThat(intent.getHeaders()).containsEntry("stage", Stages.INGESTION)
                .containsEntry("createdTimestamp", created.toString());
        assertThat(payload).isEqualTo(input);
        assertThat(payload.trade().economics().notionalAmount()).isEqualByComparingTo("100.00000001");
    }
}
