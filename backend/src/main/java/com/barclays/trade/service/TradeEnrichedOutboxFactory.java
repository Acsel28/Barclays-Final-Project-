package com.barclays.trade.service;

import com.barclays.trade.model.Trade;
import com.capstone.events.EventHeaders;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import com.capstone.events.model.TradeEnrichedMessage;
import com.capstone.events.model.TradeMessage;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/** Creates a deterministic trade.enriched event intent while retaining BigDecimal contract terms. */
@Component
public class TradeEnrichedOutboxFactory {
    private final ObjectMapper objectMapper;

    public TradeEnrichedOutboxFactory(ObjectMapper objectMapper) { this.objectMapper = objectMapper; }

    public Trade.OutboxIntent create(TradeMessage message, EnrichmentService.EnrichmentResult result) {
        var header = message.messageHeader();
        var enrichment = new TradeEnrichedMessage.Enrichment(result.counterpartyId(), result.templateId(),
                result.successful(), result.issues());
        var event = new TradeEnrichedMessage(header, message.trade(), enrichment);

        Trade.OutboxIntent intent = new Trade.OutboxIntent();
        intent.setEventId(header.messageId() + "::" + Stages.ENRICHMENT + "::" + Topics.TRADE_ENRICHED);
        intent.setTopic(Topics.TRADE_ENRICHED);
        intent.setKey(message.trade().tradeId());
        try {
            intent.setPayload(objectMapper.writeValueAsString(event));
        } catch (JacksonException exception) {
            throw new IllegalArgumentException("Enriched trade contract could not be serialized.", exception);
        }
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(EventHeaders.MESSAGE_ID, header.messageId());
        headers.put(EventHeaders.CORRELATION_ID, header.correlationId());
        headers.put(EventHeaders.EVENT_TYPE, header.eventType().name());
        headers.put(EventHeaders.SCHEMA_VERSION, header.schemaVersion());
        headers.put(EventHeaders.STAGE, Stages.ENRICHMENT);
        headers.put(EventHeaders.CREATED_TS, header.createdTimestamp().toString());
        intent.setHeaders(headers);
        intent.setCreatedAt(Instant.now());
        intent.setStatus(Trade.OutboxIntent.Status.PENDING);
        intent.setAttemptCount(0);
        return intent;
    }
}
