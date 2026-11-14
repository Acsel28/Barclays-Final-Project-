package com.barclays.trade.service;

import com.barclays.trade.model.Trade;
import com.capstone.events.EventHeaders;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import com.capstone.events.model.TradeMessage;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/** Builds the deterministic durable intent that is stored in the trade's create operation. */
@Component
public class TradeAcceptedOutboxFactory {
    private final ObjectMapper objectMapper;

    public TradeAcceptedOutboxFactory(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public Trade.OutboxIntent create(TradeMessage message) {
        var header = message.messageHeader();
        Trade.OutboxIntent intent = new Trade.OutboxIntent();
        intent.setEventId(header.messageId() + "::" + Stages.INGESTION + "::" + Topics.TRADE_ACCEPTED);
        intent.setTopic(Topics.TRADE_ACCEPTED);
        intent.setKey(message.trade().tradeId());
        try {
            intent.setPayload(objectMapper.writeValueAsString(message));
        } catch (JacksonException exception) {
            throw new IllegalArgumentException("Trade contract could not be serialized.", exception);
        }
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(EventHeaders.MESSAGE_ID, header.messageId());
        headers.put(EventHeaders.CORRELATION_ID, header.correlationId());
        headers.put(EventHeaders.EVENT_TYPE, header.eventType().name());
        headers.put(EventHeaders.SCHEMA_VERSION, header.schemaVersion());
        headers.put(EventHeaders.STAGE, Stages.INGESTION);
        headers.put(EventHeaders.CREATED_TS, header.createdTimestamp().toString());
        intent.setHeaders(headers);
        intent.setCreatedAt(Instant.now());
        intent.setStatus(Trade.OutboxIntent.Status.PENDING);
        intent.setAttemptCount(0);
        return intent;
    }
}
