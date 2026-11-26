package com.barclays.trade.service;

import com.barclays.trade.model.Confirmation;
import com.barclays.trade.model.Trade;
import com.capstone.events.EventHeaders;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import com.capstone.events.model.ConfirmationGeneratedMessage;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.LinkedHashMap;

@Component
public class ConfirmationGeneratedOutboxFactory {
    private final ObjectMapper mapper;
    public ConfirmationGeneratedOutboxFactory(ObjectMapper mapper) { this.mapper = mapper; }

    public Trade.OutboxIntent create(com.capstone.events.model.TradeStpValidatedMessage input,
                                     Confirmation confirmation) {
        var source = input.messageHeader();
        var body = new ConfirmationGeneratedMessage(
                new ConfirmationGeneratedMessage.MessageHeader(source.messageId(), source.correlationId(),
                        source.schemaVersion(), source.createdTimestamp()),
                new ConfirmationGeneratedMessage.Confirmation(confirmation.getConfirmationId(),
                        confirmation.getTradeId(), confirmation.getTemplateId(), "HTML", "GENERATED"));
        Trade.OutboxIntent intent = new Trade.OutboxIntent();
        intent.setEventId(source.messageId() + "::" + Stages.CONFIRMATION + "::" + Topics.CONFIRMATION_GENERATED);
        intent.setTopic(Topics.CONFIRMATION_GENERATED);
        intent.setKey(confirmation.getTradeId());
        try { intent.setPayload(mapper.writeValueAsString(body)); }
        catch (JacksonException failure) { throw new IllegalArgumentException("Confirmation event serialization failed.", failure); }
        intent.setHeaders(new LinkedHashMap<>());
        intent.getHeaders().put(EventHeaders.MESSAGE_ID, source.messageId());
        intent.getHeaders().put(EventHeaders.CORRELATION_ID, source.correlationId());
        intent.getHeaders().put(EventHeaders.EVENT_TYPE, source.eventType().name());
        intent.getHeaders().put(EventHeaders.SCHEMA_VERSION, source.schemaVersion());
        intent.getHeaders().put(EventHeaders.STAGE, Stages.CONFIRMATION);
        intent.getHeaders().put(EventHeaders.CREATED_TS, source.createdTimestamp().toString());
        intent.setCreatedAt(Instant.now());
        intent.setStatus(Trade.OutboxIntent.Status.PENDING);
        intent.setAttemptCount(0);
        return intent;
    }
}
