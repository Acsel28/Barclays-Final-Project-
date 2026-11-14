package com.barclays.trade.service;

import com.barclays.trade.model.Trade;
import com.barclays.trade.model.TradeException;
import com.capstone.events.EventHeaders;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import com.capstone.events.model.ExceptionCreatedMessage;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.LinkedHashMap;

@Component
public class ExceptionCreatedOutboxFactory {
    private final ObjectMapper mapper;
    public ExceptionCreatedOutboxFactory(ObjectMapper mapper) { this.mapper = mapper; }

    public Trade.OutboxIntent create(com.capstone.events.model.TradeStpValidatedMessage input,
                                     TradeException exception) {
        var source = input.messageHeader();
        var category = ExceptionCategoryWireMapper.map(exception.getCategory());
        var reasons = input.stpResult().reasons();
        String reasonCode = reasons.getFirst().code();
        String details = reasons.stream().map(reason -> reason.code() + ": " + reason.message())
                .reduce((left, right) -> left + "; " + right).orElseThrow();
        if (category.diagnosticCategory() != null) {
            details = "Internal category=" + category.diagnosticCategory() + "; " + details;
        }
        var body = new ExceptionCreatedMessage(
                new ExceptionCreatedMessage.MessageHeader(source.messageId(), source.correlationId(),
                        source.schemaVersion(), source.createdTimestamp()),
                new ExceptionCreatedMessage.ExceptionDetails(exception.getExceptionId(), exception.getTradeId(),
                        exception.getTradeVersion(), category.wireCategory(), reasonCode, details, Stages.STP_VALIDATION,
                        exception.getCreatedAt()));
        Trade.OutboxIntent intent = new Trade.OutboxIntent();
        intent.setEventId(source.messageId() + "::" + Stages.EXCEPTION_CREATION + "::" + Topics.EXCEPTION_CREATED);
        intent.setTopic(Topics.EXCEPTION_CREATED);
        intent.setKey(exception.getTradeId());
        try { intent.setPayload(mapper.writeValueAsString(body)); }
        catch (JacksonException failure) { throw new IllegalArgumentException("Exception event serialization failed.", failure); }
        intent.setHeaders(new LinkedHashMap<>());
        intent.getHeaders().put(EventHeaders.MESSAGE_ID, source.messageId());
        intent.getHeaders().put(EventHeaders.CORRELATION_ID, source.correlationId());
        intent.getHeaders().put(EventHeaders.EVENT_TYPE, source.eventType().name());
        intent.getHeaders().put(EventHeaders.SCHEMA_VERSION, source.schemaVersion());
        intent.getHeaders().put(EventHeaders.STAGE, Stages.EXCEPTION_CREATION);
        intent.getHeaders().put(EventHeaders.CREATED_TS, source.createdTimestamp().toString());
        intent.setCreatedAt(Instant.now());
        intent.setStatus(Trade.OutboxIntent.Status.PENDING);
        intent.setAttemptCount(0);
        return intent;
    }
}
