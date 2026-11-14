package com.barclays.trade.service;

import com.barclays.trade.model.Trade;
import com.capstone.events.EventHeaders;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import com.capstone.events.model.TradeEnrichedMessage;
import com.capstone.events.model.TradeStpValidatedMessage;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Creates the deterministic stp.validated intent using the existing event envelope. */
@Component
public class TradeStpValidatedOutboxFactory {
    private final ObjectMapper objectMapper;

    public TradeStpValidatedOutboxFactory(ObjectMapper objectMapper) { this.objectMapper = objectMapper; }

    public Trade.OutboxIntent create(TradeEnrichedMessage input, StpValidationService.StpResult result) {
        var header = input.messageHeader();
        // The existing STP API provides text-only reasons; preserve them verbatim under a general contract code.
        var reasons = result.reasons().stream()
                .map(message -> new TradeStpValidatedMessage.Reason("STP_VALIDATION_FAILED", message))
                .toList();
        var event = new TradeStpValidatedMessage(header, input.trade(), new TradeStpValidatedMessage.StpResult(
                result.approved() ? TradeStpValidatedMessage.Status.PASS : TradeStpValidatedMessage.Status.FAIL,
                result.approved() ? List.of() : reasons));

        Trade.OutboxIntent intent = new Trade.OutboxIntent();
        intent.setEventId(header.messageId() + "::" + Stages.STP_VALIDATION + "::" + Topics.STP_VALIDATED);
        intent.setTopic(Topics.STP_VALIDATED);
        intent.setKey(input.trade().tradeId());
        try {
            intent.setPayload(objectMapper.writeValueAsString(event));
        } catch (JacksonException exception) {
            throw new IllegalArgumentException("STP validated event could not be serialized.", exception);
        }
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(EventHeaders.MESSAGE_ID, header.messageId());
        headers.put(EventHeaders.CORRELATION_ID, header.correlationId());
        headers.put(EventHeaders.EVENT_TYPE, header.eventType().name());
        headers.put(EventHeaders.SCHEMA_VERSION, header.schemaVersion());
        headers.put(EventHeaders.STAGE, Stages.STP_VALIDATION);
        headers.put(EventHeaders.CREATED_TS, header.createdTimestamp().toString());
        intent.setHeaders(headers);
        intent.setCreatedAt(Instant.now());
        intent.setStatus(Trade.OutboxIntent.Status.PENDING);
        intent.setAttemptCount(0);
        return intent;
    }
}
