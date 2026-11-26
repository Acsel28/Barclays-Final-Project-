package com.barclays.trade.service;

import com.barclays.trade.model.Trade;
import com.barclays.trade.model.TradeException;
import com.barclays.trade.model.WorkItem;
import com.capstone.events.EventHeaders;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import com.capstone.events.model.ExceptionClassifiedMessage;
import com.capstone.events.model.ExceptionCreatedMessage;
import com.capstone.events.model.ManualReviewRequiredMessage;
import com.capstone.events.model.WorkItemLinkedMessage;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.LinkedHashMap;

/** Producers for the three proposed M4/M5 contracts in phase-0 §4.5. */
@Component
public class ExceptionPipelineOutboxFactory {
    private final ObjectMapper mapper;
    public ExceptionPipelineOutboxFactory(ObjectMapper mapper) { this.mapper = mapper; }

    public Trade.OutboxIntent classified(ExceptionCreatedMessage input, String eventType, TradeException exception) {
        var source = input.messageHeader();
        var body = new ExceptionClassifiedMessage(header(source.messageId(), source.correlationId(),
                source.schemaVersion(), source.createdTimestamp()), new ExceptionClassifiedMessage.Classification(
                exception.getExceptionId(), exception.getTradeId(), exception.getTradeVersion(),
                exception.getCategory().name(), exception.getSourceReasonCode(), exception.getDescription(),
                exception.getSourceDetails() == null ? exception.getEvidence() == null
                        ? exception.getDescription() : String.join("; ", exception.getEvidence())
                        : exception.getSourceDetails(),
                exception.getOwnerQueue(), exception.getRecommendedAction(), exception.getPriority().name()));
        return intent(Topics.EXCEPTION_CLASSIFIED, exception.getTradeId(), source.messageId(), eventType,
                Stages.CLASSIFICATION, source.messageId() + "::" + Stages.CLASSIFICATION + "::" + Topics.EXCEPTION_CLASSIFIED,
                body, source.correlationId(), source.schemaVersion(), source.createdTimestamp());
    }

    public Trade.OutboxIntent linked(ExceptionClassifiedMessage input, String eventType, WorkItem item,
                                     Integer tradeVersion) {
        var source = input.messageHeader();
        var body = new WorkItemLinkedMessage(new WorkItemLinkedMessage.MessageHeader(source.messageId(), source.correlationId(),
                source.schemaVersion(), source.createdTimestamp()), new WorkItemLinkedMessage.WorkItem(
                item.getWorkItemId(), item.getExceptionId(), item.getTradeId(), tradeVersion,
                item.getOwnerQueue(), item.getPriority() == null ? null : item.getPriority().name(), item.getStatus()));
        return intent(Topics.WORKITEM_LINKED, item.getTradeId(), source.messageId(), eventType,
                Stages.WORKITEM_LINKING, source.messageId() + "::" + Stages.WORKITEM_LINKING + "::" + Topics.WORKITEM_LINKED,
                body, source.correlationId(), source.schemaVersion(), source.createdTimestamp());
    }

    public Trade.OutboxIntent manualReview(ExceptionClassifiedMessage input, String eventType,
                                          TradeException exception, String workItemId) {
        var source = input.messageHeader();
        var body = new ManualReviewRequiredMessage(new ManualReviewRequiredMessage.MessageHeader(source.messageId(), source.correlationId(),
                source.schemaVersion(), source.createdTimestamp()), new ManualReviewRequiredMessage.ManualReview(
                "MR-" + exception.getExceptionId(), exception.getExceptionId(), exception.getTradeId(),
                exception.getTradeVersion(), exception.getCategory().name(), exception.getDescription(), workItemId));
        return intent(Topics.MANUAL_REVIEW_REQUIRED, exception.getTradeId(), source.messageId(), eventType,
                Stages.WORKITEM_LINKING, "MR-" + exception.getExceptionId(),
                body, source.correlationId(), source.schemaVersion(), source.createdTimestamp());
    }

    private Trade.OutboxIntent intent(String topic, String tradeId, String messageId, String eventType, String stage,
                                     String eventId, Object body, String correlationId, String schemaVersion,
                                     Instant createdTimestamp) {
        Trade.OutboxIntent intent = new Trade.OutboxIntent();
        intent.setEventId(eventId);
        intent.setTopic(topic);
        intent.setKey(tradeId);
        try { intent.setPayload(mapper.writeValueAsString(body)); }
        catch (JacksonException failure) { throw new IllegalArgumentException("Exception pipeline event serialization failed.", failure); }
        var headers = new LinkedHashMap<String, String>();
        headers.put(EventHeaders.MESSAGE_ID, messageId);
        headers.put(EventHeaders.CORRELATION_ID, correlationId);
        headers.put(EventHeaders.EVENT_TYPE, eventType);
        headers.put(EventHeaders.SCHEMA_VERSION, schemaVersion);
        headers.put(EventHeaders.STAGE, stage);
        headers.put(EventHeaders.CREATED_TS, createdTimestamp.toString());
        intent.setHeaders(headers);
        intent.setCreatedAt(Instant.now());
        intent.setStatus(Trade.OutboxIntent.Status.PENDING);
        intent.setAttemptCount(0);
        return intent;
    }

    private static ExceptionClassifiedMessage.MessageHeader header(String messageId, String correlationId,
                                                                     String schemaVersion, Instant createdTimestamp) {
        return new ExceptionClassifiedMessage.MessageHeader(messageId, correlationId, schemaVersion, createdTimestamp);
    }
}
