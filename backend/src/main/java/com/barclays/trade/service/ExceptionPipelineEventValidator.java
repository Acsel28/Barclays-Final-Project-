package com.barclays.trade.service;

import com.capstone.events.EventHeaders;
import com.capstone.events.EventType;
import com.capstone.events.Stages;
import com.capstone.events.model.ExceptionClassifiedMessage;
import com.capstone.events.model.ExceptionCreatedMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Objects;

/** Validation of the proposed exception pipeline events and their frozen Kafka metadata headers. */
@Component
public class ExceptionPipelineEventValidator {
    private static final String SCHEMA = "capstone-fpml-json-1.0";
    private static final java.util.Set<String> CREATED_CATEGORIES = java.util.Set.of("MISSING_ECONOMIC_DATA",
            "MISSING_REFERENCE_DATA", "TEMPLATE_ISSUE", "BUSINESS_RULE_FAILURE",
            "TECHNICAL_PROCESSING_FAILURE", "COUNTERPARTY_MATCHING_DISPUTE");
    private final ObjectMapper mapper;
    public ExceptionPipelineEventValidator(ObjectMapper mapper) { this.mapper = mapper; }

    public ExceptionCreatedMessage parseCreated(ConsumerRecord<String, String> record) {
        ExceptionCreatedMessage event = parse(record, ExceptionCreatedMessage.class, Stages.CLASSIFICATION);
        if (event.messageHeader() == null || event.exception() == null) throw permanent("exception.created envelope is incomplete.", Stages.CLASSIFICATION);
        validateCommon(record, event.messageHeader().messageId(), event.messageHeader().correlationId(),
                event.messageHeader().schemaVersion(), event.messageHeader().createdTimestamp(), Stages.EXCEPTION_CREATION, Stages.CLASSIFICATION,
                event.exception().tradeId());
        if (blank(event.exception().exceptionId()) || blank(event.exception().category())
                || blank(event.exception().reasonCode()) || blank(event.exception().details())
                || !Stages.STP_VALIDATION.equals(event.exception().sourceStage()) || event.exception().detectedAt() == null
                || event.exception().tradeVersion() == null || event.exception().tradeVersion() < 1) {
            throw permanent("exception.created details are incomplete.", Stages.CLASSIFICATION);
        }
        if (!CREATED_CATEGORIES.contains(event.exception().category())
                || !event.exception().exceptionId().equals("EXC-" + event.exception().tradeId() + "-"
                + event.exception().tradeVersion() + "-" + event.exception().category())) {
            throw permanent("exception.created category or deterministic identity is unsupported.", Stages.CLASSIFICATION);
        }
        return event;
    }

    public ExceptionClassifiedMessage parseClassified(ConsumerRecord<String, String> record) {
        ExceptionClassifiedMessage event = parse(record, ExceptionClassifiedMessage.class, Stages.WORKITEM_LINKING);
        if (event.messageHeader() == null || event.classification() == null) throw permanent("exception.classified envelope is incomplete.", Stages.WORKITEM_LINKING);
        validateCommon(record, event.messageHeader().messageId(), event.messageHeader().correlationId(),
                event.messageHeader().schemaVersion(), event.messageHeader().createdTimestamp(), Stages.CLASSIFICATION, Stages.WORKITEM_LINKING,
                event.classification().tradeId());
        var data = event.classification();
        if (blank(data.exceptionId()) || blank(data.category()) || blank(data.reasonCode())
                || blank(data.reason()) || blank(data.details())
                || blank(data.ownerQueue()) || blank(data.action()) || blank(data.priority())
                || data.tradeVersion() == null || data.tradeVersion() < 1) {
            throw permanent("exception.classified classification block is incomplete.", Stages.WORKITEM_LINKING);
        }
        return event;
    }

    private <T> T parse(ConsumerRecord<String, String> record, Class<T> type, String stage) {
        try {
            if (record.value() == null) throw new IllegalArgumentException("Record value is null.");
            return mapper.readValue(record.value(), type);
        } catch (Exception malformed) {
            throw new PermanentIngestionException("Malformed " + record.topic() + " JSON.", malformed, stage);
        }
    }

    private static void validateCommon(ConsumerRecord<String, String> record, String messageId,
                                       String correlationId, String schema, Instant createdTimestamp,
                                       String expectedHeaderStage, String failedStage, String tradeId) {
        if (blank(messageId) || blank(correlationId) || !SCHEMA.equals(schema) || createdTimestamp == null
                || blank(tradeId)) throw permanent("Exception event metadata/trade identity is incomplete or unsupported.", failedStage);
        EventType eventType;
        try { eventType = EventType.valueOf(header(record, EventHeaders.EVENT_TYPE)); }
        catch (RuntimeException invalid) { throw permanent("Exception event eventType header is missing or invalid.", failedStage); }
        if (record.key() == null || !record.key().equals(tradeId)) throw permanent("Kafka key must match tradeId.", failedStage);
        require(record, EventHeaders.MESSAGE_ID, messageId, failedStage);
        require(record, EventHeaders.CORRELATION_ID, correlationId, failedStage);
        require(record, EventHeaders.EVENT_TYPE, eventType.name(), failedStage);
        require(record, EventHeaders.SCHEMA_VERSION, schema, failedStage);
        require(record, EventHeaders.STAGE, expectedHeaderStage, failedStage);
        String timestamp = header(record, EventHeaders.CREATED_TS);
        try {
            if (!Instant.parse(timestamp).equals(createdTimestamp)) throw new IllegalArgumentException();
        } catch (RuntimeException invalid) { throw permanent("createdTimestamp header does not match event metadata.", failedStage); }
    }

    private static void require(ConsumerRecord<String, String> record, String name, String expected, String failedStage) {
        if (!Objects.equals(header(record, name), expected)) throw permanent("Kafka header missing or inconsistent: " + name, failedStage);
    }
    private static String header(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null || header.value() == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
    private static boolean blank(String value) { return value == null || value.isBlank(); }
    private static PermanentIngestionException permanent(String message, String stage) {
        return new PermanentIngestionException(message, stage);
    }
}
