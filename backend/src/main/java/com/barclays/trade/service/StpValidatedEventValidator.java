package com.barclays.trade.service;

import com.capstone.events.EventHeaders;
import com.capstone.events.Stages;
import com.capstone.events.model.TradeStpValidatedMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Objects;

/** Shared phase-0 envelope/header/key validation for both outcome-specific groups. */
@Component
public class StpValidatedEventValidator {
    private static final String SCHEMA = "capstone-fpml-json-1.0";
    private final ObjectMapper mapper;
    public StpValidatedEventValidator(ObjectMapper mapper) { this.mapper = mapper; }

    public TradeStpValidatedMessage parseAndValidate(ConsumerRecord<String, String> record, String failedStage) {
        final TradeStpValidatedMessage event;
        try {
            if (record.value() == null) throw new IllegalArgumentException("Record value is null.");
            event = mapper.readValue(record.value(), TradeStpValidatedMessage.class);
        } catch (Exception malformed) {
            throw new PermanentIngestionException("Malformed stp.validated JSON.", malformed, failedStage);
        }
        if (event == null || event.messageHeader() == null || event.trade() == null || event.stpResult() == null
                || event.stpResult().status() == null) throw permanent("stp.validated envelope and outcome are required.", failedStage);
        var header = event.messageHeader();
        var trade = event.trade();
        if (blank(header.messageId()) || blank(header.correlationId()) || header.eventType() == null
                || !SCHEMA.equals(header.schemaVersion()) || header.createdTimestamp() == null) {
            throw permanent("stp.validated messageHeader is incomplete or unsupported.", failedStage);
        }
        if (blank(trade.tradeId()) || trade.version() == null || trade.version() < 1
                || blank(trade.productType()) || trade.economics() == null) {
            throw permanent("stp.validated trade is structurally incomplete.", failedStage);
        }
        if (header.eventType() == com.capstone.events.EventType.NEW_TRADE && trade.version() != 1) {
            throw permanent("NEW_TRADE version must be 1.", failedStage);
        }
        if (record.key() == null || !record.key().equals(trade.tradeId())) {
            throw permanent("Kafka key must match trade.tradeId.", failedStage);
        }
        if (event.stpResult().status() == TradeStpValidatedMessage.Status.PASS
                && (event.stpResult().reasons() == null || !event.stpResult().reasons().isEmpty())) {
            throw permanent("PASS stp.validated must have an empty reasons list.", failedStage);
        }
        if (event.stpResult().status() == TradeStpValidatedMessage.Status.FAIL
                && (event.stpResult().reasons() == null || event.stpResult().reasons().isEmpty()
                || event.stpResult().reasons().stream().anyMatch(reason -> reason == null
                || blank(reason.code()) || blank(reason.message())))) {
            throw permanent("FAIL stp.validated must contain coded reasons.", failedStage);
        }
        requireHeader(record, EventHeaders.MESSAGE_ID, header.messageId(), failedStage);
        requireHeader(record, EventHeaders.CORRELATION_ID, header.correlationId(), failedStage);
        requireHeader(record, EventHeaders.EVENT_TYPE, header.eventType().name(), failedStage);
        requireHeader(record, EventHeaders.SCHEMA_VERSION, header.schemaVersion(), failedStage);
        requireHeader(record, EventHeaders.STAGE, Stages.STP_VALIDATION, failedStage);
        requireHeader(record, EventHeaders.CREATED_TS, header.createdTimestamp().toString(), failedStage);
        return event;
    }

    private static void requireHeader(ConsumerRecord<String, String> record, String name, String expected,
                                      String failedStage) {
        Header header = record.headers().lastHeader(name);
        if (header == null || header.value() == null) throw permanent("Required Kafka header is missing: " + name, failedStage);
        String actual = new String(header.value(), StandardCharsets.UTF_8);
        boolean matches = EventHeaders.CREATED_TS.equals(name) ? timestampMatches(actual, expected)
                : Objects.equals(actual, expected);
        if (!matches) throw permanent("Kafka header does not match stp.validated metadata: " + name, failedStage);
    }
    private static boolean timestampMatches(String actual, String expected) {
        try { return Instant.parse(actual).equals(Instant.parse(expected)); }
        catch (RuntimeException invalid) { return false; }
    }
    private static boolean blank(String value) { return value == null || value.isBlank(); }
    private static PermanentIngestionException permanent(String message, String stage) {
        return new PermanentIngestionException(message, stage);
    }
}
