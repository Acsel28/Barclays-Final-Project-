package com.barclays.trade.service;

import com.capstone.events.model.ExceptionCreatedMessage;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {"spring.kafka.listener.auto-startup=false", "app.outbox.enabled=false",
        "app.couchdb.username=test-user", "app.couchdb.password=test-password"})
class ExceptionCreatedSerializationTests {
    @Autowired ObjectMapper mapper;

    @Test void proposedExceptionWireShapeSerializesOnlyContractFieldsAndDiagnosticInDetails() throws Exception {
        var event = new ExceptionCreatedMessage(
                new ExceptionCreatedMessage.MessageHeader("MSG-1", "CORR-1", "capstone-fpml-json-1.0",
                        Instant.parse("2026-11-14T10:00:00Z")),
                new ExceptionCreatedMessage.ExceptionDetails("EXC-T1-1-BUSINESS_RULE_FAILURE", "T1", 1,
                        "BUSINESS_RULE_FAILURE", "RULE-1", "Internal category=INVALID_TRADE_DATA; Invalid data",
                        "STP_VALIDATION", Instant.parse("2026-11-14T10:00:01Z")));
        var json = mapper.readTree(mapper.writeValueAsString(event));
        assertThat(json.path("exception").path("category").asString()).isEqualTo("BUSINESS_RULE_FAILURE");
        assertThat(json.path("exception").path("details").asString()).contains("INVALID_TRADE_DATA", "Invalid data");
        assertThat(json.path("exception").has("internalCategory")).isFalse();
        assertThat(json.path("messageHeader").path("messageId").asString()).isEqualTo("MSG-1");
    }
}
