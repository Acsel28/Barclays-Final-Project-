package com.capstone.events;

import com.capstone.events.model.ExceptionClassifiedMessage;
import com.capstone.events.model.ManualReviewRequiredMessage;
import com.capstone.events.model.WorkItemLinkedMessage;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/** Serialization coverage for still-proposed M4/M5 payloads. */
class ExceptionPipelineContractSerializationTest {
    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private static final HeaderData HEADER = new HeaderData("MSG-1", "CORR-1", "capstone-fpml-json-1.0",
            Instant.parse("2026-01-15T10:30:00Z"));

    @Test void classifiedSchemaUsesDocumentedJsonNamesAndKeepsInternalCategory() throws Exception {
        var message = new ExceptionClassifiedMessage(new ExceptionClassifiedMessage.MessageHeader(
                HEADER.messageId(), HEADER.correlationId(), HEADER.schemaVersion(), HEADER.createdTimestamp()),
                new ExceptionClassifiedMessage.Classification("EXC-1", "TRD-1", 1, "COMPLIANCE_REVIEW", "RULE-1",
                        "original reason", "original details", "OPERATIONS_REVIEW", "review the flag", "HIGH"));
        JsonNode json = mapper.readTree(mapper.writeValueAsString(message));
        assertThat(json.path("classification").path("exceptionId").asText()).isEqualTo("EXC-1");
        assertThat(json.path("classification").path("category").asText()).isEqualTo("COMPLIANCE_REVIEW");
        assertThat(json.path("classification").path("tradeVersion").asInt()).isEqualTo(1);
        assertThat(json.path("messageHeader").has("createdTimestamp")).isTrue();
    }

    @Test void workItemSchemaUsesDeterministicIdAndLinkedStatus() throws Exception {
        var message = new WorkItemLinkedMessage(new WorkItemLinkedMessage.MessageHeader(HEADER.messageId(),
                HEADER.correlationId(), HEADER.schemaVersion(), HEADER.createdTimestamp()),
                new WorkItemLinkedMessage.WorkItem("WI-EXC-1", "EXC-1", "TRD-1", 1,
                        "DATA_REMEDIATION", "MEDIUM", "OPEN"));
        JsonNode json = mapper.readTree(mapper.writeValueAsString(message));
        assertThat(json.path("workItem").path("workItemId").asText()).isEqualTo("WI-EXC-1");
        assertThat(json.path("workItem").path("status").asText()).isEqualTo("OPEN");
    }

    @Test void manualReviewSchemaPreservesExceptionAndWorkItemRelationships() throws Exception {
        var message = new ManualReviewRequiredMessage(new ManualReviewRequiredMessage.MessageHeader(HEADER.messageId(),
                HEADER.correlationId(), HEADER.schemaVersion(), HEADER.createdTimestamp()),
                new ManualReviewRequiredMessage.ManualReview("MR-EXC-1", "EXC-1", "TRD-1", 1,
                        "COMPLIANCE_REVIEW", "review flag", "WI-EXC-1"));
        JsonNode json = mapper.readTree(mapper.writeValueAsString(message));
        assertThat(json.path("manualReview").path("manualReviewId").asText()).isEqualTo("MR-EXC-1");
        assertThat(json.path("manualReview").path("workItemId").asText()).isEqualTo("WI-EXC-1");
    }

    private record HeaderData(String messageId, String correlationId, String schemaVersion, Instant createdTimestamp) {}
}
