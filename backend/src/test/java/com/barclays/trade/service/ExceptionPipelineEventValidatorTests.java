package com.barclays.trade.service;

import com.capstone.events.EventHeaders;
import com.capstone.events.Stages;
import com.capstone.events.model.ExceptionCreatedMessage;
import com.capstone.events.model.ExceptionClassifiedMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

class ExceptionPipelineEventValidatorTests {
    private static final Instant CREATED = Instant.parse("2026-01-15T10:30:00Z");

    @Test void validatesCreatedEventMetadataHeadersSchemaAndKafkaKey() throws Exception {
        ObjectMapper mapper = mock(ObjectMapper.class);
        var event = new ExceptionCreatedMessage(new ExceptionCreatedMessage.MessageHeader("MSG-1", "CORR-1",
                "capstone-fpml-json-1.0", CREATED), new ExceptionCreatedMessage.ExceptionDetails(
                "EXC-TRD-1-1-BUSINESS_RULE_FAILURE", "TRD-1", 1, "BUSINESS_RULE_FAILURE", "RULE", "reason details", "STP_VALIDATION", CREATED));
        when(mapper.readValue("json", ExceptionCreatedMessage.class)).thenReturn(event);
        var record = new ConsumerRecord<String, String>("exception.created", 0, 0L, "TRD-1", "json");
        header(record, EventHeaders.MESSAGE_ID, "MSG-1");
        header(record, EventHeaders.CORRELATION_ID, "CORR-1");
        header(record, EventHeaders.EVENT_TYPE, "NEW_TRADE");
        header(record, EventHeaders.SCHEMA_VERSION, "capstone-fpml-json-1.0");
        header(record, EventHeaders.STAGE, Stages.EXCEPTION_CREATION);
        header(record, EventHeaders.CREATED_TS, CREATED.toString());

        assertThat(new ExceptionPipelineEventValidator(mapper).parseCreated(record)).isEqualTo(event);
    }

    @Test void rejectsKafkaKeyMismatchAndMissingRequiredHeaderPermanently() throws Exception {
        ObjectMapper mapper = mock(ObjectMapper.class);
        var event = new ExceptionCreatedMessage(new ExceptionCreatedMessage.MessageHeader("MSG-1", "CORR-1",
                "capstone-fpml-json-1.0", CREATED), new ExceptionCreatedMessage.ExceptionDetails(
                "EXC-TRD-1-1-BUSINESS_RULE_FAILURE", "TRD-1", 1, "BUSINESS_RULE_FAILURE", "RULE", "reason details", "STP_VALIDATION", CREATED));
        when(mapper.readValue("json", ExceptionCreatedMessage.class)).thenReturn(event);
        var record = new ConsumerRecord<String, String>("exception.created", 0, 0L, "OTHER-TRADE", "json");
        fillHeaders(record);
        ConsumerRecord<String, String> wrongKey = record;
        assertThatThrownBy(() -> new ExceptionPipelineEventValidator(mapper).parseCreated(wrongKey))
                .isInstanceOf(PermanentIngestionException.class);

        record = new ConsumerRecord<>("exception.created", 0, 0L, "TRD-1", "json");
        fillHeaders(record);
        record.headers().remove(EventHeaders.CORRELATION_ID);
        ConsumerRecord<String, String> missingHeader = record;
        assertThatThrownBy(() -> new ExceptionPipelineEventValidator(mapper).parseCreated(missingHeader))
                .isInstanceOf(PermanentIngestionException.class);
    }

    @Test void malformedJsonIsPermanentAndAttributedToClassificationStage() throws Exception {
        ObjectMapper mapper = mock(ObjectMapper.class);
        when(mapper.readValue("{bad", ExceptionCreatedMessage.class)).thenThrow(new IllegalArgumentException("invalid json"));
        var record = new ConsumerRecord<String, String>("exception.created", 0, 0L, "TRD-1", "{bad");

        assertThatThrownBy(() -> new ExceptionPipelineEventValidator(mapper).parseCreated(record))
                .isInstanceOf(PermanentIngestionException.class)
                .satisfies(failure -> assertThat(((PermanentIngestionException) failure).failedStage())
                        .isEqualTo(Stages.CLASSIFICATION));
    }

    @Test void validatesClassifiedEventAgainstClassificationStageHeaderAndTradeKey() throws Exception {
        ObjectMapper mapper = mock(ObjectMapper.class);
        var event = new ExceptionClassifiedMessage(new ExceptionClassifiedMessage.MessageHeader("MSG-1", "CORR-1",
                "capstone-fpml-json-1.0", CREATED), new ExceptionClassifiedMessage.Classification(
                "EXC-TRD-1-1-BUSINESS_RULE_FAILURE", "TRD-1", 1, "COMPLIANCE_REVIEW", "RULE", "reason", "details",
                "OPERATIONS_REVIEW", "review", "HIGH"));
        when(mapper.readValue("classified", ExceptionClassifiedMessage.class)).thenReturn(event);
        var record = new ConsumerRecord<String, String>("exception.classified", 0, 0L, "TRD-1", "classified");
        header(record, EventHeaders.MESSAGE_ID, "MSG-1"); header(record, EventHeaders.CORRELATION_ID, "CORR-1");
        header(record, EventHeaders.EVENT_TYPE, "NEW_TRADE"); header(record, EventHeaders.SCHEMA_VERSION, "capstone-fpml-json-1.0");
        header(record, EventHeaders.STAGE, Stages.CLASSIFICATION); header(record, EventHeaders.CREATED_TS, CREATED.toString());

        assertThat(new ExceptionPipelineEventValidator(mapper).parseClassified(record)).isEqualTo(event);
    }

    @Test void rejectsClassifiedEventWithoutOriginalReasonCode() throws Exception {
        ObjectMapper mapper = mock(ObjectMapper.class);
        var event = new ExceptionClassifiedMessage(new ExceptionClassifiedMessage.MessageHeader("MSG-1", "CORR-1",
                "capstone-fpml-json-1.0", CREATED), new ExceptionClassifiedMessage.Classification(
                "EXC-TRD-1-1-BUSINESS_RULE_FAILURE", "TRD-1", 1, "COMPLIANCE_REVIEW", "", "reason", "details",
                "OPERATIONS_REVIEW", "review", "HIGH"));
        when(mapper.readValue("classified", ExceptionClassifiedMessage.class)).thenReturn(event);
        var record = new ConsumerRecord<String, String>("exception.classified", 0, 0L, "TRD-1", "classified");
        header(record, EventHeaders.MESSAGE_ID, "MSG-1"); header(record, EventHeaders.CORRELATION_ID, "CORR-1");
        header(record, EventHeaders.EVENT_TYPE, "NEW_TRADE"); header(record, EventHeaders.SCHEMA_VERSION, "capstone-fpml-json-1.0");
        header(record, EventHeaders.STAGE, Stages.CLASSIFICATION); header(record, EventHeaders.CREATED_TS, CREATED.toString());

        assertThatThrownBy(() -> new ExceptionPipelineEventValidator(mapper).parseClassified(record))
                .isInstanceOf(PermanentIngestionException.class);
    }

    private static void fillHeaders(ConsumerRecord<String, String> record) {
        header(record, EventHeaders.MESSAGE_ID, "MSG-1"); header(record, EventHeaders.CORRELATION_ID, "CORR-1");
        header(record, EventHeaders.EVENT_TYPE, "NEW_TRADE"); header(record, EventHeaders.SCHEMA_VERSION, "capstone-fpml-json-1.0");
        header(record, EventHeaders.STAGE, Stages.EXCEPTION_CREATION); header(record, EventHeaders.CREATED_TS, CREATED.toString());
    }
    private static void header(ConsumerRecord<String, String> record, String name, String value) {
        record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
    }
}
