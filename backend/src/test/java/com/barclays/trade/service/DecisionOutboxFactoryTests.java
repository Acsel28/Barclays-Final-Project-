package com.barclays.trade.service;

import com.barclays.trade.enums.ExceptionCategory;
import com.barclays.trade.model.Confirmation;
import com.barclays.trade.model.TradeException;
import com.capstone.events.EventType;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import com.capstone.events.model.MessageHeader;
import com.capstone.events.model.TradeMessage;
import com.capstone.events.model.TradeStpValidatedMessage;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class DecisionOutboxFactoryTests {
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(ExceptionCategory.class)
    void everyInternalCategoryHasAContractSupportedWireRepresentation(ExceptionCategory internal) throws Exception {
        ObjectMapper mapper = mock(ObjectMapper.class);
        when(mapper.writeValueAsString(any())).thenReturn("wire");
        TradeException exception = new TradeException();
        exception.setExceptionId("EXC-TRD-1-1-" + ExceptionCategoryWireMapper.map(internal).wireCategory());
        exception.setTradeId("TRD-1");
        exception.setTradeVersion(1);
        exception.setCategory(internal);
        exception.setCreatedAt(Instant.parse("2026-11-14T10:00:01Z"));

        new ExceptionCreatedOutboxFactory(mapper).create(input(TradeStpValidatedMessage.Status.FAIL), exception);

        org.mockito.ArgumentCaptor<Object> captured = org.mockito.ArgumentCaptor.forClass(Object.class);
        verify(mapper).writeValueAsString(captured.capture());
        var body = (com.capstone.events.model.ExceptionCreatedMessage) captured.getValue();
        var mapping = ExceptionCategoryWireMapper.map(internal);
        assertThat(body.exception().category()).isEqualTo(mapping.wireCategory());
        if (mapping.diagnosticCategory() == null) {
            assertThat(body.exception().details()).doesNotContain("Internal category=");
        } else {
            assertThat(body.exception().details()).startsWith("Internal category=" + internal.name() + "; ");
        }
        assertThat(body.exception().reasonCode()).isEqualTo("RULE");
        assertThat(body.exception().details()).contains("Rule failed");
    }

    @Test void confirmationEventUsesDeterministicIdCorrectTopicKeyAndPhase0Body() throws Exception {
        ObjectMapper mapper = mock(ObjectMapper.class);
        when(mapper.writeValueAsString(any())).thenReturn("confirmation-json");
        var factory = new ConfirmationGeneratedOutboxFactory(mapper);
        var event = input(TradeStpValidatedMessage.Status.PASS);
        var confirmation = new Confirmation();
        confirmation.setConfirmationId("CNF-TRD-1-1"); confirmation.setTradeId("TRD-1");
        confirmation.setTemplateId("TPL-1");

        var intent = factory.create(event, confirmation);

        assertThat(intent.getEventId()).isEqualTo("MSG-1::CONFIRMATION::confirmation.generated");
        assertThat(intent.getTopic()).isEqualTo(Topics.CONFIRMATION_GENERATED);
        assertThat(intent.getKey()).isEqualTo("TRD-1");
        assertThat(intent.getPayload()).isEqualTo("confirmation-json");
        assertThat(intent.getHeaders()).containsEntry("stage", Stages.CONFIRMATION);
        verify(mapper).writeValueAsString(any(com.capstone.events.model.ConfirmationGeneratedMessage.class));
    }

    @Test void exceptionEventMapsReferenceCategoryOnlyAtWireBoundaryAndPreservesAllIssues() throws Exception {
        ObjectMapper mapper = mock(ObjectMapper.class);
        when(mapper.writeValueAsString(any())).thenReturn("exception-json");
        var factory = new ExceptionCreatedOutboxFactory(mapper);
        var event = new TradeStpValidatedMessage(input(TradeStpValidatedMessage.Status.FAIL).messageHeader(),
                input(TradeStpValidatedMessage.Status.FAIL).trade(),
                new TradeStpValidatedMessage.StpResult(TradeStpValidatedMessage.Status.FAIL, List.of(
                        new TradeStpValidatedMessage.Reason("REF", "Counterparty missing"),
                        new TradeStpValidatedMessage.Reason("TEMPLATE", "Template missing"))));
        var exception = new TradeException();
        exception.setExceptionId("EXC-TRD-1-1-MISSING_REFERENCE_DATA"); exception.setTradeId("TRD-1");
        exception.setTradeVersion(1); exception.setCategory(ExceptionCategory.MISSING_STATIC_REFERENCE_DATA);
        exception.setCreatedAt(Instant.parse("2026-11-14T10:00:01Z"));

        var intent = factory.create(event, exception);

        assertThat(intent.getEventId()).isEqualTo("MSG-1::EXCEPTION_CREATION::exception.created");
        assertThat(intent.getTopic()).isEqualTo(Topics.EXCEPTION_CREATED);
        assertThat(intent.getKey()).isEqualTo("TRD-1");
        assertThat(intent.getHeaders()).containsEntry("stage", Stages.EXCEPTION_CREATION);
        org.mockito.ArgumentCaptor<Object> captured = org.mockito.ArgumentCaptor.forClass(Object.class);
        verify(mapper).writeValueAsString(captured.capture());
        var body = (com.capstone.events.model.ExceptionCreatedMessage) captured.getValue();
        assertThat(body.exception().category()).isEqualTo("MISSING_REFERENCE_DATA");
        assertThat(body.exception().reasonCode()).isEqualTo("REF");
        assertThat(body.exception().details()).contains("Counterparty missing", "Template missing");
        assertThat(body.exception().sourceStage()).isEqualTo(Stages.STP_VALIDATION);
    }

    private static TradeStpValidatedMessage input(TradeStpValidatedMessage.Status status) {
        return new TradeStpValidatedMessage(new MessageHeader("MSG-1", "CORR-1", EventType.NEW_TRADE,
                "capstone-fpml-json-1.0", Instant.parse("2026-11-14T10:00:00Z")),
                new TradeMessage.Trade("TRD-1", 1, null, "FX_OPTION", null, null, null, List.of(),
                        new TradeMessage.Economics(null, "USD", null, null, null, null, null, null), null),
                new TradeStpValidatedMessage.StpResult(status, status == TradeStpValidatedMessage.Status.PASS ? List.of()
                        : List.of(new TradeStpValidatedMessage.Reason("RULE", "Rule failed"))));
    }
}
