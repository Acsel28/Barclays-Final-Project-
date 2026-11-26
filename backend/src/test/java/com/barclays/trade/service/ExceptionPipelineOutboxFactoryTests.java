package com.barclays.trade.service;

import com.barclays.trade.enums.ExceptionCategory;
import com.barclays.trade.enums.Priority;
import com.barclays.trade.model.TradeException;
import com.barclays.trade.model.WorkItem;
import com.capstone.events.EventHeaders;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import com.capstone.events.model.ExceptionClassifiedMessage;
import com.capstone.events.model.ExceptionCreatedMessage;
import com.capstone.events.model.ManualReviewRequiredMessage;
import com.capstone.events.model.WorkItemLinkedMessage;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class ExceptionPipelineOutboxFactoryTests {
    @Test void classificationOutputCarriesInternalCategoryAndFrozenHeaders() throws Exception {
        ObjectMapper mapper = mock(ObjectMapper.class);
        when(mapper.writeValueAsString(any())).thenReturn("classified-json");
        var input = created();
        TradeException exception = exception();

        var intent = new ExceptionPipelineOutboxFactory(mapper).classified(input, "NEW_TRADE", exception);

        var captor = org.mockito.ArgumentCaptor.forClass(Object.class);
        verify(mapper).writeValueAsString(captor.capture());
        var body = (ExceptionClassifiedMessage) captor.getValue();
        assertThat(body.classification().category()).isEqualTo("COMPLIANCE_REVIEW");
        assertThat(body.classification().reasonCode()).isEqualTo("RULE-1");
        assertThat(body.classification().details()).isEqualTo("Original classified source detail");
        assertThat(intent.getTopic()).isEqualTo(Topics.EXCEPTION_CLASSIFIED);
        assertThat(intent.getKey()).isEqualTo("TRD-1");
        assertThat(intent.getHeaders()).containsEntry(EventHeaders.STAGE, Stages.CLASSIFICATION)
                .containsEntry(EventHeaders.MESSAGE_ID, "MSG-1");
    }

    @Test void workItemAndManualEventsHaveDeterministicRelationshipsAndIds() throws Exception {
        ObjectMapper mapper = mock(ObjectMapper.class);
        when(mapper.writeValueAsString(any())).thenReturn("linked-json", "manual-json");
        var input = classified();
        TradeException exception = exception();
        WorkItem item = new WorkItem(); item.setWorkItemId("WI-" + exception.getExceptionId());
        item.setExceptionId(exception.getExceptionId()); item.setTradeId("TRD-1"); item.setOwnerQueue("OPERATIONS_REVIEW");
        item.setPriority(Priority.HIGH); item.setStatus("OPEN");
        var factory = new ExceptionPipelineOutboxFactory(mapper);

        var linked = factory.linked(input, "NEW_TRADE", item, 1);
        var manual = factory.manualReview(input, "NEW_TRADE", exception, item.getWorkItemId());

        var captor = org.mockito.ArgumentCaptor.forClass(Object.class);
        verify(mapper, times(2)).writeValueAsString(captor.capture());
        var linkedBody = (WorkItemLinkedMessage) captor.getAllValues().get(0);
        var reviewBody = (ManualReviewRequiredMessage) captor.getAllValues().get(1);
        assertThat(linkedBody.workItem().workItemId()).isEqualTo("WI-" + exception.getExceptionId());
        assertThat(linked.getTopic()).isEqualTo(Topics.WORKITEM_LINKED);
        assertThat(manual.getEventId()).isEqualTo("MR-" + exception.getExceptionId());
        assertThat(reviewBody.manualReview().workItemId()).isEqualTo(item.getWorkItemId());
        assertThat(manual.getTopic()).isEqualTo(Topics.MANUAL_REVIEW_REQUIRED);
    }

    private static TradeException exception() {
        TradeException e = new TradeException(); e.setExceptionId("EXC-TRD-1-1-BUSINESS_RULE_FAILURE");
        e.setTradeId("TRD-1"); e.setTradeVersion(1); e.setCategory(ExceptionCategory.COMPLIANCE_REVIEW);
        e.setDescription("Compliance review flag requires assessment");
        e.setEvidence(List.of("Compliance review flag requires assessment"));
        e.setSourceReasonCode("RULE-1"); e.setSourceDetails("Original classified source detail");
        e.setOwnerQueue("OPERATIONS_REVIEW");
        e.setRecommendedAction("review"); e.setPriority(Priority.HIGH); return e;
    }

    private static ExceptionCreatedMessage created() {
        Instant instant = Instant.parse("2026-01-15T10:30:00Z");
        return new ExceptionCreatedMessage(new ExceptionCreatedMessage.MessageHeader("MSG-1", "CORR-1",
                "capstone-fpml-json-1.0", instant), new ExceptionCreatedMessage.ExceptionDetails(
                "EXC-TRD-1-1-BUSINESS_RULE_FAILURE", "TRD-1", 1, "BUSINESS_RULE_FAILURE", "RULE",
                "RULE: Compliance review flag requires assessment", "STP_VALIDATION", instant));
    }

    private static ExceptionClassifiedMessage classified() {
        Instant instant = Instant.parse("2026-01-15T10:30:00Z");
        return new ExceptionClassifiedMessage(new ExceptionClassifiedMessage.MessageHeader("MSG-1", "CORR-1",
                "capstone-fpml-json-1.0", instant), new ExceptionClassifiedMessage.Classification(
                "EXC-TRD-1-1-BUSINESS_RULE_FAILURE", "TRD-1", 1, "COMPLIANCE_REVIEW", "RULE-1",
                "Compliance review flag requires assessment", "Original classified source detail",
                "OPERATIONS_REVIEW", "review", "HIGH"));
    }
}
