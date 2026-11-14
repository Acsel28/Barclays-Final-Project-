package com.barclays.trade.service;

import com.barclays.trade.enums.ExceptionCategory;
import com.barclays.trade.enums.Priority;
import com.barclays.trade.model.Trade;
import com.barclays.trade.model.TradeException;
import com.barclays.trade.model.WorkItem;
import com.barclays.trade.repository.ExceptionRepository;
import com.barclays.trade.repository.TradeRepository;
import com.capstone.events.Topics;
import com.capstone.events.model.ExceptionClassifiedMessage;
import com.capstone.events.model.ExceptionCreatedMessage;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class ExceptionPipelineStageServiceTests {
    private static final Instant CREATED = Instant.parse("2026-01-15T10:30:00Z");

    @Test void classificationPersistsBusinessOutcomeAndClassifiedIntentOnTradeOutbox() throws Exception {
        var exceptions = mock(ExceptionService.class);
        var exceptionRepository = mock(ExceptionRepository.class);
        var workItems = mock(WorkItemService.class);
        var trades = mock(TradeRepository.class);
        var mapper = mock(ObjectMapper.class);
        when(mapper.writeValueAsString(any())).thenReturn("classified-json");
        TradeException exception = exception(ExceptionCategory.COMPLIANCE_REVIEW);
        when(exceptionRepository.findOptionalById(exception.getExceptionId())).thenReturn(exception);
        when(exceptions.classifyForKafka(eq(exception.getExceptionId()), eq("TRD-1"), eq(1), eq("RULE"),
                eq("RULE: Compliance review flag requires assessment"), eq("hash"), eq(3L), any()))
                .thenReturn(exception);
        when(trades.findById("TRD-1")).thenReturn(trade());
        when(trades.save(any())).thenAnswer(call -> call.getArgument(0));
        var service = new ExceptionPipelineStageService(exceptions, exceptionRepository, workItems, trades,
                new ExceptionPipelineOutboxFactory(mapper));

        service.classify(created(), "NEW_TRADE", "original-payload", "hash", 3, () -> true);

        verify(exceptions).classifyForKafka(eq(exception.getExceptionId()), eq("TRD-1"), eq(1), eq("RULE"),
                eq("RULE: Compliance review flag requires assessment"), eq("hash"), eq(3L), any());
        verifyNoInteractions(workItems);
        org.mockito.ArgumentCaptor<Trade> saved = org.mockito.ArgumentCaptor.forClass(Trade.class);
        verify(trades).save(saved.capture());
        assertThat(saved.getValue().getOutbox()).singleElement().satisfies(intent -> {
            assertThat(intent.getTopic()).isEqualTo(Topics.EXCEPTION_CLASSIFIED);
            assertThat(intent.getKey()).isEqualTo("TRD-1");
            assertThat(intent.getPayload()).isEqualTo("classified-json");
            assertThat(intent.getStatus()).isEqualTo(Trade.OutboxIntent.Status.PENDING);
        });
    }

    @Test void complianceReviewCreatesLinkedAndManualReviewIntentsButNoAdditionalWorkItem() throws Exception {
        var exceptions = mock(ExceptionService.class);
        var exceptionRepository = mock(ExceptionRepository.class);
        var workItems = mock(WorkItemService.class);
        var trades = mock(TradeRepository.class);
        var mapper = mock(ObjectMapper.class);
        when(mapper.writeValueAsString(any())).thenReturn("linked-json", "manual-json");
        TradeException exception = exception(ExceptionCategory.COMPLIANCE_REVIEW);
        when(exceptionRepository.findOptionalById(exception.getExceptionId())).thenReturn(exception);
        when(exceptionRepository.save(any())).thenAnswer(call -> call.getArgument(0));
        WorkItem item = new WorkItem();
        item.setId("WI-" + exception.getExceptionId());
        item.setWorkItemId(item.getId());
        item.setExceptionId(exception.getExceptionId());
        item.setTradeId("TRD-1");
        item.setOwnerQueue("OPERATIONS_REVIEW");
        item.setPriority(Priority.HIGH);
        when(workItems.createForKafka(any(), eq("link-hash"), eq(4L), any())).thenReturn(item);
        when(trades.findById("TRD-1")).thenReturn(trade());
        when(trades.save(any())).thenAnswer(call -> call.getArgument(0));
        var service = new ExceptionPipelineStageService(exceptions, exceptionRepository, workItems, trades,
                new ExceptionPipelineOutboxFactory(mapper));

        service.linkWorkItem(classified(), "NEW_TRADE", "link-hash", 4, () -> true);

        verify(workItems, times(1)).createForKafka(any(), eq("link-hash"), eq(4L), any());
        verify(exceptionRepository).save(exception);
        org.mockito.ArgumentCaptor<Trade> saved = org.mockito.ArgumentCaptor.forClass(Trade.class);
        verify(trades).save(saved.capture());
        assertThat(saved.getValue().getOutbox()).extracting(Trade.OutboxIntent::getTopic)
                .containsExactly(Topics.WORKITEM_LINKED, Topics.MANUAL_REVIEW_REQUIRED);
        assertThat(saved.getValue().getOutbox().get(1).getEventId()).isEqualTo("MR-" + exception.getExceptionId());
        assertThat(exception.getWorkItemId()).isEqualTo(item.getWorkItemId());
    }

    @Test void nonComplianceExceptionDoesNotEmitManualReviewSideEvent() throws Exception {
        var exceptions = mock(ExceptionService.class);
        var exceptionRepository = mock(ExceptionRepository.class);
        var workItems = mock(WorkItemService.class);
        var trades = mock(TradeRepository.class);
        var mapper = mock(ObjectMapper.class);
        when(mapper.writeValueAsString(any())).thenReturn("linked-json");
        TradeException exception = exception(ExceptionCategory.MISSING_ECONOMIC_DATA);
        when(exceptionRepository.findOptionalById(exception.getExceptionId())).thenReturn(exception);
        when(exceptionRepository.save(any())).thenAnswer(call -> call.getArgument(0));
        WorkItem item = new WorkItem();
        item.setId("WI-" + exception.getExceptionId()); item.setWorkItemId(item.getId());
        item.setExceptionId(exception.getExceptionId()); item.setTradeId("TRD-1");
        item.setOwnerQueue(exception.getOwnerQueue()); item.setPriority(exception.getPriority());
        when(workItems.createForKafka(any(), anyString(), anyLong(), any())).thenReturn(item);
        when(trades.findById("TRD-1")).thenReturn(trade());
        when(trades.save(any())).thenAnswer(call -> call.getArgument(0));

        new ExceptionPipelineStageService(exceptions, exceptionRepository, workItems, trades,
                new ExceptionPipelineOutboxFactory(mapper)).linkWorkItem(classified(ExceptionCategory.MISSING_ECONOMIC_DATA),
                "NEW_TRADE", "hash", 1, () -> true);

        org.mockito.ArgumentCaptor<Trade> saved = org.mockito.ArgumentCaptor.forClass(Trade.class);
        verify(trades).save(saved.capture());
        assertThat(saved.getValue().getOutbox()).extracting(Trade.OutboxIntent::getTopic)
                .containsExactly(Topics.WORKITEM_LINKED);
    }

    @Test void outboxTradeRevisionConflictRereadsAndPersistsAgainstLatestRevision() throws Exception {
        var exceptions = mock(ExceptionService.class);
        var exceptionRepository = mock(ExceptionRepository.class);
        var workItems = mock(WorkItemService.class);
        var trades = mock(TradeRepository.class);
        var mapper = mock(ObjectMapper.class);
        when(mapper.writeValueAsString(any())).thenReturn("classified-json");
        TradeException exception = exception(ExceptionCategory.COMPLIANCE_REVIEW);
        when(exceptionRepository.findOptionalById(exception.getExceptionId())).thenReturn(exception);
        when(exceptions.classifyForKafka(anyString(), anyString(), anyInt(), anyString(), anyString(), anyString(), anyLong(), any()))
                .thenReturn(exception);
        Trade oldRevision = trade(); oldRevision.setRev("1-old");
        Trade currentRevision = trade(); currentRevision.setRev("2-current");
        when(trades.findById("TRD-1")).thenReturn(oldRevision, currentRevision);
        when(trades.save(any())).thenThrow(new org.springframework.web.client.HttpClientErrorException(
                org.springframework.http.HttpStatus.CONFLICT)).thenAnswer(call -> call.getArgument(0));

        new ExceptionPipelineStageService(exceptions, exceptionRepository, workItems, trades,
                new ExceptionPipelineOutboxFactory(mapper)).classify(created(), "NEW_TRADE", "payload", "hash", 3, () -> true);

        org.mockito.ArgumentCaptor<Trade> saves = org.mockito.ArgumentCaptor.forClass(Trade.class);
        verify(trades, times(2)).save(saves.capture());
        assertThat(saves.getAllValues()).extracting(Trade::getRev).containsExactly("1-old", "2-current");
        assertThat(saves.getAllValues().getLast().getOutbox()).hasSize(1);
    }

    private static Trade trade() {
        Trade trade = new Trade(); trade.setId("TRD-1"); trade.setTradeId("TRD-1");
        trade.setExceptionId("EXC-TRD-1-1-BUSINESS_RULE_FAILURE"); return trade;
    }
    private static TradeException exception(ExceptionCategory category) {
        TradeException e = new TradeException(); e.setId("EXC-TRD-1-1-BUSINESS_RULE_FAILURE");
        e.setExceptionId(e.getId()); e.setTradeId("TRD-1"); e.setTradeVersion(1); e.setCategory(category);
        e.setEvidence(List.of("Compliance review flag requires assessment"));
        e.setDescription("Compliance review flag requires assessment"); e.setOwnerQueue("OPERATIONS_REVIEW");
        e.setSourceReasonCode("RULE"); e.setSourceDetails("RULE: Compliance review flag requires assessment");
        e.setRecommendedAction("review"); e.setPriority(Priority.HIGH); return e;
    }
    private static ExceptionCreatedMessage created() {
        return new ExceptionCreatedMessage(new ExceptionCreatedMessage.MessageHeader("MSG-1", "CORR-1",
                "capstone-fpml-json-1.0", CREATED), new ExceptionCreatedMessage.ExceptionDetails(
                "EXC-TRD-1-1-BUSINESS_RULE_FAILURE", "TRD-1", 1, "BUSINESS_RULE_FAILURE", "RULE",
                "RULE: Compliance review flag requires assessment", "STP_VALIDATION", CREATED));
    }
    private static ExceptionClassifiedMessage classified() { return classified(ExceptionCategory.COMPLIANCE_REVIEW); }
    private static ExceptionClassifiedMessage classified(ExceptionCategory category) {
        TradeException e = exception(category);
        return new ExceptionClassifiedMessage(new ExceptionClassifiedMessage.MessageHeader("MSG-1", "CORR-1",
                "capstone-fpml-json-1.0", CREATED), new ExceptionClassifiedMessage.Classification(
                e.getExceptionId(), e.getTradeId(), 1, category.name(), "RULE", e.getDescription(), e.getDescription(),
                e.getOwnerQueue(), e.getRecommendedAction(), e.getPriority().name()));
    }
}
