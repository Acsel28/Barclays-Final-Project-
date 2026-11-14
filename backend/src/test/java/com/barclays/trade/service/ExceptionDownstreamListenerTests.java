package com.barclays.trade.service;

import com.capstone.events.Stages;
import com.capstone.events.model.ExceptionClassifiedMessage;
import com.capstone.events.model.ExceptionCreatedMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;

import java.time.Instant;

import static com.barclays.trade.service.IdempotencyService.*;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import org.mockito.InOrder;

class ExceptionDownstreamListenerTests {
    private static final Instant CREATED = Instant.parse("2026-01-15T10:30:00Z");

    @Test void classificationClaimsCorrectStageCompletesAfterPersistenceAndThenAcknowledges() {
        var validator = mock(ExceptionPipelineEventValidator.class);
        var processing = mock(ExceptionPipelineStageService.class);
        var idempotency = mock(IdempotencyService.class);
        var heartbeat = mock(IdempotencyLeaseHeartbeat.class);
        var guard = mock(IdempotencyLeaseHeartbeat.Guard.class);
        when(guard.isCurrent()).thenReturn(true);
        when(heartbeat.start(any())).thenReturn(guard);
        var claim = new Claim("idem::CLASSIFICATION::MSG-1", "MSG-1", Stages.CLASSIFICATION, "owner", 2, "hash");
        when(idempotency.claim(eq("MSG-1"), eq(Stages.CLASSIFICATION), anyString(), anyString()))
                .thenReturn(new ClaimResult(Outcome.ACQUIRED, claim, CREATED.plusSeconds(60), null));
        when(idempotency.complete(claim)).thenReturn(new TransitionResult(TransitionOutcome.COMPLETED, null));
        var record = new ConsumerRecord<String, String>("exception.created", 0, 1L, "TRD-1", "source-json");
        record.headers().add("eventType", "NEW_TRADE".getBytes());
        when(validator.parseCreated(record)).thenReturn(created());
        var ack = mock(Acknowledgment.class);

        new ExceptionClassificationListener(validator, processing, idempotency, heartbeat)
                .onExceptionCreated(record, ack);

        InOrder order = inOrder(idempotency, processing, ack);
        order.verify(idempotency).claim(eq("MSG-1"), eq(Stages.CLASSIFICATION), eq(TradeRawIngestionListener.sha256("source-json")), anyString());
        order.verify(processing).classify(any(), eq("NEW_TRADE"), eq("source-json"), anyString(), eq(2L), any());
        order.verify(idempotency).complete(claim);
        order.verify(ack).acknowledge();
    }

    @Test void activeClassificationLeaseIsNotAcknowledgedOrRunConcurrently() {
        var validator = mock(ExceptionPipelineEventValidator.class);
        var processing = mock(ExceptionPipelineStageService.class);
        var idempotency = mock(IdempotencyService.class);
        var heartbeat = mock(IdempotencyLeaseHeartbeat.class);
        var record = new ConsumerRecord<String, String>("exception.created", 0, 1L, "TRD-1", "source-json");
        when(validator.parseCreated(record)).thenReturn(created());
        when(idempotency.claim(anyString(), anyString(), anyString(), anyString()))
                .thenReturn(new ClaimResult(Outcome.IN_PROGRESS, null, CREATED.plusSeconds(60), null));
        var ack = mock(Acknowledgment.class);

        assertThatThrownBy(() -> new ExceptionClassificationListener(validator, processing, idempotency, heartbeat)
                .onExceptionCreated(record, ack)).isInstanceOf(TransientIngestionException.class);

        verifyNoInteractions(processing, heartbeat, ack);
        verify(idempotency, never()).complete(any());
    }

    @Test void workItemListenerClaimsItsOwnStageAndAcknowledgesOnlyAfterCompletion() {
        var validator = mock(ExceptionPipelineEventValidator.class);
        var processing = mock(ExceptionPipelineStageService.class);
        var idempotency = mock(IdempotencyService.class);
        var heartbeat = mock(IdempotencyLeaseHeartbeat.class);
        var guard = mock(IdempotencyLeaseHeartbeat.Guard.class);
        when(guard.isCurrent()).thenReturn(true);
        when(heartbeat.start(any())).thenReturn(guard);
        var claim = new Claim("idem::WORKITEM_LINKING::MSG-1", "MSG-1", Stages.WORKITEM_LINKING, "owner", 1, "hash");
        when(idempotency.claim(eq("MSG-1"), eq(Stages.WORKITEM_LINKING), anyString(), anyString()))
                .thenReturn(new ClaimResult(Outcome.ACQUIRED, claim, CREATED.plusSeconds(60), null));
        when(idempotency.complete(claim)).thenReturn(new TransitionResult(TransitionOutcome.COMPLETED, null));
        var record = new ConsumerRecord<String, String>("exception.classified", 0, 1L, "TRD-1", "classified-json");
        record.headers().add("eventType", "NEW_TRADE".getBytes());
        when(validator.parseClassified(record)).thenReturn(classified());
        var ack = mock(Acknowledgment.class);

        new WorkItemLinkingListener(validator, processing, idempotency, heartbeat).onExceptionClassified(record, ack);

        InOrder order = inOrder(idempotency, processing, ack);
        order.verify(idempotency).claim(eq("MSG-1"), eq(Stages.WORKITEM_LINKING),
                eq(TradeRawIngestionListener.sha256("classified-json")), anyString());
        order.verify(processing).linkWorkItem(any(), eq("NEW_TRADE"), anyString(), eq(1L), any());
        order.verify(idempotency).complete(claim);
        order.verify(ack).acknowledge();
    }

    @Test void workItemPayloadConflictNeverAcknowledges() {
        var validator = mock(ExceptionPipelineEventValidator.class);
        var processing = mock(ExceptionPipelineStageService.class);
        var idempotency = mock(IdempotencyService.class);
        var heartbeat = mock(IdempotencyLeaseHeartbeat.class);
        var record = new ConsumerRecord<String, String>("exception.classified", 0, 1L, "TRD-1", "changed-json");
        when(validator.parseClassified(record)).thenReturn(classified());
        when(idempotency.claim(anyString(), anyString(), anyString(), anyString()))
                .thenReturn(new ClaimResult(Outcome.PAYLOAD_CONFLICT, null, null, null));
        var ack = mock(Acknowledgment.class);

        assertThatThrownBy(() -> new WorkItemLinkingListener(validator, processing, idempotency, heartbeat)
                .onExceptionClassified(record, ack)).isInstanceOf(PermanentIngestionException.class);

        verifyNoInteractions(processing, heartbeat, ack);
    }

    @Test void failedLeaseRenewalStopsBeforeClassificationPersistenceAndAcknowledgment() {
        var validator = mock(ExceptionPipelineEventValidator.class);
        var processing = mock(ExceptionPipelineStageService.class);
        var idempotency = mock(IdempotencyService.class);
        var heartbeat = mock(IdempotencyLeaseHeartbeat.class);
        var guard = mock(IdempotencyLeaseHeartbeat.Guard.class);
        when(guard.isCurrent()).thenReturn(false);
        when(heartbeat.start(any())).thenReturn(guard);
        var claim = new Claim("idem", "MSG-1", Stages.CLASSIFICATION, "owner", 4, "hash");
        when(idempotency.claim(anyString(), eq(Stages.CLASSIFICATION), anyString(), anyString()))
                .thenReturn(new ClaimResult(Outcome.ACQUIRED, claim, CREATED.plusSeconds(60), null));
        var record = new ConsumerRecord<String, String>("exception.created", 0, 1L, "TRD-1", "payload");
        when(validator.parseCreated(record)).thenReturn(created());
        var ack = mock(Acknowledgment.class);

        assertThatThrownBy(() -> new ExceptionClassificationListener(validator, processing, idempotency, heartbeat)
                .onExceptionCreated(record, ack)).isInstanceOf(TransientIngestionException.class);

        verifyNoInteractions(processing, ack);
        verify(idempotency, never()).complete(any());
    }

    @Test void completedWorkItemMessageIsAcknowledgedWithoutRepeatingBusinessSideEffects() {
        var validator = mock(ExceptionPipelineEventValidator.class);
        var processing = mock(ExceptionPipelineStageService.class);
        var idempotency = mock(IdempotencyService.class);
        var heartbeat = mock(IdempotencyLeaseHeartbeat.class);
        var record = new ConsumerRecord<String, String>("exception.classified", 0, 1L, "TRD-1", "classified-json");
        when(validator.parseClassified(record)).thenReturn(classified());
        when(idempotency.claim(anyString(), anyString(), anyString(), anyString()))
                .thenReturn(new ClaimResult(Outcome.ALREADY_COMPLETED, null, null, null));
        var ack = mock(Acknowledgment.class);

        new WorkItemLinkingListener(validator, processing, idempotency, heartbeat).onExceptionClassified(record, ack);

        verify(ack).acknowledge();
        verifyNoInteractions(processing, heartbeat);
        verify(idempotency, never()).complete(any());
    }

    private static ExceptionCreatedMessage created() {
        return new ExceptionCreatedMessage(new ExceptionCreatedMessage.MessageHeader("MSG-1", "CORR-1",
                "capstone-fpml-json-1.0", CREATED), new ExceptionCreatedMessage.ExceptionDetails(
                "EXC-1", "TRD-1", 1, "BUSINESS_RULE_FAILURE", "RULE", "reason", "STP_VALIDATION", CREATED));
    }
    private static ExceptionClassifiedMessage classified() {
        return new ExceptionClassifiedMessage(new ExceptionClassifiedMessage.MessageHeader("MSG-1", "CORR-1",
                "capstone-fpml-json-1.0", CREATED), new ExceptionClassifiedMessage.Classification(
                "EXC-1", "TRD-1", 1, "BUSINESS_RULE_FAILURE", "RULE", "reason", "details", "OPERATIONS_REVIEW", "review", "MEDIUM"));
    }
}
